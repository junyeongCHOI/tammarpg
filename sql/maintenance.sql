CREATE PROCEDURE tammarpg.cron_groups()
LANGUAGE plpgsql AS $$
DECLARE stop_at timestamptz; n integer;
BEGIN
    PERFORM pg_catalog.set_config('search_path','pg_catalog,pg_temp',false);
    IF EXISTS (SELECT FROM tammarpg.lane WHERE hibernate_run <= statement_timestamp())
       OR EXISTS (SELECT FROM tammarpg.group_timer WHERE scan_due<=statement_timestamp()) THEN
        PERFORM pg_catalog.set_config('lock_timeout','250ms',false);
        CALL tammarpg.run_group_maintenance(256,64,3);
    END IF;
    -- Keep retry/DLQ processing independent of the hourly body retirements.
    -- An idle tick probes partial indexes only. No other cron job is needed.
    IF EXISTS(SELECT FROM tammarpg.consumer_delivery WHERE state='inflight' AND ack_due_at<=statement_timestamp())
       OR EXISTS(SELECT FROM tammarpg.consumer_pack WHERE state='inflight' AND ack_due_at<=statement_timestamp())
       OR EXISTS(SELECT FROM tammarpg.consumer_delivery WHERE state IN ('acked','discarded'))
       OR EXISTS(SELECT FROM tammarpg.consumer_pack WHERE state IN ('acked','discarded'))
       OR EXISTS(SELECT FROM tammarpg.consumer_delivery WHERE state='ready' AND expires_at<=statement_timestamp())
       OR EXISTS(SELECT FROM tammarpg.consumer_pack WHERE state='ready' AND expires_at<=statement_timestamp()) THEN
        PERFORM pg_catalog.set_config('lock_timeout','250ms',false);
        stop_at:=clock_timestamp()+interval '850 milliseconds';
        LOOP
            n:=tammarpg._maintain_consumer_events(5000,0);
            COMMIT;
            EXIT WHEN n=0 OR clock_timestamp()>=stop_at;
            PERFORM pg_catalog.pg_sleep(0.001);
        END LOOP;
    END IF;
END
$$;

-- Find expired leases by deadline, not by walking a million mostly empty
-- lanes. The extra indexes cover only expiring leases. No S1 or
-- at-most-once block write maintains them.
DO $leases$
BEGIN
    IF to_regclass('tammarpg.job') IS NOT NULL THEN
        CREATE INDEX IF NOT EXISTS job_deadline ON tammarpg.job(expires_at) WHERE expires_at IS NOT NULL;
        CREATE INDEX IF NOT EXISTS pack_deadline ON tammarpg.pack_state(expires_at) WHERE expires_at IS NOT NULL;
    END IF;
END
$leases$;

CREATE PROCEDURE tammarpg.clean_leases()
LANGUAGE plpgsql AS $$
DECLARE
    cutoff timestamptz:=clock_timestamp();
    n integer;
    m integer;
BEGIN
    LOOP
        WITH expired AS MATERIALIZED (
            SELECT lane_id,job_id FROM tammarpg.job
            WHERE expires_at<=cutoff AND (visible_at<=cutoff OR generation=0)
            ORDER BY expires_at LIMIT 2000 FOR UPDATE SKIP LOCKED
        )
        DELETE FROM tammarpg.job j USING expired d WHERE (j.lane_id,j.job_id)=(d.lane_id,d.job_id);
        GET DIAGNOSTICS n=ROW_COUNT;
        COMMIT;
        WITH expired AS MATERIALIZED (
            SELECT lane_id,pack_id FROM tammarpg.pack_state
            WHERE expires_at<=cutoff AND (lease_until IS NULL OR lease_until<=cutoff)
            ORDER BY expires_at LIMIT 2000 FOR UPDATE SKIP LOCKED
        )
        DELETE FROM tammarpg.pack_state p USING expired d WHERE (p.lane_id,p.pack_id)=(d.lane_id,d.pack_id);
        GET DIAGNOSTICS m=ROW_COUNT;
        COMMIT;
        EXIT WHEN (n<2000 AND m<2000) OR clock_timestamp()>=cutoff+interval '3 seconds';
        PERFORM pg_sleep(0.002);
    END LOOP;
END
$$;

CREATE PROCEDURE tammarpg.cron_maintenance(
    p_keep integer,p_ahead integer,p_history integer,p_batches integer
)
LANGUAGE plpgsql AS $$
DECLARE all_modes boolean:=pg_catalog.to_regclass('tammarpg.once_block') IS NOT NULL;
    stop_at timestamptz; n integer;
BEGIN
    IF p_keep IS NULL OR p_keep NOT BETWEEN 0 AND 87600 OR p_ahead IS NULL OR p_ahead NOT BETWEEN 1 AND 168
       OR p_history IS NULL OR (p_history<>0 AND p_history NOT BETWEEN 24 AND 876000)
       OR p_batches IS NULL OR p_batches NOT BETWEEN 0 AND 10000 THEN
        RAISE EXCEPTION 'Invalid retention configuration';
    END IF;
    PERFORM pg_catalog.set_config('lock_timeout','250ms',false);
    PERFORM pg_catalog.set_config('search_path','pg_catalog,pg_temp',false);
    IF all_modes THEN
        PERFORM tammarpg.prepare_ttl_hours(clock_timestamp(),p_ahead);
        COMMIT;
        PERFORM tammarpg.prepare_schedule_hours(clock_timestamp(),p_ahead);
        COMMIT;
    END IF;
    PERFORM tammarpg.prepare_s1_hours(clock_timestamp(),p_ahead);
    COMMIT;
    IF all_modes THEN
        -- Bound lock duration per commit while catching up after a large TTL wave.
        stop_at:=clock_timestamp()+interval '3 seconds';
        LOOP
            n:=tammarpg.expire_schedule_index(5000);
            COMMIT;
            EXIT WHEN n<5000 OR clock_timestamp()>=stop_at;
            PERFORM pg_sleep(0.002);
        END LOOP;
        PERFORM FROM tammarpg.retire_schedule_hour(p_keep);
        COMMIT;
        PERFORM FROM tammarpg.retire_ttl_hour(p_keep);
        COMMIT;
        PERFORM tammarpg.prune_inline_ttl(p_keep);
        COMMIT;
        CALL tammarpg.clean_leases();
        COMMIT;
    END IF;
    IF p_batches=0 THEN
        CALL tammarpg.maintain_s1_bodies(p_keep,p_history=0);
    ELSE
        PERFORM tammarpg.expire_s1_index(5000);
        COMMIT;
        PERFORM FROM tammarpg.retire_s1_hour(p_keep);
        COMMIT;
        IF p_history=0 THEN PERFORM tammarpg.prune_s1_cold(p_keep); END IF;
    END IF;
    IF p_history>0 THEN
        CALL tammarpg.maintain_s1_recent(p_history,p_batches,p_keep);
        IF all_modes THEN CALL tammarpg.clean_batch_history(p_history,p_keep); END IF;
        IF EXISTS(SELECT FROM tammarpg.shared_event WHERE
                  closed_at<=statement_timestamp()-make_interval(hours=>p_history))
           OR EXISTS(SELECT FROM tammarpg.closed_frame WHERE
                  closed_at<=statement_timestamp()-make_interval(hours=>p_history)) THEN
            stop_at:=clock_timestamp()+interval '35 seconds';
            LOOP
                n:=tammarpg._purge_consumer_history(10000,p_history);
                COMMIT;
                EXIT WHEN n=0 OR clock_timestamp()>=stop_at;
                PERFORM pg_catalog.pg_sleep(0.002);
            END LOOP;
        END IF;
    END IF;
END
$$;
REVOKE ALL ON PROCEDURE tammarpg.cron_maintenance(integer,integer,integer,integer),
    tammarpg.clean_leases(),tammarpg.cron_groups() FROM PUBLIC;
