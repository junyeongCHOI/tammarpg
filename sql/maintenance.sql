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
    -- Retry/DLQ runs every tick, apart from hourly retirement; idle ticks only probe indexes.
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
            -- A slice under 1000 (the minimum limit) took all it could see; repeating
            -- would rescan the entries it just deleted. New work waits for the next tick.
            EXIT WHEN n<1000 OR clock_timestamp()>=stop_at;
            PERFORM pg_catalog.pg_sleep(0.001);
        END LOOP;
    END IF;
END
$$;

-- Find expired leases by deadline, not by walking mostly empty lanes.
-- The indexes are partial, so S1 and at-most-once block writes never maintain them.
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
        BEGIN
            WITH expired AS MATERIALIZED (
                SELECT lane_id,job_id FROM tammarpg.job
                WHERE expires_at<=cutoff AND (lease_until IS NULL OR lease_until<=cutoff)
                ORDER BY expires_at LIMIT 2000 FOR UPDATE SKIP LOCKED
            )
            DELETE FROM tammarpg.job j USING expired d WHERE (j.lane_id,j.job_id)=(d.lane_id,d.job_id);
            GET DIAGNOSTICS n=ROW_COUNT;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            n:=0;
            RAISE WARNING 'Single lease cleanup deferred by a concurrent transaction';
        END;
        COMMIT;
        BEGIN
            WITH expired AS MATERIALIZED (
                SELECT lane_id,pack_id FROM tammarpg.pack_state
                WHERE expires_at<=cutoff AND (lease_until IS NULL OR lease_until<=cutoff)
                ORDER BY expires_at LIMIT 2000 FOR UPDATE SKIP LOCKED
            )
            DELETE FROM tammarpg.pack_state p USING expired d WHERE (p.lane_id,p.pack_id)=(d.lane_id,d.pack_id);
            GET DIAGNOSTICS m=ROW_COUNT;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            m:=0;
            RAISE WARNING 'Pack lease cleanup deferred by a concurrent transaction';
        END;
        COMMIT;
        EXIT WHEN (n<2000 AND m<2000) OR clock_timestamp()>=cutoff+interval '3 seconds';
        PERFORM pg_sleep(0.002);
    END LOOP;
END
$$;

-- One transaction per slice: lock contention rolls back only this slice.
CREATE FUNCTION tammarpg._retention_slice(p_stage text,p_keep integer,p_ahead integer)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    CASE p_stage
    WHEN 'prepare_ttl' THEN RETURN tammarpg.prepare_ttl_hours(clock_timestamp(),p_ahead);
    WHEN 'prepare_schedule' THEN RETURN tammarpg.prepare_schedule_hours(clock_timestamp(),p_ahead);
    WHEN 'prepare_s1' THEN RETURN tammarpg.prepare_s1_hours(clock_timestamp(),p_ahead);
    WHEN 'expire_schedule' THEN RETURN tammarpg.expire_schedule_index(5000);
    WHEN 'expire_s1' THEN RETURN tammarpg.expire_s1_index(5000);
    WHEN 'retire_schedule' THEN
        RETURN coalesce((SELECT CASE WHEN r.dropped OR r.preserved>0 THEN 1 ELSE 0 END
                         FROM tammarpg.retire_schedule_hour(p_keep) r),0);
    WHEN 'retire_ttl' THEN
        RETURN coalesce((SELECT CASE WHEN r.dropped OR r.preserved>0 THEN 1 ELSE 0 END
                         FROM tammarpg.retire_ttl_hour(p_keep) r),0);
    WHEN 'retire_s1' THEN
        RETURN coalesce((SELECT CASE WHEN r.dropped OR r.preserved>0 THEN 1 ELSE 0 END
                         FROM tammarpg.retire_s1_hour(p_keep,2000) r),0);
    WHEN 'inline_ttl' THEN RETURN tammarpg.prune_inline_ttl(p_keep,2000);
    WHEN 'scheduled_ttl' THEN RETURN tammarpg.prune_scheduled_ttl(p_keep);
    WHEN 'once_hourly' THEN RETURN tammarpg.prune_once_hourly(p_keep);
    WHEN 'block_bodies' THEN RETURN tammarpg.prune_block_bodies();
    WHEN 'pack_bodies' THEN RETURN tammarpg.prune_pack_bodies();
    WHEN 's1_future' THEN RETURN tammarpg.prune_s1_future_bodies(p_keep,5000);
    WHEN 's1_cold' THEN RETURN tammarpg.prune_s1_cold(p_keep,5000);
    WHEN 'orphan_event_packs' THEN RETURN tammarpg._sweep_orphan_consumer_packs(1000);
    ELSE RAISE invalid_parameter_value;
    END CASE;
EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
    RAISE WARNING 'Retention stage % deferred by a concurrent transaction',p_stage;
    RETURN -1;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._retention_slice(text,integer,integer) FROM PUBLIC;

CREATE PROCEDURE tammarpg.cron_maintenance(
    p_keep integer,p_ahead integer,p_history integer,p_batches integer
)
LANGUAGE plpgsql AS $$
DECLARE
    all_modes boolean:=pg_catalog.to_regclass('tammarpg.once_block') IS NOT NULL;
    stop_at timestamptz;
    n integer;
    stage record;
BEGIN
    IF p_keep IS NULL OR p_keep NOT BETWEEN 0 AND 87600 OR p_ahead IS NULL OR p_ahead NOT BETWEEN 1 AND 168
       OR p_history IS NULL OR (p_history<>0 AND p_history NOT BETWEEN 24 AND 876000)
       OR p_batches IS NULL OR p_batches NOT BETWEEN 0 AND 10000 THEN
        RAISE EXCEPTION 'Invalid retention configuration';
    END IF;
    PERFORM pg_catalog.set_config('lock_timeout','250ms',false);
    PERFORM pg_catalog.set_config('search_path','pg_catalog,pg_temp',false);
    FOR stage IN SELECT * FROM (VALUES
        ('prepare_ttl',true,0,1),
        ('prepare_schedule',true,0,1),
        ('prepare_s1',false,0,1),
        ('expire_schedule',true,3,5000),
        ('retire_schedule',true,3,1),
        ('retire_ttl',true,3,1),
        ('inline_ttl',true,3,2000),
        ('scheduled_ttl',true,3,256),
        ('once_hourly',true,3,1000),
        ('block_bodies',true,3,256),
        ('pack_bodies',true,3,500),
        ('expire_s1',false,3,5000),
        ('retire_s1',false,3,1),
        ('s1_future',false,3,5000),
        ('s1_cold',false,3,5000),
        ('orphan_event_packs',false,2,1000)
    ) s(name,full_only,seconds,chunk) LOOP
        CONTINUE WHEN stage.full_only AND NOT all_modes;
        CONTINUE WHEN stage.name='s1_cold' AND p_history>0;
        stop_at:=clock_timestamp()+make_interval(secs=>stage.seconds);
        LOOP
            n:=tammarpg._retention_slice(stage.name,p_keep,p_ahead);
            COMMIT;
            EXIT WHEN n<stage.chunk OR clock_timestamp()>=stop_at
                OR (p_batches>0 AND stage.name IN ('expire_s1','retire_s1','s1_cold'));
            PERFORM pg_sleep(0.002);
        END LOOP;
    END LOOP;
    IF all_modes THEN CALL tammarpg.clean_leases(); END IF;
    IF p_history>0 THEN
        CALL tammarpg.maintain_s1_recent(p_history,p_batches,p_keep);
        IF all_modes THEN CALL tammarpg.clean_batch_history(p_history,p_keep); END IF;
        -- min(), not EXISTS: the generic plan can't see the cutoff, so EXISTS may scan every event.
        IF (SELECT min(closed_at) FROM tammarpg.shared_event)
               <=statement_timestamp()-make_interval(hours=>p_history)
           OR (SELECT min(closed_at) FROM tammarpg.closed_frame)
               <=statement_timestamp()-make_interval(hours=>p_history) THEN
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
