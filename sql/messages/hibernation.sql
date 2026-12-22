-- After resume, new jobs use the live route. The wake lock fences earlier inserts.
CREATE FUNCTION tammarpg._still_cold(keys text[]) RETURNS boolean
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RETURN EXISTS(SELECT FROM tammarpg.group_timer s WHERE s.group_key=ANY(keys)
        AND s.paused_at+make_interval(secs=>s.after_seconds)<=clock_timestamp());
END
$$;

CREATE FUNCTION tammarpg._publish_cold(p_lane bigint) RETURNS boolean
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE accepted boolean; cold boolean;
BEGIN
    SELECT l.accepting,CASE WHEN l.hibernate THEN tammarpg._still_cold(l.quota_keys) ELSE false END INTO accepted,cold FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE;
    IF NOT accepted THEN
        RAISE EXCEPTION 'lane % is closed to publishing',p_lane USING ERRCODE='55000';
    END IF;
    RETURN coalesce(cold,false);
END
$$;

-- A locked slice is deferred without advancing its cursor.
CREATE FUNCTION tammarpg._discover_group_sleep(t timestamptz) RETURNS boolean
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_custom_plan
SET enable_bitmapscan=on SET enable_seqscan=on AS $$
DECLARE timer tammarpg.group_timer%ROWTYPE; high bigint; n integer;
BEGIN
    IF NOT EXISTS(SELECT FROM tammarpg.group_timer WHERE scan_due<=t)
       OR NOT pg_try_advisory_xact_lock(1634828657,7) THEN RETURN false; END IF;
    LOOP
        SELECT * INTO timer FROM tammarpg.group_timer WHERE scan_due<=t
            ORDER BY scan_due,group_key LIMIT 1 FOR UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN false; END IF;
        BEGIN
            WITH candidates AS MATERIALIZED (
                SELECT l.lane_id FROM tammarpg.lane l
                WHERE (timer.scan_last IS NULL OR l.lane_id>timer.scan_last)
                  AND l.quota_keys @> ARRAY[timer.group_key]
                  AND (NOT timer.wake_scan OR l.hibernate)
                  -- A deadline may mature mid-wake: recheck before the freeze cursor passes it.
                  AND (l.hibernate_run IS NULL OR (NOT timer.wake_scan AND l.waking))
                ORDER BY l.lane_id LIMIT 256 FOR UPDATE NOWAIT
            ), staged AS (
                -- Re-freeze lanes from an interrupted wake; they may have new rows.
                UPDATE tammarpg.lane l SET hibernate_due=timer.scan_due,
                    hibernate_run=CASE WHEN NOT timer.wake_scan THEN timer.scan_due END
                FROM candidates c WHERE l.lane_id=c.lane_id RETURNING l.lane_id
            )
            SELECT max(lane_id),count(*) INTO high,n FROM staged;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            UPDATE tammarpg.group_timer SET scan_due=clock_timestamp()+interval '250 milliseconds'
            WHERE group_key=timer.group_key;
            CONTINUE;
        END;
        UPDATE tammarpg.group_timer SET scan_due=CASE WHEN n=256 THEN timer.scan_due
                WHEN timer.wake_scan THEN timer.paused_at+make_interval(secs=>timer.after_seconds) END,
            wake_scan=(n=256 AND timer.wake_scan),
            scan_last=CASE WHEN n=256 THEN high END WHERE group_key=timer.group_key;
        IF n>0 THEN RETURN true; END IF;
    END LOOP;
END
$$;

-- Route flips take the membership-change lock; later slices use NO KEY UPDATE so
-- publishing stays concurrent. Only pending rows are parked, and a restore never
-- alters issuance, scheduling, expiry, idempotency or ACK fields.
CREATE FUNCTION tammarpg.maintain_groups(p_limit integer DEFAULT 1000)
RETURNS TABLE(lane_id bigint,phase text,changed integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET enable_seqscan=off SET enable_bitmapscan=off SET enable_hashjoin=off SET enable_mergejoin=off
SET plan_cache_mode=force_generic_plan AS $$
DECLARE
    rec tammarpg.lane%ROWTYPE;
    t timestamptz:=clock_timestamp();
    freezing boolean;
    more boolean:=false;
    n integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected a slice size of 1..10000' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'maintenance requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    -- Refill near a page's end so a few busy or skipped lanes cannot stall discovery.
    IF EXISTS(SELECT FROM tammarpg.group_timer WHERE scan_due<=t)
       AND NOT EXISTS(SELECT FROM tammarpg.lane WHERE hibernate_run<=t OFFSET 16) THEN
        PERFORM tammarpg._discover_group_sleep(t);
        t:=clock_timestamp();
    END IF;
    FOR attempt IN 1..16 LOOP
        SELECT l.* INTO rec FROM tammarpg.lane l WHERE l.hibernate_run<=t
            ORDER BY l.hibernate_run,l.lane_id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
        IF NOT FOUND THEN
            IF attempt=1 AND tammarpg._discover_group_sleep(t) THEN
                t:=clock_timestamp();
                CONTINUE;
            END IF;
            RETURN;
        END IF;
        freezing:=coalesce(rec.hibernate_due<=t,false);
        IF freezing AND NOT rec.hibernate THEN
            BEGIN
                PERFORM FROM tammarpg.lane l WHERE l.lane_id=rec.lane_id FOR UPDATE NOWAIT;
            EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
                UPDATE tammarpg.lane l SET hibernate_run=clock_timestamp()+interval '250 milliseconds'
                WHERE l.lane_id=rec.lane_id;
                rec.lane_id:=NULL;
                CONTINUE;
            END;
            UPDATE tammarpg.lane l SET hibernate=true,waking=false WHERE l.lane_id=rec.lane_id;
        END IF;
        EXIT;
    END LOOP;
    IF rec.lane_id IS NULL THEN RETURN; END IF;
    lane_id:=rec.lane_id;
    changed:=0;
    IF freezing THEN
        IF changed<p_limit THEN
            WITH pick AS MATERIALIZED (
                SELECT ctid FROM tammarpg.s1_job WHERE s1_job.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NULL AND receipt IS NULL AND NOT expired AND NOT trimmed
                LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
            )
            UPDATE tammarpg.s1_job j SET hibernated=true FROM pick
            WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
            GET DIAGNOSTICS n=ROW_COUNT;
            changed:=changed+n;
            IF changed=p_limit OR (NOT more AND EXISTS (
                SELECT FROM tammarpg.s1_job WHERE s1_job.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NULL AND receipt IS NULL AND NOT expired AND NOT trimmed
            )) THEN more:=true; END IF;
        END IF;
        IF changed<p_limit THEN
            WITH pick AS MATERIALIZED (
                SELECT ctid FROM tammarpg.s1_job WHERE s1_job.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NOT NULL AND receipt IS NULL AND NOT expired AND NOT trimmed
                LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
            )
            UPDATE tammarpg.s1_job j SET hibernated=true FROM pick
            WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
            GET DIAGNOSTICS n=ROW_COUNT;
            changed:=changed+n;
            IF changed=p_limit OR (NOT more AND EXISTS (
                SELECT FROM tammarpg.s1_job WHERE s1_job.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NOT NULL AND receipt IS NULL AND NOT expired AND NOT trimmed
            )) THEN more:=true; END IF;
        END IF;
        IF changed<p_limit AND to_regclass('tammarpg.once_block') IS NOT NULL THEN
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM tammarpg.once_block WHERE once_block.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NULL AND next_offset<item_count
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE tammarpg.once_block j SET hibernated=true FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM tammarpg.once_block WHERE once_block.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NULL AND next_offset<item_count
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM tammarpg.once_block WHERE once_block.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed AND next_offset<item_count
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE tammarpg.once_block j SET hibernated=true FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM tammarpg.once_block WHERE once_block.lane_id=rec.lane_id AND NOT hibernated AND scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed AND next_offset<item_count
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM tammarpg.once_job WHERE once_job.lane_id=rec.lane_id AND NOT hibernated AND receipt IS NULL
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE tammarpg.once_job j SET hibernated=true FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM tammarpg.once_job WHERE once_job.lane_id=rec.lane_id AND NOT hibernated AND receipt IS NULL
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM tammarpg.job WHERE job.lane_id=rec.lane_id AND NOT hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE tammarpg.job j SET hibernated=true FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM tammarpg.job WHERE job.lane_id=rec.lane_id AND NOT hibernated
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM tammarpg.pack_state WHERE pack_state.lane_id=rec.lane_id AND NOT hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE tammarpg.pack_state j SET hibernated=true FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM tammarpg.pack_state WHERE pack_state.lane_id=rec.lane_id AND NOT hibernated
                )) THEN more:=true; END IF;
            END IF;
        END IF;
    ELSE
        IF changed<p_limit THEN
            WITH pick AS MATERIALIZED (
                SELECT ctid FROM tammarpg.s1_job WHERE s1_job.lane_id=rec.lane_id AND hibernated
                LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
            )
            UPDATE tammarpg.s1_job j SET hibernated=false FROM pick
            WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
            GET DIAGNOSTICS n=ROW_COUNT;
            changed:=changed+n;
            IF changed=p_limit OR (NOT more AND EXISTS (
                SELECT FROM tammarpg.s1_job WHERE s1_job.lane_id=rec.lane_id AND hibernated
            )) THEN more:=true; END IF;
        END IF;
        IF changed<p_limit AND to_regclass('tammarpg.once_block') IS NOT NULL THEN
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM tammarpg.once_block WHERE once_block.lane_id=rec.lane_id AND hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE tammarpg.once_block j SET hibernated=false FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM tammarpg.once_block WHERE once_block.lane_id=rec.lane_id AND hibernated
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM tammarpg.once_job WHERE once_job.lane_id=rec.lane_id AND hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE tammarpg.once_job j SET hibernated=false FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM tammarpg.once_job WHERE once_job.lane_id=rec.lane_id AND hibernated
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM tammarpg.job WHERE job.lane_id=rec.lane_id AND hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE tammarpg.job j SET hibernated=false FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM tammarpg.job WHERE job.lane_id=rec.lane_id AND hibernated
                )) THEN more:=true; END IF;
            END IF;
            IF changed<p_limit THEN
                WITH pick AS MATERIALIZED (
                    SELECT ctid FROM tammarpg.pack_state WHERE pack_state.lane_id=rec.lane_id AND hibernated
                    LIMIT (p_limit-changed) FOR NO KEY UPDATE SKIP LOCKED
                )
                UPDATE tammarpg.pack_state j SET hibernated=false FROM pick
                WHERE j.ctid=pick.ctid AND j.lane_id=rec.lane_id;
                GET DIAGNOSTICS n=ROW_COUNT;
                changed:=changed+n;
                IF changed=p_limit OR (NOT more AND EXISTS (
                    SELECT FROM tammarpg.pack_state WHERE pack_state.lane_id=rec.lane_id AND hibernated
                )) THEN more:=true; END IF;
            END IF;
        END IF;
    END IF;
    -- Rotate by DB time; the nonlocking check keeps lanes with SKIP LOCKED rows listed.
    IF more THEN
        phase:=CASE WHEN freezing THEN 'HIBERNATING' ELSE 'RESUMING' END;
        UPDATE tammarpg.lane l SET hibernate_run=clock_timestamp() WHERE l.lane_id=rec.lane_id;
    ELSE
        phase:=CASE WHEN freezing THEN 'HIBERNATED' ELSE 'ACTIVE' END;
        UPDATE tammarpg.lane l SET hibernate_run=CASE WHEN NOT freezing THEN rec.hibernate_due END,
            waking=false WHERE l.lane_id=rec.lane_id;
    END IF;
    RETURN NEXT;
END
$$;

-- Standalone CALL only: each step commits so workers see restored rows promptly.
CREATE PROCEDURE tammarpg.run_group_maintenance(p_limit integer DEFAULT 1000,p_steps integer DEFAULT 16,p_gap_ms integer DEFAULT 3)
LANGUAGE plpgsql AS $$
DECLARE i integer; moved integer; idle boolean; budget integer;
BEGIN
    IF p_steps IS NULL OR p_steps NOT BETWEEN 1 AND 10000 OR p_gap_ms IS NULL OR p_gap_ms NOT BETWEEN 0 AND 1000 THEN
        RAISE EXCEPTION 'expected 1..10000 steps and a 0..1000 ms gap' USING ERRCODE='22023';
    END IF;
    FOR i IN 1..p_steps LOOP
        -- One row budget per commit across up to 32 routes: sparse groups skip a
        -- commit and sleep per lane, and route locks stay capped.
        budget:=p_limit;
        FOR route IN 1..32 LOOP
            BEGIN
                SELECT g.changed INTO moved FROM tammarpg.maintain_groups(budget) g;
                idle:=NOT FOUND;
            EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
                idle:=true;
            END;
            EXIT WHEN idle;
            budget:=budget-moved;
            EXIT WHEN budget=0;
        END LOOP;
        COMMIT;
        EXIT WHEN idle;
        IF p_gap_ms>0 AND i<p_steps THEN PERFORM pg_catalog.pg_sleep(p_gap_ms/1000.0); END IF;
    END LOOP;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._publish_cold(bigint),tammarpg._still_cold(text[]),
    tammarpg._discover_group_sleep(timestamptz),tammarpg.maintain_groups(integer) FROM PUBLIC;
REVOKE ALL ON PROCEDURE tammarpg.run_group_maintenance(integer,integer,integer) FROM PUBLIC;
