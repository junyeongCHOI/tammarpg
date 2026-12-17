-- Keep one pause timer per group off the hot quota ledger.
CREATE TABLE tammarpg.group_timer (
    group_key text COLLATE "C" PRIMARY KEY REFERENCES tammarpg.quota(quota_key) ON DELETE CASCADE,
    after_seconds integer DEFAULT 3600 CHECK(after_seconds>=0),
    paused_at timestamptz,
    scan_due timestamptz,
    scan_last bigint,
    wake_scan boolean NOT NULL DEFAULT false
);
CREATE INDEX group_sleep_scan ON tammarpg.group_timer(scan_due,group_key) WHERE scan_due IS NOT NULL;

CREATE FUNCTION tammarpg._schedule_group_scan() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    NEW.scan_due:=NEW.paused_at+make_interval(secs=>NEW.after_seconds);
    NEW.scan_last:=NULL;
    -- A later pause may reverse or postpone a partially completed wake.
    -- In that case revisit the already-cold routes before the next deadline.
    IF TG_OP='UPDATE' AND (OLD.wake_scan OR
            OLD.paused_at+make_interval(secs=>OLD.after_seconds)<=clock_timestamp())
            AND (NEW.scan_due IS NULL OR NEW.scan_due>clock_timestamp()) THEN
        NEW.wake_scan:=true;
        NEW.scan_due:=clock_timestamp();
    ELSE
        NEW.wake_scan:=false;
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER group_sleep_policy BEFORE INSERT OR UPDATE OF paused_at,after_seconds
ON tammarpg.group_timer FOR EACH ROW EXECUTE FUNCTION tammarpg._schedule_group_scan();

CREATE INDEX lane_sleep_due ON tammarpg.lane(hibernate_run,lane_id) WHERE hibernate_run IS NOT NULL;

-- Separate cold and due indexes so polls skip sleeping lanes.
CREATE INDEX lane_sleep_cold ON tammarpg.lane(lane_id) WHERE hibernate;
CREATE FUNCTION tammarpg._fence_sleep_routes(p_key text) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM tammarpg.lane l WHERE l.hibernate_run IS NOT NULL
        AND l.quota_keys @> ARRAY[p_key] ORDER BY l.lane_id FOR UPDATE;
END
$$;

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

-- The membership trigger and the control API already serialize policy edits.
-- The actual route is only changed under an exclusive lock on this lane.
CREATE FUNCTION tammarpg._schedule_lane_sleep() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE t timestamptz:=clock_timestamp();
BEGIN
    SELECT min(s.paused_at+make_interval(secs=>s.after_seconds))
    INTO NEW.hibernate_due FROM tammarpg.group_timer s
    WHERE s.group_key=ANY(NEW.quota_keys) AND s.paused_at IS NOT NULL AND s.after_seconds IS NOT NULL;
    -- Future deadlines live exclusively on group_timer. A newly attached
    -- member of an already scanned group schedules itself immediately.
    IF NEW.hibernate_due>t THEN NEW.hibernate_due:=NULL; END IF;
    IF NEW.hibernate AND NEW.hibernate_due IS NULL THEN
        NEW.hibernate:=false;
        NEW.waking:=true;
        NEW.hibernate_run:=t;
    ELSIF NOT NEW.hibernate AND NOT NEW.waking THEN
        NEW.hibernate_run:=NEW.hibernate_due;
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER sleep_insert BEFORE INSERT ON tammarpg.lane
FOR EACH ROW WHEN (cardinality(NEW.quota_keys)>0 OR NEW.hibernate OR NEW.hibernate_due IS NOT NULL)
EXECUTE FUNCTION tammarpg._schedule_lane_sleep();
CREATE TRIGGER sleep_policy BEFORE UPDATE OF quota_keys,hibernate_due ON tammarpg.lane
FOR EACH ROW EXECUTE FUNCTION tammarpg._schedule_lane_sleep();

-- Writing the deadline column invokes the same aggregate rule for overlapping
-- groups and for membership changes. A resume can cancel an unfinished pass.
CREATE FUNCTION tammarpg._pause_timer(p_key text,paused boolean) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    INSERT INTO tammarpg.group_timer(group_key,paused_at) VALUES(p_key,CASE WHEN paused THEN clock_timestamp() END)
        ON CONFLICT(group_key) DO UPDATE SET paused_at=excluded.paused_at;
    UPDATE tammarpg.lane l SET hibernate_due=NULL WHERE l.hibernate_run IS NOT NULL
        AND l.quota_keys @> ARRAY[p_key];
END
$$;
CREATE FUNCTION tammarpg.set_group_hibernation(p_key text,p_after interval DEFAULT interval '1 hour')
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE secs numeric:=extract(epoch FROM p_after); state_now text;
BEGIN
    IF p_after IS NOT NULL AND (NOT isfinite(p_after) OR extract(month FROM p_after)<>0
       OR extract(year FROM p_after)<>0 OR secs NOT BETWEEN 0 AND 2147483647 OR secs<>trunc(secs)) THEN
        RAISE EXCEPTION 'expected nonnegative whole seconds, or NULL to disable' USING ERRCODE='22023';
    END IF;
    PERFORM tammarpg._group_admin();
    SELECT group_state INTO state_now FROM tammarpg.quota WHERE quota_key=p_key;
    IF state_now IS NULL THEN RAISE EXCEPTION 'unknown group %',p_key USING ERRCODE='22023'; END IF;
    IF state_now='CANCELLED' THEN RAISE EXCEPTION 'cancelled group' USING ERRCODE='55000'; END IF;
    INSERT INTO tammarpg.group_timer AS g(group_key,after_seconds) VALUES(p_key,secs::integer)
    ON CONFLICT(group_key) DO UPDATE SET after_seconds=excluded.after_seconds
        WHERE g.after_seconds IS DISTINCT FROM excluded.after_seconds;
    IF FOUND AND state_now='PAUSED' THEN
        PERFORM tammarpg._fence_sleep_routes(p_key);
        UPDATE tammarpg.lane l SET hibernate_due=NULL WHERE l.hibernate_run IS NOT NULL
            AND l.quota_keys @> ARRAY[p_key];
    END IF;
END
$$;

CREATE VIEW tammarpg.group_hibernation AS
SELECT q.quota_key AS group_key,q.group_state AS state,
       CASE WHEN s.group_key IS NULL THEN 3600 ELSE s.after_seconds END AS after_seconds,
       s.paused_at,s.paused_at+make_interval(secs=>s.after_seconds) AS due_at,
       CASE WHEN q.group_state='PAUSED' AND s.paused_at+make_interval(secs=>s.after_seconds)<=statement_timestamp()
                 THEN CASE WHEN a.lanes=a.sleeping AND s.scan_due IS NULL THEN 'HIBERNATED' ELSE 'HIBERNATING' END
            WHEN a.restoring OR (s.wake_scan AND a.sleeping>0) THEN 'RESUMING' ELSE q.group_state END AS phase,
       a.lanes,a.sleeping,a.pending
FROM tammarpg.quota q LEFT JOIN tammarpg.group_timer s ON s.group_key=q.quota_key
CROSS JOIN LATERAL (
    SELECT count(*) AS lanes,count(*) FILTER(WHERE l.hibernate AND l.hibernate_run IS NULL) AS sleeping,
           count(*) FILTER(WHERE l.hibernate_run<=statement_timestamp() OR (s.wake_scan AND l.hibernate) OR
               (NOT l.hibernate AND s.paused_at+make_interval(secs=>s.after_seconds)<=statement_timestamp())) AS pending,
           bool_or(l.waking) AS restoring
    FROM tammarpg.lane l WHERE l.quota_keys @> ARRAY[q.quota_key]
) a WHERE q.group_state IS NOT NULL;

-- Advance in batches of 256. Defer a locked slice without advancing its cursor.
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
                  -- A different deadline can mature during a multi-slice wake.
                  -- Recheck that route before advancing a freeze cursor past it.
                  AND (l.hibernate_run IS NULL OR (NOT timer.wake_scan AND l.waking))
                ORDER BY l.lane_id LIMIT 256 FOR UPDATE NOWAIT
            ), staged AS (
                -- Re-freeze a previously cold lane after an interrupted wake.
                -- It may now have hot rows published between resume and pause.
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

-- Route flips take the same lock as a membership change. Later slices use
-- NO KEY UPDATE so publishing directly to the chosen index stays concurrent.
-- Only pending rows are parked. A later restore never alters issuance,
-- scheduling, expiration, idempotency or ACK fields.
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
    -- Refill near the end of a page. A small set of continuously busy
    -- or skipped lanes must not hold up discovery of the next page.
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
    -- Rotate by DB time across lanes. If SKIP LOCKED skipped an eligible
    -- row the nonlocking existence check kept this lane on the work list.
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

-- Standalone CALL only. Do not wrap in an outer transaction. Each step
-- commits independently so foreground workers can use newly restored data.
CREATE PROCEDURE tammarpg.run_group_maintenance(p_limit integer DEFAULT 1000,p_steps integer DEFAULT 16,p_gap_ms integer DEFAULT 3)
LANGUAGE plpgsql AS $$
DECLARE i integer; moved integer; idle boolean; budget integer;
BEGIN
    IF p_steps IS NULL OR p_steps NOT BETWEEN 1 AND 10000 OR p_gap_ms IS NULL OR p_gap_ms NOT BETWEEN 0 AND 1000 THEN
        RAISE EXCEPTION 'expected 1..10000 steps and a 0..1000 ms gap' USING ERRCODE='22023';
    END IF;
    FOR i IN 1..p_steps LOOP
        -- Sparse groups should not pay a commit plus a sleep per lane.
        -- Retain the original row budget per commit. Cap route locks even
        -- when every lane is empty or all candidate jobs are locked.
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
REVOKE ALL ON TABLE tammarpg.group_timer,tammarpg.group_hibernation FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg._publish_cold(bigint),tammarpg._still_cold(text[]),tammarpg._schedule_lane_sleep(),
    tammarpg._schedule_group_scan(),tammarpg._discover_group_sleep(timestamptz),tammarpg._fence_sleep_routes(text),
    tammarpg._pause_timer(text,boolean),tammarpg.set_group_hibernation(text,interval),
    tammarpg.maintain_groups(integer) FROM PUBLIC;
REVOKE ALL ON PROCEDURE tammarpg.run_group_maintenance(integer,integer,integer) FROM PUBLIC;
