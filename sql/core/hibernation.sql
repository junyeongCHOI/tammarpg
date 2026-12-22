-- Pause timers live here, off the hot quota ledger.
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
    -- A pause during a partial wake rescans already-cold routes before the next deadline.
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

-- Policy edits are already serialized; the route changes only under this lane's exclusive lock.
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

-- Writing hibernate_due re-runs the lane trigger's rule across overlapping groups.
-- A resume can cancel an unfinished pass.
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

REVOKE ALL ON TABLE tammarpg.group_timer,tammarpg.group_hibernation FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg._schedule_lane_sleep(),tammarpg._schedule_group_scan(),
    tammarpg._fence_sleep_routes(text),tammarpg._pause_timer(text,boolean),
    tammarpg.set_group_hibernation(text,interval) FROM PUBLIC;
