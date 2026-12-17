-- S1: one active record per external ID, optionally compacted after body retirement, one immutable binary body.
-- Both kinds of publication use the same ID domain. No block or item bitmap.
CREATE TABLE tammarpg.s1_job (
    shard integer NOT NULL,
    lane_id bigint NOT NULL REFERENCES tammarpg.lane,
    event_id uuid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    scheduled_at timestamptz,
    expires_at timestamptz,
    slot timestamptz NOT NULL,
    issued_at timestamptz,
    ack_due_at timestamptz,
    receipt uuid,
    acked_at timestamptz,
    failed_at timestamptz,
    expired boolean NOT NULL DEFAULT false,
    trimmed boolean NOT NULL DEFAULT false,
    signature bytea NOT NULL,
    error_text text,
    archived bytea,
    hibernated boolean NOT NULL DEFAULT false,
    PRIMARY KEY(event_id),
    CHECK (shard BETWEEN 0 AND 15),
    CHECK (slot='infinity' OR (expires_at IS NOT NULL AND slot=expires_at)),
    CHECK ((receipt IS NULL)=(issued_at IS NULL) AND (receipt IS NULL)=(ack_due_at IS NULL)),
    CHECK (acked_at IS NULL OR (receipt IS NOT NULL AND failed_at IS NULL)),
    CHECK (failed_at IS NULL OR receipt IS NOT NULL)
) WITH (fillfactor=70);
-- Scheduling, eligibility and timeouts are based on DB time, never producer time.
-- Nothing in the indexes below changes on ACK. Finished rows stay out of the ready index.

CREATE INDEX s1_job_sleeping ON tammarpg.s1_job(lane_id) WHERE hibernated;
CREATE INDEX s1_ready ON tammarpg.s1_job
    (lane_id,shard,coalesce(expires_at,'infinity'::timestamptz),created_at)
    WHERE scheduled_at IS NULL AND receipt IS NULL AND NOT expired AND NOT trimmed AND NOT hibernated;
CREATE INDEX s1_scheduled ON tammarpg.s1_job(lane_id,shard,scheduled_at)
    WHERE scheduled_at IS NOT NULL AND receipt IS NULL AND NOT expired AND NOT trimmed AND NOT hibernated;
-- Expiry is global across lanes, shards, schedules and cold routes.
CREATE INDEX s1_pending_expiry ON tammarpg.s1_job(expires_at)
    WHERE expires_at IS NOT NULL AND receipt IS NULL AND NOT expired AND NOT trimmed;
CREATE INDEX s1_retention ON tammarpg.s1_job USING brin(slot) WITH(pages_per_range=32);
-- Unprepared hours and TTL-free traffic alone need individual pruning.
CREATE INDEX s1_cold_jobs ON tammarpg.s1_job (event_id)
    WHERE slot='infinity' AND NOT trimmed;
CREATE TABLE tammarpg.s1_body(
    slot timestamptz NOT NULL,event_id uuid NOT NULL,payload bytea NOT NULL,
    PRIMARY KEY(event_id,slot)
) PARTITION BY RANGE(slot);
ALTER TABLE tammarpg.s1_body ALTER COLUMN payload SET STORAGE EXTERNAL;
CREATE TABLE tammarpg.s1_cold PARTITION OF tammarpg.s1_body
    FOR VALUES FROM ('infinity') TO (MAXVALUE);
CREATE TABLE tammarpg.s1_hour(
    starts_at timestamptz PRIMARY KEY,part regclass UNIQUE NOT NULL,
    CHECK (starts_at=date_trunc('hour',starts_at,'UTC'))
);
REVOKE ALL ON TABLE tammarpg.s1_job,tammarpg.s1_body,tammarpg.s1_hour,tammarpg.s1_cold FROM PUBLIC;

-- Administrative functions. Run independently, autocommit, on the writer.
-- One partition per UTC expiry hour for both immediate and scheduled jobs.

CREATE FUNCTION tammarpg.prepare_s1_hours(
    p_start timestamptz DEFAULT clock_timestamp(), p_hours integer DEFAULT 6
) RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    lo timestamptz;
    hi timestamptz;
    tab text;
    made integer := 0;
BEGIN
    IF p_start IS NULL OR NOT isfinite(p_start) OR p_hours IS NULL OR p_hours NOT BETWEEN 1 AND 168 THEN
        RAISE EXCEPTION 'finite start and 1..168 hours required' USING ERRCODE='22023';
    END IF;
    PERFORM pg_advisory_xact_lock(170525,103);
    lo := date_trunc('hour',p_start);
    FOR n IN 1..p_hours LOOP
        hi := lo + interval '1 hour';
        IF NOT EXISTS (SELECT FROM tammarpg.s1_hour WHERE starts_at=lo) THEN
            tab := 's1_h' || (extract(epoch FROM lo)::bigint / 3600)::text;
            EXECUTE format('CREATE TABLE tammarpg.%I (LIKE tammarpg.s1_body INCLUDING ALL,
                CHECK (slot >= %L AND slot < %L))',tab,lo,hi);
            EXECUTE format('ALTER TABLE tammarpg.s1_body ATTACH PARTITION tammarpg.%I FOR VALUES FROM (%L) TO (%L)',tab,lo,hi);
            EXECUTE format('REVOKE ALL ON TABLE tammarpg.%I FROM PUBLIC',tab);
            INSERT INTO tammarpg.s1_hour(starts_at,part) VALUES (lo,format('tammarpg.%I',tab)::regclass);
            made := made+1;
        END IF;
        lo := hi;
    END LOOP;
    RETURN made;
END
$$;

-- Timeout and explicit failure preserve the receipt but never display it.
-- Unissued expired items remain visible only while a retained body exists.
CREATE VIEW tammarpg.s1_dlq AS
SELECT j.lane_id,j.event_id,coalesce(j.archived,d.payload) AS payload,
       j.created_at,j.scheduled_at,j.expires_at,j.issued_at,j.ack_due_at,j.error_text,
       CASE WHEN j.receipt IS NULL THEN j.expires_at ELSE coalesce(j.failed_at,j.ack_due_at) END AS dead_at,
       CASE WHEN j.receipt IS NULL THEN 'expired'
            WHEN j.failed_at IS NOT NULL THEN 'failed' ELSE 'ack_timeout' END AS reason
FROM tammarpg.s1_job j LEFT JOIN tammarpg.s1_body d ON d.slot=j.slot AND d.event_id=j.event_id
WHERE j.acked_at IS NULL AND (
       (j.receipt IS NULL AND (j.expired OR j.expires_at<=statement_timestamp()) AND d.event_id IS NOT NULL)
    OR (j.receipt IS NOT NULL AND (j.failed_at IS NOT NULL OR j.ack_due_at<=statement_timestamp()))
);

CREATE FUNCTION tammarpg.retire_s1_hour(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS TABLE(starts_at timestamptz,preserved integer,dropped boolean,bytes_released bigint)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h tammarpg.s1_hour%ROWTYPE;
    hi timestamptz;
    tab text;
    n integer;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,103) THEN RETURN; END IF;
    SELECT t.* INTO h FROM tammarpg.s1_hour t
    WHERE t.starts_at < date_trunc('hour',clock_timestamp()) - make_interval(hours=>p_keep_hours)
    ORDER BY t.starts_at LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    starts_at := h.starts_at;
    hi := h.starts_at+interval '1 hour';
    dropped := false;
    bytes_released := 0;

    -- Copy only issued, unresolved bodies. A concurrent ACK either wins
    -- before the copy or clears the archived body afterwards.
    WITH todo AS MATERIALIZED (
        SELECT j.shard,j.event_id,j.slot FROM tammarpg.s1_job j
        WHERE j.slot>=h.starts_at AND j.slot<hi AND j.receipt IS NOT NULL
          AND j.acked_at IS NULL AND j.archived IS NULL
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE tammarpg.s1_job j SET archived=d.payload,trimmed=true
    FROM todo t JOIN tammarpg.s1_body d ON d.slot=t.slot AND d.event_id=t.event_id
        AND d.slot>=h.starts_at AND d.slot<hi
    WHERE j.shard=t.shard AND j.event_id=t.event_id;
    GET DIAGNOSTICS preserved=ROW_COUNT;
    IF preserved>0 THEN RETURN NEXT; RETURN; END IF;

    -- Finalize abandoned ready entries without touching ACKed history.
    -- A worker that already locked such an entry prevents DROP below.
    WITH stale AS MATERIALIZED (
        SELECT j.shard,j.event_id FROM tammarpg.s1_job j
        WHERE j.slot>=h.starts_at AND j.slot<hi AND j.receipt IS NULL AND NOT j.expired
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE tammarpg.s1_job j SET expired=true FROM stale t
    WHERE j.shard=t.shard AND j.event_id=t.event_id;
    GET DIAGNOSTICS n=ROW_COUNT;
    IF n=p_limit THEN RETURN NEXT; RETURN; END IF;

    tab := 's1_h' || (extract(epoch FROM h.starts_at)::bigint / 3600)::text;
    BEGIN
        LOCK TABLE ONLY tammarpg.s1_body IN ACCESS EXCLUSIVE MODE;
        IF to_regclass(format('tammarpg.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
            SELECT FROM pg_inherits WHERE inhparent='tammarpg.s1_body'::regclass AND inhrelid=h.part
        ) THEN RAISE EXCEPTION 'unrecognized single-message partition'; END IF;
        EXECUTE format('LOCK TABLE tammarpg.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF hi>date_trunc('hour',clock_timestamp())-make_interval(hours=>p_keep_hours)
           OR EXISTS (
            SELECT FROM tammarpg.s1_job j WHERE j.slot>=h.starts_at AND j.slot<hi AND
            ((j.receipt IS NULL AND NOT j.expired) OR
             (j.receipt IS NOT NULL AND j.acked_at IS NULL AND j.archived IS NULL))
        ) THEN RAISE lock_not_available; END IF;
        bytes_released := pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE tammarpg.%I',tab);
        DELETE FROM tammarpg.s1_hour t WHERE t.starts_at=h.starts_at;
        dropped := true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released := 0;
    END;
    RETURN NEXT;
END
$$;

-- Only out-of-coverage and TTL-free jobs use this branch. A TTL-free
-- unresolved body never expires. Confirmed bodies respect the grace period.
CREATE FUNCTION tammarpg.prune_s1_cold(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    cutoff timestamptz;
    n integer;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    cutoff := date_trunc('hour',clock_timestamp(),'UTC')-make_interval(hours=>p_keep_hours);
    WITH todo AS MATERIALIZED (
        SELECT j.shard,j.event_id,j.receipt IS NOT NULL AND j.acked_at IS NULL AS keep_body
        FROM tammarpg.s1_job j WHERE j.slot='infinity' AND NOT j.trimmed
          AND coalesce(j.expires_at,j.acked_at)<cutoff
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    ), removed AS (
        DELETE FROM tammarpg.s1_body d USING todo t WHERE d.slot='infinity' AND d.event_id=t.event_id
        RETURNING t.shard,t.event_id,t.keep_body,d.payload
    )
    UPDATE tammarpg.s1_job j SET trimmed=true,expired=(j.receipt IS NULL),
           archived=CASE WHEN r.keep_body THEN r.payload END
    FROM removed r WHERE j.shard=r.shard AND j.event_id=r.event_id;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

REVOKE ALL ON tammarpg.s1_dlq FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg.prepare_s1_hours(timestamptz,integer),
    tammarpg.retire_s1_hour(integer,integer),tammarpg.prune_s1_cold(integer,integer) FROM PUBLIC;
SELECT tammarpg.prepare_s1_hours();

-- No scheduled task is installed. Each maintenance run can compact closed
-- records and retire a whole UTC hour (default protection: 24 complete hours).
-- The active PK serializes all writers. A new writer must also check every
-- applicable history partition AFTER winning the active PK (see s1_put).
CREATE TABLE tammarpg.s1_recent (
    event_id uuid NOT NULL,
    receipt uuid,
    scheduled_at timestamptz,
    lane_id bigint NOT NULL,
    closed_hour timestamptz NOT NULL,
    signature bytea NOT NULL
) PARTITION BY RANGE(closed_hour);
CREATE TABLE tammarpg.s1_history_hour (
    closed_hour timestamptz PRIMARY KEY,
    part regclass UNIQUE NOT NULL,
    CHECK (closed_hour=date_trunc('hour',closed_hour,'UTC'))
);
REVOKE ALL ON TABLE tammarpg.s1_recent,tammarpg.s1_history_hour FROM PUBLIC;
-- A constant-size replay fence for time-ordered IDs. Never move it backwards.
CREATE TABLE tammarpg.s1_floor (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    first_v7_ms bigint NOT NULL DEFAULT 0,
    max_v7 uuid
);
INSERT INTO tammarpg.s1_floor DEFAULT VALUES;
REVOKE ALL ON TABLE tammarpg.s1_floor FROM PUBLIC;

-- Decode the leading 48 bits directly. -1 means an ID without an RFC v7 timestamp.
CREATE FUNCTION tammarpg._s1_id_ms(p_id uuid)
RETURNS bigint LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT CASE WHEN pg_catalog.get_byte(pg_catalog.uuid_send(p_id),6) >> 4 = 7
                 AND pg_catalog.get_byte(pg_catalog.uuid_send(p_id),8) >> 6 = 2
        THEN (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),0)::bigint << 40)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),1)::bigint << 32)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),2)::bigint << 24)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),3)::bigint << 16)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),4)::bigint << 8)
           | pg_catalog.get_byte(pg_catalog.uuid_send(p_id),5)::bigint
        ELSE -1::bigint END
$$;
-- Generate once per logical message and persist before the first attempt.
-- Keep 74 random bits and the RFC variant; use actual UTC Unix milliseconds.
CREATE FUNCTION tammarpg.s1_new_id()
RETURNS uuid LANGUAGE sql VOLATILE SET search_path=pg_catalog,pg_temp AS $$
    WITH seed AS MATERIALIZED (SELECT uuid_send(gen_random_uuid()) AS r)
    SELECT encode(
        substring(int8send(floor(extract(epoch FROM clock_timestamp())*1000)::bigint) FROM 3 FOR 6)
        || substring(set_byte(r,6,(get_byte(r,6) & 15) | 112) FROM 7), 'hex')::uuid
    FROM seed
$$;
REVOKE ALL ON FUNCTION tammarpg.s1_new_id() FROM PUBLIC;

-- The existing BRIN index covers finite slots. Only trimmed fallback bodies
-- need an additional access path. Normal ACKs never change this predicate.
CREATE INDEX s1_cold_trimmed ON tammarpg.s1_job(slot)
    WHERE slot='infinity' AND trimmed;

-- Drop only when the *end* of the UTC hour is at least p_keep_hours old.
CREATE FUNCTION tammarpg.retire_s1_history_hour(p_keep_hours integer DEFAULT 24)
RETURNS TABLE(closed_hour timestamptz,dropped boolean,bytes_released bigint)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h tammarpg.s1_history_hour%ROWTYPE;
    hi timestamptz;
    tab text;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 24 AND 876000 THEN
        RAISE EXCEPTION 'expected 24..876000 full history hours' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,104) THEN RETURN; END IF;
    SELECT t.* INTO h FROM tammarpg.s1_history_hour t
    WHERE t.closed_hour < date_trunc('hour',clock_timestamp())-make_interval(hours=>p_keep_hours)
    ORDER BY t.closed_hour LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    closed_hour:=h.closed_hour;
    hi:=h.closed_hour+interval '1 hour';
    tab:='s1_r' || (extract(epoch FROM h.closed_hour)::bigint/3600)::text;
    dropped:=false;
    bytes_released:=0;
    BEGIN
        LOCK TABLE ONLY tammarpg.s1_recent IN ACCESS EXCLUSIVE MODE;
        IF to_regclass(format('tammarpg.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
            SELECT FROM pg_inherits WHERE inhparent='tammarpg.s1_recent'::regclass AND inhrelid=h.part
        ) THEN RAISE EXCEPTION 'unrecognized hourly history partition'; END IF;
        EXECUTE format('LOCK TABLE tammarpg.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF hi>clock_timestamp()-make_interval(hours=>p_keep_hours) THEN RAISE lock_not_available; END IF;
        UPDATE tammarpg.s1_floor SET
            first_v7_ms=greatest(first_v7_ms,extract(epoch FROM hi)::bigint*1000)
        WHERE singleton;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing replay boundary'; END IF;
        bytes_released:=pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE tammarpg.%I',tab);
        DELETE FROM tammarpg.s1_history_hour t WHERE t.closed_hour=h.closed_hour;
        dropped:=true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released:=0;
    END;
    RETURN NEXT;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.retire_s1_history_hour(integer),tammarpg._s1_id_ms(uuid) FROM PUBLIC;
