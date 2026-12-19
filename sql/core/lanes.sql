CREATE TABLE tammarpg.lane (
    lane_id bigint PRIMARY KEY,
    quota_keys text[] NOT NULL DEFAULT ARRAY[]::text[],
    accepting boolean NOT NULL DEFAULT true,
    hibernate boolean NOT NULL DEFAULT false,
    waking boolean NOT NULL DEFAULT false,
    hibernate_due timestamptz,
    hibernate_run timestamptz,
    -- Batches a worker takes from this lane per turn, relative to other ready lanes.
    weight smallint NOT NULL DEFAULT 1 CHECK (weight BETWEEN 1 AND 1000)
);

CREATE FUNCTION tammarpg.shard_for(id uuid) RETURNS integer
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT pg_catalog.get_byte(pg_catalog.sha256(pg_catalog.uuid_send(id)),0) & 15
$$;

-- Internal receipts and batch IDs: 48-bit UTC milliseconds, then 74 random
-- bits (UUIDv7 layout). New B-tree keys land near the right edge instead of on
-- a random leaf, so a large index needs far fewer full-page images in WAL.
CREATE FUNCTION tammarpg._uuid7() RETURNS uuid
LANGUAGE sql VOLATILE PARALLEL SAFE AS $$
    SELECT overlay(overlay(pg_catalog.gen_random_uuid()::text
        PLACING pg_catalog.concat(
            pg_catalog.lpad(pg_catalog.to_hex(pg_catalog.floor(extract(epoch FROM pg_catalog.statement_timestamp())*1000)::bigint >> 16),8,'0'),'-',
            pg_catalog.lpad(pg_catalog.to_hex(pg_catalog.floor(extract(epoch FROM pg_catalog.statement_timestamp())*1000)::bigint & 65535),4,'0'))
        FROM 1 FOR 13) PLACING '7' FROM 15 FOR 1)::uuid
$$;
REVOKE ALL ON FUNCTION tammarpg._uuid7() FROM PUBLIC;

CREATE FUNCTION tammarpg._deadline(p_now timestamptz, p_duration interval)
RETURNS timestamptz LANGUAGE plpgsql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    deadline timestamptz;
BEGIN
    IF NOT isfinite(p_duration) THEN
        RAISE EXCEPTION 'duration must be finite' USING ERRCODE = '22023';
    END IF;
    deadline := p_now + p_duration;
    IF deadline <= p_now THEN
        RAISE EXCEPTION 'duration must end in the future' USING ERRCODE = '22023';
    END IF;
    RETURN deadline;
END
$$;

-- Each claim, including redelivery, costs one permit per key.
-- Windows align to the Unix epoch using the database clock.

CREATE TABLE tammarpg.quota (
    quota_key text COLLATE "C" PRIMARY KEY
        CHECK (btrim(quota_key) <> '' AND octet_length(quota_key) <= 256),
    window_seconds integer NOT NULL CHECK (window_seconds > 0),
    capacity bigint NOT NULL CHECK (capacity > 0),
    window_start timestamptz,
    used bigint NOT NULL DEFAULT 0,
    group_state text CHECK (group_state IN ('ACTIVE','PAUSED','DRAINING','STOPPED','CANCELLED')),
    group_hold_until timestamptz,
    CHECK (used>=0 AND (group_state IS NOT NULL OR used<=capacity))
) WITH (fillfactor = 70);

-- Replaying setup must not reset counters or change a live policy.
CREATE FUNCTION tammarpg.set_quota(
    i_key text, i_window_seconds integer, i_capacity bigint
) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF i_key IS NULL OR btrim(i_key) = '' OR octet_length(i_key) > 256
       OR i_window_seconds IS NULL OR i_window_seconds < 1
       OR i_capacity IS NULL OR i_capacity < 1 THEN
        RAISE EXCEPTION 'invalid quota key, window length, or capacity'
            USING ERRCODE = '22023';
    END IF;
    INSERT INTO tammarpg.quota (quota_key, window_seconds, capacity)
    VALUES (i_key, i_window_seconds, i_capacity)
    ON CONFLICT (quota_key) DO NOTHING;
    IF NOT EXISTS (
        SELECT 1 FROM tammarpg.quota AS q WHERE q.quota_key = i_key
          AND q.window_seconds = i_window_seconds AND q.capacity = i_capacity
    ) THEN
        RAISE EXCEPTION 'quota % already exists with a different policy', i_key
            USING ERRCODE = '22023';
    END IF;
END
$$;

-- Always lock quota rows in bytewise order until the claim commits.
CREATE FUNCTION tammarpg.lock_quota_keys(i_keys text[])
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    v_count integer := coalesce(cardinality(i_keys), 0);
    v_distinct integer;
    v_locked integer;
BEGIN
    IF v_count = 0 THEN RETURN; END IF;
    IF array_ndims(i_keys) <> 1 THEN
        RAISE EXCEPTION 'invalid quota key list' USING ERRCODE = '22023';
    END IF;
    PERFORM q.quota_key FROM tammarpg.quota AS q WHERE q.quota_key = ANY(i_keys)
    ORDER BY q.quota_key FOR NO KEY UPDATE;
    GET DIAGNOSTICS v_locked = ROW_COUNT;
    -- The constrained unique primary key yields one row per distinct valid
    -- key. Expand and classify the input array only when the count differs.
    IF v_locked <> v_count THEN
        IF EXISTS (SELECT 1 FROM unnest(i_keys) AS k(value)
                   WHERE k.value IS NULL OR btrim(k.value) = '' OR octet_length(k.value) > 256) THEN
            RAISE EXCEPTION 'invalid quota key list' USING ERRCODE = '22023';
        END IF;
        SELECT count(DISTINCT k.value COLLATE "C") INTO v_distinct FROM unnest(i_keys) AS k(value);
        IF v_distinct <> v_count THEN
            RAISE EXCEPTION 'quota keys must be unique' USING ERRCODE = '22023';
        END IF;
        RAISE EXCEPTION 'unknown quota key in %', i_keys USING ERRCODE = '22023';
    END IF;
END
$$;

-- The caller locks all keys before sampling p_now for TTL and quota checks.
-- Charge the largest prefix all dimensions allow and return the next window.
CREATE FUNCTION tammarpg._take_locked_quota_at(
    i_keys text[], i_wanted integer, p_now timestamptz
)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    v_epoch CONSTANT timestamptz := '1970-01-01 00:00:00+00';
    v_quota tammarpg.quota%ROWTYPE;
    v_seconds integer;
    v_uniform boolean := true;
    v_width interval;
    v_start timestamptz;
    v_next timestamptz;
    v_available bigint;
BEGIN
    IF i_wanted IS NULL OR i_wanted < 1 THEN
        RAISE EXCEPTION 'requested permit count must be positive'
            USING ERRCODE = '22023';
    END IF;
    IF p_now IS NULL OR NOT isfinite(p_now) THEN
        RAISE EXCEPTION 'finite admission timestamp required' USING ERRCODE = '22023';
    END IF;
    granted := i_wanted;
    retry_at := NULL;
    IF coalesce(cardinality(i_keys), 0) = 0 THEN
        RETURN NEXT;
        RETURN;
    END IF;
    FOR v_quota IN SELECT * FROM tammarpg.quota AS q WHERE q.quota_key = ANY(i_keys)
    LOOP
        -- Inspect the same locked tuple already needed for rate accounting.
        IF v_quota.group_state IS NOT NULL THEN
            IF v_quota.group_state NOT IN ('ACTIVE','DRAINING') THEN
                granted:=0; retry_at:='infinity'; RETURN NEXT; RETURN;
            ELSIF v_quota.group_hold_until>p_now AND v_quota.capacity<9223372036854775807 THEN
                granted:=0; retry_at:=v_quota.group_hold_until; RETURN NEXT; RETURN;
            END IF;
        END IF;
        -- Reuse the window boundary while adjacent quotas have the same width.
        IF v_seconds IS DISTINCT FROM v_quota.window_seconds THEN
            IF v_seconds IS NOT NULL THEN v_uniform := false; END IF;
            v_seconds := v_quota.window_seconds;
            v_width := make_interval(secs => v_seconds);
            v_start := date_bin(v_width, p_now, v_epoch);
        END IF;
        v_next := v_start + v_width;
        IF v_quota.window_start > v_start THEN
            -- If the wall clock moves backwards, never reopen a past window.
            v_available := 0;
            v_next := v_quota.window_start;
            IF v_quota.used >= v_quota.capacity THEN
                v_next := v_next + v_width;
            END IF;
        ELSIF v_quota.window_start = v_start THEN
            v_available := greatest(0,v_quota.capacity - v_quota.used);
        ELSE
            v_available := v_quota.capacity;
        END IF;
        IF v_available < granted THEN
            granted := v_available::integer;
            retry_at := v_next;
        ELSIF v_available = granted THEN
            retry_at := greatest(retry_at, v_next);
        END IF;
    END LOOP;
    IF granted = i_wanted THEN retry_at := NULL; END IF;
    IF granted > 0 AND v_uniform THEN
        UPDATE tammarpg.quota AS q
        SET window_start = v_start,
            used = granted + CASE WHEN q.window_start = v_start THEN q.used ELSE 0::bigint END
        WHERE q.quota_key = ANY(i_keys);
    ELSIF granted > 0 THEN
        UPDATE tammarpg.quota AS q
        SET window_start = date_bin(make_interval(secs => q.window_seconds), p_now, v_epoch),
            used = granted + CASE
                WHEN q.window_start = date_bin(make_interval(secs => q.window_seconds), p_now, v_epoch)
                THEN q.used ELSE 0::bigint END
        WHERE q.quota_key = ANY(i_keys);
    END IF;
    RETURN NEXT;
END
$$;

-- Compatibility for existing callers which don't record a dispatch timestamp.
CREATE FUNCTION tammarpg._take_locked_quota(i_keys text[], i_wanted integer)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE sql SET search_path = pg_catalog AS $$
    SELECT * FROM tammarpg._take_locked_quota_at(i_keys, i_wanted, clock_timestamp())
$$;

CREATE FUNCTION tammarpg.take_quota(i_keys text[], i_wanted integer)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    PERFORM tammarpg.lock_quota_keys(i_keys);
    RETURN QUERY SELECT q.granted, q.retry_at
                 FROM tammarpg._take_locked_quota_at(i_keys, i_wanted, clock_timestamp()) AS q;
END
$$;

REVOKE ALL ON TABLE tammarpg.quota FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg.set_quota(text, integer, bigint),
                       tammarpg.lock_quota_keys(text[]), tammarpg.take_quota(text[], integer),
                       tammarpg._take_locked_quota(text[],integer),
                       tammarpg._take_locked_quota_at(text[],integer,timestamptz)
FROM PUBLIC;
