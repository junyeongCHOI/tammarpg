-- Grant specific functions to trusted services. Lane IDs are not an access control mechanism.

-- A lease permits redelivery until ACK removes the job.
CREATE TABLE tammarpg.job (
    lane_id bigint NOT NULL REFERENCES tammarpg.lane,
    job_id bigint GENERATED ALWAYS AS IDENTITY (CACHE 256),
    payload text NOT NULL,
    expires_at timestamptz,
    visible_at timestamptz NOT NULL,
    -- Quota retries can postpone visibility after the actual lease has elapsed.
    lease_until timestamptz,
    generation bigint NOT NULL DEFAULT 0,
    hibernated boolean NOT NULL DEFAULT false,
    PRIMARY KEY (lane_id, job_id)
) PARTITION BY HASH (lane_id);

DO $$
BEGIN
    FOR i IN 0..15 LOOP
        EXECUTE format(
            'CREATE TABLE tammarpg.%I PARTITION OF tammarpg.job FOR VALUES WITH (modulus 16, remainder %s)',
            'job_' || i, i
        );
    END LOOP;
END
$$;

CREATE INDEX job_sleeping ON tammarpg.job(lane_id) WHERE hibernated;
CREATE INDEX job_due ON tammarpg.job (lane_id, visible_at, job_id) WHERE NOT hibernated;
CREATE INDEX job_expiry ON tammarpg.job (lane_id, expires_at) WHERE expires_at IS NOT NULL;

CREATE FUNCTION tammarpg.enqueue(p_lane bigint, p_payload text, p_ttl interval DEFAULT NULL)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cold boolean := tammarpg._publish_cold(p_lane); id bigint;
BEGIN
    INSERT INTO tammarpg.job (hibernated,lane_id, payload, visible_at, expires_at)
    VALUES (cold,p_lane, p_payload, statement_timestamp(), tammarpg._deadline(statement_timestamp(), p_ttl))
    RETURNING job_id INTO id;
    RETURN id;
END
$$;

CREATE FUNCTION tammarpg.enqueue_batch(p_lane bigint, p_payloads text[], p_ttl interval DEFAULT NULL)
RETURNS SETOF bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cold boolean := tammarpg._publish_cold(p_lane);
    expires timestamptz := tammarpg._deadline(statement_timestamp(), p_ttl);
BEGIN
    IF p_payloads IS NULL OR array_ndims(p_payloads) > 1 THEN
        RAISE EXCEPTION 'provide a one-dimensional payload array' USING ERRCODE = '22023';
    END IF;
    RETURN QUERY INSERT INTO tammarpg.job (hibernated,lane_id, payload, visible_at, expires_at)
        SELECT cold,p_lane, p, statement_timestamp(), expires FROM unnest(p_payloads) AS u(p)
        RETURNING job_id;
END
$$;

-- Each lease consumes new quota. Check expiry before starting delayed external work.
CREATE FUNCTION tammarpg.claim(p_lane bigint, p_limit integer DEFAULT 1,
                         p_lease interval DEFAULT interval '30 seconds')
RETURNS TABLE(job_id bigint, generation bigint, payload text,
              expires_at timestamptz, lease_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    keys text[];
    cutoff timestamptz := clock_timestamp();
    lease_end timestamptz;
    ids bigint[];
    one_id bigint;
    one_expiry timestamptz;
    grant_count integer;
    next_time timestamptz;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 OR p_lease IS NULL THEN
        RAISE EXCEPTION 'claim needs a limit of 1..10000 and a finite positive lease'
            USING ERRCODE = '22023';
    END IF;
    lease_end := tammarpg._deadline(cutoff, p_lease);
    IF p_limit = 1 THEN
        -- Preserve the missing-lane error, including an otherwise empty poll.
        -- The candidate lock keeps its expiration and ownership stable until commit.
        SELECT l.quota_keys, c.job_id, c.expires_at INTO STRICT keys, one_id, one_expiry
        FROM tammarpg.lane AS l LEFT JOIN LATERAL (
            SELECT j.job_id, j.expires_at FROM tammarpg.job AS j
            WHERE NOT j.hibernated AND j.lane_id = l.lane_id AND j.lane_id = p_lane
              AND j.visible_at <= cutoff AND (j.expires_at IS NULL OR j.expires_at > cutoff)
            ORDER BY j.visible_at, j.job_id LIMIT 1 FOR NO KEY UPDATE OF j SKIP LOCKED
        ) AS c ON true WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
        IF one_id IS NULL THEN RETURN; END IF;

        IF cardinality(keys) > 0 THEN PERFORM tammarpg.lock_quota_keys(keys); END IF;
        cutoff := clock_timestamp();
        IF one_expiry <= cutoff THEN RETURN; END IF;
        IF cardinality(keys) > 0 THEN
            SELECT q.granted, q.retry_at INTO STRICT grant_count, next_time
            FROM tammarpg._take_locked_quota(keys, 1) AS q;
            IF grant_count = 0 THEN
                UPDATE tammarpg.job AS j SET visible_at = next_time
                WHERE j.lane_id = p_lane AND j.job_id = one_id AND NOT (SELECT tammarpg._has_groups(p_lane));
                RETURN;
            END IF;
        END IF;
        lease_end := tammarpg._deadline(cutoff, p_lease);
        RETURN QUERY UPDATE tammarpg.job AS j SET visible_at = lease_end, lease_until = lease_end, generation = j.generation + 1
        WHERE j.lane_id = p_lane AND j.job_id = one_id
        RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
        RETURN;
    END IF;
    SELECT l.quota_keys INTO STRICT keys FROM tammarpg.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;

    -- Lock candidates before touching quota. Empty polls do not acquire a global
    -- counter lock. Each call acquires exactly one lane's sorted set of quota locks.
    SELECT array_agg(p.job_id ORDER BY p.visible_at, p.job_id) INTO ids
    FROM (
        SELECT j.job_id, j.visible_at FROM tammarpg.job AS j
        WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.visible_at <= cutoff
          AND (j.expires_at IS NULL OR j.expires_at > cutoff)
        ORDER BY j.visible_at, j.job_id LIMIT p_limit FOR UPDATE SKIP LOCKED
    ) AS p;
    IF ids IS NULL THEN RETURN; END IF;

    IF cardinality(keys) = 0 THEN
        -- Direct primary-key lookups avoid a generic UPDATE...FROM plan that
        -- can compare a whole backlogged lane against each candidate in turn.
        cutoff := clock_timestamp();
        lease_end := tammarpg._deadline(cutoff, p_lease);
        RETURN QUERY UPDATE tammarpg.job AS j SET visible_at = lease_end, lease_until = lease_end, generation = j.generation + 1
        WHERE j.lane_id = p_lane AND j.job_id = ANY(ids)
          AND (j.expires_at IS NULL OR j.expires_at > cutoff)
        RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
        RETURN;
    END IF;

    PERFORM tammarpg.lock_quota_keys(keys);
    cutoff := clock_timestamp();
    lease_end := tammarpg._deadline(cutoff, p_lease);
    -- Time can advance while a different lane holds a shared quota row.
    SELECT array_agg(u.id ORDER BY u.ord) INTO ids
    FROM unnest(ids) WITH ORDINALITY AS u(id, ord)
    JOIN tammarpg.job AS j ON j.lane_id = p_lane AND j.job_id = u.id
    WHERE j.expires_at IS NULL OR j.expires_at > cutoff;
    IF ids IS NULL THEN RETURN; END IF;

    SELECT q.granted, q.retry_at INTO STRICT grant_count, next_time
    FROM tammarpg._take_locked_quota(keys, cardinality(ids)) AS q;
    IF grant_count < cardinality(ids) THEN
        UPDATE tammarpg.job AS j SET visible_at = next_time
        WHERE j.lane_id = p_lane AND j.job_id = ANY(ids[grant_count+1:cardinality(ids)]) AND NOT (SELECT tammarpg._has_groups(p_lane));
    END IF;
    IF grant_count > 0 THEN
        RETURN QUERY
        UPDATE tammarpg.job AS j SET visible_at = lease_end, lease_until = lease_end, generation = j.generation + 1
        WHERE j.lane_id = p_lane AND j.job_id = ANY(ids[1:grant_count])
        RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
    END IF;
END
$$;

-- Only the latest generation may ACK. Repeating an ACK after deletion returns false.
CREATE FUNCTION tammarpg.ack(p_lane bigint, p_job_id bigint, p_generation bigint)
RETURNS boolean LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    WITH done AS (
        DELETE FROM tammarpg.job AS j
        WHERE j.lane_id = p_lane AND j.job_id = p_job_id
          AND j.generation = p_generation AND p_generation > 0
        RETURNING 1
    )
    SELECT EXISTS (SELECT FROM done)
$$;

CREATE FUNCTION tammarpg.ack_batch(p_lane bigint, p_ids bigint[], p_generations bigint[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    completed integer;
BEGIN
    IF p_ids IS NULL OR p_generations IS NULL OR array_ndims(p_ids) > 1
       OR array_ndims(p_generations) > 1 OR cardinality(p_ids) <> cardinality(p_generations) THEN
        RAISE EXCEPTION 'provide equally sized one-dimensional id and generation arrays'
            USING ERRCODE = '22023';
    END IF;
    DELETE FROM tammarpg.job AS j USING unnest(p_ids, p_generations) AS u(id, gen)
    WHERE j.lane_id = p_lane AND j.job_id = u.id AND j.generation = u.gen AND u.gen > 0;
    GET DIAGNOSTICS completed = ROW_COUNT;
    RETURN completed;
END
$$;

-- A live lease protects an expired job. Generation zero has no worker.
CREATE FUNCTION tammarpg.prune_expired(p_lane bigint, p_limit integer DEFAULT 1000)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cutoff timestamptz := clock_timestamp();
    pruned integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'prune limit must be 1..10000' USING ERRCODE = '22023';
    END IF;
    WITH picked AS (
        SELECT j.job_id FROM tammarpg.job AS j
        WHERE j.lane_id = p_lane AND j.expires_at <= cutoff
          AND (j.lease_until IS NULL OR j.lease_until <= cutoff)
        ORDER BY j.expires_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    )
    DELETE FROM tammarpg.job AS j USING picked AS p WHERE j.lane_id = p_lane AND j.job_id = p.job_id;
    GET DIAGNOSTICS pruned = ROW_COUNT;
    RETURN pruned;
END
$$;

REVOKE ALL ON FUNCTION tammarpg._deadline(timestamptz, interval),
    tammarpg.enqueue(bigint,text,interval), tammarpg.enqueue_batch(bigint,text[],interval),
    tammarpg.claim(bigint,integer,interval), tammarpg.ack(bigint,bigint,bigint),
    tammarpg.ack_batch(bigint,bigint[],bigint[]), tammarpg.prune_expired(bigint,integer)
    FROM PUBLIC;

-- A pack shares one lane and expiry. ACK the returned range only after processing it.
-- After a crash, replay begins at the first unacknowledged offset.

CREATE TABLE tammarpg.pack_state (
    lane_id bigint NOT NULL REFERENCES tammarpg.lane,
    pack_id bigint GENERATED ALWAYS AS IDENTITY (CACHE 256),
    item_count integer NOT NULL CHECK (item_count BETWEEN 1 AND 1000),
    acked_through integer NOT NULL DEFAULT 0,
    trimmed_through integer NOT NULL DEFAULT 0,
    issued_through integer NOT NULL DEFAULT 0,
    generation bigint NOT NULL DEFAULT 0,
    visible_at timestamptz NOT NULL,
    lease_until timestamptz,
    expires_at timestamptz,
    hibernated boolean NOT NULL DEFAULT false,
    PRIMARY KEY (lane_id, pack_id),
    CHECK (0 <= trimmed_through AND trimmed_through <= acked_through AND acked_through <= issued_through AND issued_through <= item_count)
);

-- Lease and ACK updates never rewrite the immutable payload array.
CREATE TABLE tammarpg.pack_data (
    lane_id bigint NOT NULL,
    pack_id bigint NOT NULL,
    payloads text[] NOT NULL,
    PRIMARY KEY (lane_id, pack_id),
    FOREIGN KEY (lane_id, pack_id) REFERENCES tammarpg.pack_state ON DELETE CASCADE
);

CREATE INDEX pack_state_sleeping ON tammarpg.pack_state(lane_id) WHERE hibernated;
CREATE INDEX pack_due ON tammarpg.pack_state(lane_id, visible_at, pack_id) WHERE NOT hibernated;
CREATE INDEX pack_body_pending ON tammarpg.pack_state(pack_id) WHERE trimmed_through<acked_through;
CREATE INDEX pack_expiry ON tammarpg.pack_state(lane_id, expires_at) WHERE expires_at IS NOT NULL;

CREATE FUNCTION tammarpg.enqueue_pack(p_lane bigint, p_payloads text[], p_ttl interval DEFAULT NULL)
RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cold boolean := tammarpg._publish_cold(p_lane);
    new_id bigint;
    expires timestamptz := tammarpg._deadline(statement_timestamp(), p_ttl);
BEGIN
    IF p_payloads IS NULL OR cardinality(p_payloads) NOT BETWEEN 1 AND 1000
        OR array_ndims(p_payloads) <> 1 OR array_lower(p_payloads, 1) <> 1 THEN
        RAISE EXCEPTION 'supply a one-dimensional, 1-based pack of 1..1000 items'
            USING ERRCODE = '22023';
    END IF;
    IF array_position(p_payloads, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'pack payloads cannot contain nulls' USING ERRCODE = '22023';
    END IF;
    INSERT INTO tammarpg.pack_state(hibernated,lane_id,item_count,visible_at,expires_at)
    VALUES (cold,p_lane,cardinality(p_payloads),statement_timestamp(),expires) RETURNING pack_id INTO new_id;
    INSERT INTO tammarpg.pack_data(lane_id,pack_id,payloads) VALUES (p_lane,new_id,p_payloads);
    RETURN new_id;
END
$$;

CREATE FUNCTION tammarpg.claim_pack(p_lane bigint, p_limit integer DEFAULT 1000,
                              p_lease interval DEFAULT interval '30 seconds')
RETURNS TABLE(pack_id bigint, generation bigint, first_offset integer, last_offset integer,
              payloads text[], expires_at timestamptz, lease_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cutoff timestamptz := clock_timestamp();
    lease_end timestamptz;
    keys text[];
    chosen tammarpg.pack_state%ROWTYPE;
    wanted integer;
    allowed integer;
    next_time timestamptz;
    end_offset integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 OR p_lease IS NULL THEN
        RAISE EXCEPTION 'claim_pack needs a limit of 1..1000 and a finite positive lease'
            USING ERRCODE = '22023';
    END IF;
    PERFORM tammarpg._deadline(cutoff,p_lease);
    SELECT l.quota_keys INTO STRICT keys FROM tammarpg.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
    SELECT s.* INTO chosen FROM tammarpg.pack_state AS s
    WHERE NOT s.hibernated AND s.lane_id = p_lane AND s.visible_at <= cutoff
      AND (s.expires_at IS NULL OR s.expires_at > cutoff)
    ORDER BY s.visible_at, s.pack_id LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;
    -- After a lost lease, restart at the durable checkpoint. A smaller current
    -- limit/quota may divide the replay into multiple ranges.
    wanted := least(p_limit,
        CASE WHEN chosen.issued_through > chosen.acked_through
             THEN chosen.issued_through ELSE chosen.item_count END - chosen.acked_through);

    IF cardinality(keys) > 0 THEN
        PERFORM tammarpg.lock_quota_keys(keys);
    END IF;
    cutoff := clock_timestamp();
    IF chosen.expires_at IS NOT NULL AND chosen.expires_at <= cutoff THEN RETURN; END IF;
    IF cardinality(keys) > 0 THEN
        SELECT q.granted, q.retry_at INTO STRICT allowed,next_time FROM tammarpg._take_locked_quota(keys,wanted) AS q;
        IF allowed = 0 THEN
            UPDATE tammarpg.pack_state AS s SET visible_at = next_time
            WHERE s.lane_id = p_lane AND s.pack_id = chosen.pack_id AND NOT (SELECT tammarpg._has_groups(p_lane));
            RETURN;
        END IF;
    ELSE
        allowed := wanted;
    END IF;

    lease_end := tammarpg._deadline(cutoff,p_lease);
    end_offset := chosen.acked_through + allowed;
    UPDATE tammarpg.pack_state AS s
    SET visible_at = lease_end, lease_until = lease_end,
        issued_through = end_offset, generation = chosen.generation + 1
    WHERE s.lane_id = p_lane AND s.pack_id = chosen.pack_id;

    RETURN QUERY
    SELECT chosen.pack_id, chosen.generation + 1, chosen.acked_through + 1, end_offset,
        CASE WHEN chosen.acked_through = 0 AND end_offset = chosen.item_count THEN d.payloads
             ELSE d.payloads[(chosen.acked_through-chosen.trimmed_through+1):(end_offset-chosen.trimmed_through)] END,
        chosen.expires_at, lease_end
    FROM tammarpg.pack_data AS d WHERE d.lane_id = p_lane AND d.pack_id = chosen.pack_id;
END
$$;

CREATE FUNCTION tammarpg.ack_pack(p_lane bigint, p_pack_id bigint, p_generation bigint)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    chosen tammarpg.pack_state%ROWTYPE;
BEGIN
    SELECT s.* INTO chosen FROM tammarpg.pack_state AS s
    WHERE s.lane_id = p_lane AND s.pack_id = p_pack_id AND s.generation = p_generation
      AND s.issued_through > s.acked_through FOR UPDATE;
    IF NOT FOUND THEN RETURN false; END IF;
    IF chosen.issued_through = chosen.item_count THEN
        DELETE FROM tammarpg.pack_state AS s WHERE s.lane_id = p_lane AND s.pack_id = p_pack_id;
    ELSE
        UPDATE tammarpg.pack_state AS s
        SET acked_through = chosen.issued_through, visible_at = clock_timestamp(), lease_until = NULL
        WHERE s.lane_id = p_lane AND s.pack_id = p_pack_id;
    END IF;
    RETURN true;
END
$$;

-- Drop an acknowledged prefix off the hot ACK path. Lock the same state row
-- as issue/ACK so its offset and the corresponding array version move together.
CREATE FUNCTION tammarpg.prune_pack_bodies(p_limit integer DEFAULT 500)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE n integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE invalid_parameter_value;
    END IF;
    WITH todo AS MATERIALIZED (
        SELECT s.lane_id,s.pack_id,s.acked_through,s.trimmed_through
        FROM tammarpg.pack_state s WHERE s.trimmed_through<s.acked_through
        ORDER BY s.pack_id LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    ), kept AS (
        UPDATE tammarpg.pack_data d SET payloads=d.payloads[(t.acked_through-t.trimmed_through+1):]
        FROM todo t WHERE (d.lane_id,d.pack_id)=(t.lane_id,t.pack_id)
        RETURNING t.lane_id,t.pack_id,t.acked_through
    )
    UPDATE tammarpg.pack_state s SET trimmed_through=k.acked_through
    FROM kept k WHERE (s.lane_id,s.pack_id)=(k.lane_id,k.pack_id);
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.prune_pack_bodies(integer) FROM PUBLIC;

CREATE FUNCTION tammarpg.prune_expired_packs(p_lane bigint, p_limit integer DEFAULT 1000)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    cutoff timestamptz := clock_timestamp();
    pruned integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'prune limit must be 1..10000' USING ERRCODE = '22023';
    END IF;
    WITH picked AS (
        SELECT s.pack_id FROM tammarpg.pack_state AS s
        WHERE s.lane_id = p_lane AND s.expires_at <= cutoff
          AND (s.lease_until IS NULL OR s.lease_until <= cutoff)
        ORDER BY s.expires_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    )
    DELETE FROM tammarpg.pack_state AS s USING picked AS p WHERE s.lane_id = p_lane AND s.pack_id = p.pack_id;
    GET DIAGNOSTICS pruned = ROW_COUNT;
    RETURN pruned;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.enqueue_pack(bigint,text[],interval),
    tammarpg.claim_pack(bigint,integer,interval), tammarpg.ack_pack(bigint,bigint,bigint),
    tammarpg.prune_expired_packs(bigint,integer) FROM PUBLIC;

-- Optional single-message admission with bounded, per-lane permit reservations.
-- All participating lanes must use the same writer.

CREATE TABLE tammarpg.lane_reserve (
    lane_id bigint PRIMARY KEY REFERENCES tammarpg.lane ON DELETE CASCADE,
    block_size integer NOT NULL CHECK (block_size BETWEEN 1 AND 1024),
    quota_keys text[] NOT NULL,
    remaining integer NOT NULL DEFAULT 0 CHECK (remaining >= 0 AND remaining <= block_size),
    valid_from timestamptz,
    valid_until timestamptz
) WITH (fillfactor = 70);

-- Only the holder of this lane's row lock writes a denial. It commits or
-- rolls back with the corresponding quota charge. While this timestamp is
-- in the future and no reservation remains, at least one dimension cannot
-- reopen. Key changes and reservation reconfiguration invalidate the cache.
ALTER TABLE tammarpg.lane_reserve ADD COLUMN retry_at timestamptz;

-- Administrative operations follow lane -> reserve order. A policy change
-- discards unused permits without adding them back to a shared counter.
CREATE FUNCTION tammarpg._reset_reserve() RETURNS trigger
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    UPDATE tammarpg.lane_reserve SET quota_keys = NEW.quota_keys, remaining = 0,
        valid_from = NULL, valid_until = NULL, retry_at = NULL WHERE lane_id = NEW.lane_id;
    RETURN NULL;
END
$$;
CREATE TRIGGER reset_reserve_after_policy_change AFTER UPDATE OF quota_keys ON tammarpg.lane
FOR EACH ROW WHEN (OLD.quota_keys IS DISTINCT FROM NEW.quota_keys)
EXECUTE FUNCTION tammarpg._reset_reserve();

CREATE FUNCTION tammarpg.configure_reserve(p_lane bigint, p_block_size integer) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    keys text[];
BEGIN
    IF p_block_size IS NULL OR p_block_size NOT BETWEEN 1 AND 1024 THEN
        RAISE EXCEPTION 'reserve block size must be 1..1024' USING ERRCODE = '22023';
    END IF;
    -- Serialize first provisioning with group policy changes. A newly
    -- created cache cannot be missed by an in-progress pause or rate edit.
    PERFORM pg_advisory_xact_lock(1634828657,7);
    SELECT l.quota_keys INTO STRICT keys FROM tammarpg.lane AS l WHERE l.lane_id = p_lane FOR NO KEY UPDATE;
    INSERT INTO tammarpg.lane_reserve(lane_id, block_size, quota_keys) VALUES(p_lane, p_block_size, keys)
    ON CONFLICT (lane_id) DO UPDATE SET block_size = excluded.block_size,
        quota_keys = excluded.quota_keys, remaining = 0, valid_from = NULL, valid_until = NULL, retry_at = NULL
    WHERE tammarpg.lane_reserve.block_size <> excluded.block_size OR tammarpg.lane_reserve.quota_keys <> excluded.quota_keys;
END
$$;

-- Returns no rows for an unconfigured lane. Both queue modes lock their
-- candidate first and use the same reservation accounting in this transaction.
CREATE FUNCTION tammarpg._reserve_one(p_lane bigint, expiry timestamptz)
RETURNS TABLE(allowed boolean, retry_at timestamptz, admitted_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    s tammarpg.lane_reserve%ROWTYPE;
    t timestamptz;
    n integer;
    next_time timestamptz;
BEGIN
    SELECT r.* INTO s FROM tammarpg.lane_reserve AS r WHERE r.lane_id = p_lane FOR NO KEY UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    t := clock_timestamp();
    admitted_at := t;
    allowed := false;
    IF expiry <= t THEN RETURN NEXT; RETURN; END IF;

    IF cardinality(s.quota_keys) = 0 THEN
        allowed := true;
    ELSIF s.remaining > 0 AND t >= s.valid_from AND t < s.valid_until THEN
        -- A live reservation never needs a global quota read. Check the TTL
        -- after the row lock, even on a cache hit.
        UPDATE tammarpg.lane_reserve SET remaining = s.remaining - 1 WHERE lane_id = p_lane;
        allowed := true;
    ELSIF t < s.retry_at THEN
        -- A partial grant may have supplied the last permits of a long
        -- window. A shorter window expiring cannot replenish that budget.
        IF s.remaining > 0 AND t >= s.valid_until THEN
            UPDATE tammarpg.lane_reserve SET remaining = 0 WHERE lane_id = p_lane;
        END IF;
        retry_at := s.retry_at;
    ELSE
        PERFORM tammarpg.lock_quota_keys(s.quota_keys);
        t := clock_timestamp();
        admitted_at := t;
        IF expiry <= t THEN RETURN NEXT; RETURN; END IF;
        SELECT q.granted, q.retry_at INTO STRICT n, next_time
        FROM tammarpg._take_locked_quota_at(s.quota_keys, s.block_size, t) AS q;
        IF n = 0 THEN
            UPDATE tammarpg.lane_reserve SET remaining = 0, valid_from = NULL,
                valid_until = NULL, retry_at = next_time WHERE lane_id = p_lane;
            retry_at := next_time;
        ELSE
            -- The first permit is spent at the same instant used for TTL and
            -- quota. Remaining permits are valid only in the intersection.
            SELECT max(q.window_start), min(q.window_start + make_interval(secs => q.window_seconds))
            INTO s.valid_from, s.valid_until FROM tammarpg.quota AS q WHERE q.quota_key = ANY(s.quota_keys);
            UPDATE tammarpg.lane_reserve SET remaining = n - 1, valid_from = s.valid_from,
                valid_until = s.valid_until, retry_at = next_time WHERE lane_id = p_lane;
            allowed := true;
        END IF;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION tammarpg._reserve_one(bigint,timestamptz) FROM PUBLIC;

CREATE FUNCTION tammarpg.claim_reserved(p_lane bigint, p_lease interval DEFAULT interval '30 seconds')
RETURNS TABLE(job_id bigint, generation bigint, payload text, expires_at timestamptz, lease_until timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    id bigint;
    expiry timestamptz;
    t timestamptz := clock_timestamp();
    allowed boolean;
    next_time timestamptz;
BEGIN
    IF p_lease IS NULL THEN RAISE EXCEPTION 'lease is required' USING ERRCODE = '22023'; END IF;
    PERFORM tammarpg._deadline(t, p_lease);
    SELECT j.job_id, j.expires_at INTO id, expiry FROM tammarpg.job AS j
    WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.visible_at <= t AND (j.expires_at IS NULL OR j.expires_at > t)
    ORDER BY j.visible_at, j.job_id LIMIT 1 FOR UPDATE SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;

    SELECT r.allowed, r.retry_at, r.admitted_at INTO STRICT allowed, next_time, t
    FROM tammarpg._reserve_one(p_lane, expiry) AS r;
    IF NOT allowed THEN
        IF next_time IS NOT NULL THEN
            UPDATE tammarpg.job AS j SET visible_at = next_time
            WHERE j.lane_id = p_lane AND j.job_id = id AND NOT (SELECT tammarpg._has_groups(p_lane));
        END IF;
        RETURN;
    END IF;
    RETURN QUERY UPDATE tammarpg.job AS j SET visible_at = tammarpg._deadline(t, p_lease),
        lease_until = tammarpg._deadline(t, p_lease), generation = j.generation + 1
    WHERE j.lane_id = p_lane AND j.job_id = id
    RETURNING j.job_id, j.generation, j.payload, j.expires_at, j.visible_at;
END
$$;

REVOKE ALL ON TABLE tammarpg.lane_reserve FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg._reset_reserve(), tammarpg.configure_reserve(bigint,integer),
    tammarpg.claim_reserved(bigint,interval) FROM PUBLIC;

-- One completed job per ACK, and at most one next job.

CREATE FUNCTION tammarpg.ack_and_claim(
    p_lane bigint,
    p_done_id bigint,
    p_done_generation bigint,
    p_lease interval DEFAULT interval '30 seconds'
) RETURNS TABLE(
    acknowledged boolean,
    job_id bigint,
    generation bigint,
    payload text,
    expires_at timestamptz,
    lease_until timestamptz
) LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR p_done_id IS NULL OR p_done_generation IS NULL THEN
        RAISE EXCEPTION 'lane and previously issued job ID and generation are required'
            USING ERRCODE = '22023';
    END IF;

    acknowledged := tammarpg.ack(p_lane, p_done_id, p_done_generation);
    IF acknowledged THEN
        -- Both changes commit together. A replay of an already committed call
        -- must not claim a second item. An unseen lease can expire and be reissued.
        SELECT c.job_id, c.generation, c.payload, c.expires_at, c.lease_until
        INTO job_id, generation, payload, expires_at, lease_until
        FROM tammarpg.claim(p_lane, 1, p_lease) AS c;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.ack_and_claim(bigint, bigint, bigint, interval) FROM PUBLIC;

CREATE FUNCTION tammarpg.ack_and_claim_reserved(
    p_lane bigint,
    p_done_id bigint,
    p_done_generation bigint,
    p_lease interval DEFAULT interval '30 seconds'
) RETURNS TABLE(
    acknowledged boolean,
    job_id bigint,
    generation bigint,
    payload text,
    expires_at timestamptz,
    lease_until timestamptz
) LANGUAGE plpgsql SECURITY INVOKER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR p_done_id IS NULL OR p_done_generation IS NULL THEN
        RAISE EXCEPTION 'lane and previously issued job ID and generation are required'
            USING ERRCODE = '22023';
    END IF;

    acknowledged := tammarpg.ack(p_lane, p_done_id, p_done_generation);
    IF acknowledged THEN
        SELECT c.job_id, c.generation, c.payload, c.expires_at, c.lease_until
        INTO job_id, generation, payload, expires_at, lease_until
        FROM tammarpg.claim_reserved(p_lane, p_lease) AS c;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.ack_and_claim_reserved(bigint, bigint, bigint, interval) FROM PUBLIC;
