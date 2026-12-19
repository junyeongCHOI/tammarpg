-- Payloads only. UUID ownership, dispatch and terminal states outlive a partition.
CREATE TABLE tammarpg.ttl_payload (
    expires_at timestamptz NOT NULL,
    id uuid NOT NULL,
    is_block boolean NOT NULL,
    payload text,
    bodies bytea[],
    PRIMARY KEY (expires_at,id,is_block),
    CHECK (CASE WHEN is_block THEN payload IS NULL AND bodies IS NOT NULL
                ELSE payload IS NOT NULL AND bodies IS NULL END)
) PARTITION BY RANGE (expires_at);
ALTER TABLE tammarpg.ttl_payload ALTER COLUMN bodies SET STORAGE EXTERNAL;

CREATE TABLE tammarpg.ttl_hour (
    starts_at timestamptz PRIMARY KEY,
    part regclass NOT NULL UNIQUE,
    retire_retry_at timestamptz NOT NULL DEFAULT '-infinity',
    CHECK (starts_at = date_trunc('hour', starts_at, 'UTC'))
);

-- No DDL on a producer or worker connection. Preserve arbitrary TTLs and
-- uninterrupted publication during a scheduler outage using inline storage.
CREATE FUNCTION tammarpg._uses_hour(p_expires timestamptz) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog,pg_temp AS $$
    SELECT CASE WHEN p_expires IS NULL THEN false ELSE EXISTS (
        SELECT FROM tammarpg.ttl_hour h WHERE h.starts_at = date_trunc('hour', p_expires, 'UTC')
    ) END
$$;

-- Prepare an empty table and attach it under a weaker parent lock than
-- CREATE TABLE ... PARTITION OF. This is a trusted administrative operation.
CREATE FUNCTION tammarpg.prepare_ttl_hours(
    p_start timestamptz DEFAULT clock_timestamp(), p_hours integer DEFAULT 6
) RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog,pg_temp SET TimeZone = 'UTC' AS $$
DECLARE
    lo timestamptz;
    hi timestamptz;
    tab text;
    made integer := 0;
BEGIN
    IF p_start IS NULL OR NOT isfinite(p_start) OR p_hours IS NULL OR p_hours NOT BETWEEN 1 AND 168 THEN
        RAISE EXCEPTION 'finite start and 1..168 hours required' USING ERRCODE='22023';
    END IF;
    PERFORM pg_advisory_xact_lock(170525, 101);
    lo := date_trunc('hour',p_start);
    FOR n IN 1..p_hours LOOP
        hi := lo + interval '1 hour';
        IF NOT EXISTS (SELECT FROM tammarpg.ttl_hour WHERE starts_at=lo) THEN
            tab := 'payload_h' || (extract(epoch FROM lo)::bigint / 3600)::text;
            EXECUTE format('CREATE TABLE tammarpg.%I (LIKE tammarpg.ttl_payload INCLUDING ALL, CHECK (expires_at >= %L AND expires_at < %L))', tab,lo,hi);
            EXECUTE format('ALTER TABLE tammarpg.ttl_payload ATTACH PARTITION tammarpg.%I FOR VALUES FROM (%L) TO (%L)',tab,lo,hi);
            EXECUTE format('REVOKE ALL ON TABLE tammarpg.%I FROM PUBLIC',tab);
            INSERT INTO tammarpg.ttl_hour VALUES (lo,format('tammarpg.%I',tab)::regclass);
            made := made+1;
        END IF;
        lo := hi;
    END LOOP;
    RETURN made;
END
$$;
REVOKE ALL ON TABLE tammarpg.ttl_payload,tammarpg.ttl_hour FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg._uses_hour(timestamptz), tammarpg.prepare_ttl_hours(timestamptz,integer) FROM PUBLIC;
SELECT tammarpg.prepare_ttl_hours();

-- Dedicated at-most-once dispatch.
-- A producer supplies one stable UUID for each logical action across all lanes.
-- A worker starts work only after it has confirmed the receive transaction committed.

CREATE TABLE tammarpg.once_job (
    event_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL REFERENCES tammarpg.lane,
    payload text,
    payload_hash bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    expires_at timestamptz,
    issued_at timestamptz,
    receipt uuid,
    ack_due_at timestamptz,
    acked_at timestamptz,
    failed_at timestamptz,
    error_text text,
    CHECK ((receipt IS NULL) = (issued_at IS NULL)),
    CHECK ((receipt IS NULL) = (ack_due_at IS NULL)),
    CHECK (receipt IS NOT NULL OR (acked_at IS NULL AND failed_at IS NULL)),
    CHECK (acked_at IS NULL OR failed_at IS NULL),
    hourly boolean NOT NULL DEFAULT false,
    hibernated boolean NOT NULL DEFAULT false,
    trimmed boolean NOT NULL DEFAULT false,
    CONSTRAINT once_body_location CHECK ((payload IS NULL) = (hourly OR trimmed OR acked_at IS NOT NULL))
);

CREATE INDEX once_inline_due ON tammarpg.once_job(expires_at)
    WHERE NOT hourly AND NOT trimmed AND receipt IS NULL AND expires_at IS NOT NULL;
CREATE INDEX once_preserve ON tammarpg.once_job (expires_at)
    WHERE hourly AND receipt IS NOT NULL AND acked_at IS NULL;

-- Earliest expiry first, then creation time. Expired jobs stay available to
-- operators without adding an ever-growing expired prefix to the worker scan.

CREATE INDEX once_job_sleeping ON tammarpg.once_job(lane_id) WHERE hibernated;
CREATE INDEX once_ready ON tammarpg.once_job
    (lane_id, coalesce(expires_at, 'infinity'::timestamptz), created_at, event_id)
    WHERE receipt IS NULL AND NOT hibernated;
CREATE INDEX once_timeout ON tammarpg.once_job (ack_due_at, lane_id)
    WHERE receipt IS NOT NULL AND acked_at IS NULL AND failed_at IS NULL;
CREATE INDEX once_expiry ON tammarpg.once_job (expires_at, lane_id)
    WHERE receipt IS NULL AND expires_at IS NOT NULL;
CREATE INDEX once_failure ON tammarpg.once_job (failed_at, lane_id) WHERE failed_at IS NOT NULL;

-- The durable row itself is the dead letter. There is no interval between
-- two queues, scheduled sweep, or opportunity for an expired receipt to retry.
-- Never expose the worker's ACK capability in the operator view.
CREATE VIEW tammarpg.once_dlq AS
    SELECT j.lane_id, j.event_id, coalesce(j.payload,d.payload) AS payload, j.created_at, j.expires_at, j.issued_at,
           j.ack_due_at, j.error_text, j.ack_due_at AS dead_at, 'ack_timeout'::text AS reason
    FROM tammarpg.once_job AS j
    LEFT JOIN tammarpg.ttl_payload AS d ON j.hourly AND d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.receipt IS NOT NULL AND j.acked_at IS NULL AND j.failed_at IS NULL
      AND j.ack_due_at <= statement_timestamp()
    UNION ALL
    SELECT j.lane_id, j.event_id, coalesce(j.payload,d.payload) AS payload, j.created_at, j.expires_at, j.issued_at,
           j.ack_due_at, j.error_text, j.failed_at, 'failed'
    FROM tammarpg.once_job AS j
    LEFT JOIN tammarpg.ttl_payload AS d ON j.hourly AND d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.failed_at IS NOT NULL
    UNION ALL
    SELECT j.lane_id,j.event_id,j.payload,j.created_at,j.expires_at,j.issued_at,
           j.ack_due_at,j.error_text,j.expires_at,'expired'
    FROM tammarpg.once_job j
    WHERE NOT j.hourly AND NOT j.trimmed AND j.receipt IS NULL AND j.expires_at <= statement_timestamp()
    UNION ALL
    SELECT j.lane_id,j.event_id,d.payload,j.created_at,j.expires_at,j.issued_at,
           j.ack_due_at,j.error_text,j.expires_at,'expired'
    FROM tammarpg.once_job j
    JOIN tammarpg.ttl_payload d ON d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.hourly AND j.receipt IS NULL AND j.expires_at <= statement_timestamp()
      AND j.expires_at >= (SELECT min(h.starts_at) FROM tammarpg.ttl_hour h);

-- Resolve placement and ingress in one executor call, once per request,
-- independent of item count. The lock fences STOPPED/DRAINING.
CREATE FUNCTION tammarpg._publish_flags(p_lane bigint,p_expiry timestamptz)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan AS $$
DECLARE cold boolean; accepting boolean; timed boolean;
BEGIN
    SELECT CASE WHEN l.hibernate THEN tammarpg._still_cold(l.quota_keys) ELSE false END,l.accepting,EXISTS(SELECT FROM tammarpg.ttl_hour h WHERE h.starts_at=date_trunc('hour',p_expiry,'UTC'))
    INTO cold,accepting,timed FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE OF l;
    IF NOT accepting THEN
        RAISE EXCEPTION 'lane % is closed to publishing',p_lane USING ERRCODE='55000';
    END IF;
    -- Low bit selects hourly storage, second bit skips the ready index.
    RETURN coalesce(timed::integer,0) + 2*coalesce(cold::integer,0);
END
$$;
REVOKE ALL ON FUNCTION tammarpg._publish_flags(bigint,timestamptz) FROM PUBLIC;

CREATE FUNCTION tammarpg.enqueue_once(
    p_lane bigint, p_event_id uuid, p_payload text, p_ttl interval DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    expiry timestamptz := tammarpg._deadline(statement_timestamp(),p_ttl);
    flags integer := tammarpg._publish_flags(p_lane,expiry);
    timed boolean := (flags & 1)=1;
    cold boolean := (flags & 2)=2;
    fingerprint bytea := sha256(convert_to(p_payload, 'UTF8'));
BEGIN
    IF p_lane IS NULL OR p_event_id IS NULL OR p_payload IS NULL THEN
        RAISE EXCEPTION 'lane, event ID and payload required' USING ERRCODE = '22023';
    END IF;
    INSERT INTO tammarpg.once_job (hibernated,event_id, lane_id, payload, payload_hash, expires_at, hourly)
    VALUES (cold,p_event_id,p_lane,CASE WHEN NOT timed THEN p_payload END,fingerprint,expiry,timed)
    ON CONFLICT (event_id) DO NOTHING;
    IF FOUND THEN
        IF timed THEN
            INSERT INTO tammarpg.ttl_payload(expires_at,id,is_block,payload) VALUES (expiry,p_event_id,false,p_payload);
        END IF;
        RETURN true;
    END IF;

    -- A new command sees the winner of a concurrent insert at READ COMMITTED.
    -- A matching replay never changes the original TTL or any dispatch state.
    IF NOT EXISTS (
        SELECT FROM tammarpg.once_job AS j
        WHERE j.event_id = p_event_id AND j.lane_id = p_lane AND j.payload_hash = fingerprint
    ) THEN
        RAISE EXCEPTION 'event ID reused with a different lane or payload' USING ERRCODE = '22023';
    END IF;
    RETURN false;
END
$$;

CREATE FUNCTION tammarpg._missing_body() RETURNS text
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'missing hourly queue payload, dispatch rolled back' USING ERRCODE='40001';
END
$$;
REVOKE ALL ON FUNCTION tammarpg._missing_body() FROM PUBLIC;

CREATE FUNCTION tammarpg.consume_once(
    p_lane bigint, p_timeout interval DEFAULT interval '15 minutes', p_limit integer DEFAULT 1
) RETURNS TABLE(event_id uuid, receipt uuid, payload text, expires_at timestamptz, ack_due_at timestamptz)
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    t timestamptz := clock_timestamp();
    candidate tid;
    expiry timestamptz;
    positions tid[];
    expirations timestamptz[];
    issued_count integer;
    quota_keys text[];
    allowed boolean;
    grant_count integer;
    deadline timestamptz;
BEGIN
    IF p_lane IS NULL OR p_timeout IS NULL OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'lane, positive timeout and limit of 1..10000 required' USING ERRCODE = '22023';
    END IF;
    PERFORM tammarpg._deadline(t, p_timeout);

    IF p_limit = 1 THEN
        SELECT j.ctid, j.expires_at INTO candidate, expiry FROM ONLY tammarpg.once_job AS j
        WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.receipt IS NULL
          AND coalesce(j.expires_at, 'infinity'::timestamptz) > t
        ORDER BY coalesce(j.expires_at, 'infinity'::timestamptz), j.created_at, j.event_id
        LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
        IF NOT FOUND THEN RETURN; END IF;

        SELECT r.allowed, r.admitted_at INTO allowed, t FROM tammarpg._reserve_one(p_lane, expiry) AS r;
        IF FOUND THEN
            IF NOT allowed THEN RETURN; END IF;
        ELSE
            SELECT l.quota_keys INTO STRICT quota_keys FROM tammarpg.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
            PERFORM tammarpg.lock_quota_keys(quota_keys);
            t := clock_timestamp();
            IF expiry <= t THEN RETURN; END IF;
            IF cardinality(quota_keys) > 0 THEN
                SELECT q.granted INTO STRICT grant_count FROM tammarpg._take_locked_quota_at(quota_keys, 1, t) AS q;
                IF grant_count = 0 THEN RETURN; END IF;
            END IF;
        END IF;
        deadline := tammarpg._deadline(t, p_timeout);
        RETURN QUERY
        UPDATE ONLY tammarpg.once_job AS j SET receipt = tammarpg._uuid7(), issued_at = t, ack_due_at = deadline
        WHERE j.ctid = candidate AND j.receipt IS NULL
        RETURNING j.event_id, j.receipt,
          CASE WHEN j.hourly THEN coalesce((SELECT d.payload FROM tammarpg.ttl_payload AS d
              WHERE d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block),tammarpg._missing_body())
          ELSE j.payload END, j.expires_at, j.ack_due_at;
        RETURN;
    END IF;

    -- Each item receives a separate receipt. Debit the common dimensions once
    -- for the admitted subset. A concurrent single worker owns its own reserves.
    -- Hold all candidates until commit. Their physical addresses remain
    -- stable under these row locks, so neither the TTL check nor the UPDATE
    -- needs to join the input IDs back to a growing receipt history.
    -- Both arrays consume the same ordered, locked stream. Avoid sorting
    -- two copies of the batch and carrying UUIDs through both aggregates.
    SELECT array_agg(c.pos), array_agg(c.expires_at)
    INTO positions, expirations
    FROM (
        SELECT j.ctid AS pos, j.expires_at FROM ONLY tammarpg.once_job AS j
        WHERE NOT j.hibernated AND j.lane_id = p_lane AND j.receipt IS NULL
          AND coalesce(j.expires_at, 'infinity'::timestamptz) > t
        ORDER BY coalesce(j.expires_at, 'infinity'::timestamptz), j.created_at, j.event_id
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    ) AS c;
    IF positions IS NULL THEN RETURN; END IF;
    SELECT l.quota_keys INTO STRICT quota_keys FROM tammarpg.lane AS l WHERE l.lane_id = p_lane FOR KEY SHARE OF l;
    PERFORM tammarpg.lock_quota_keys(quota_keys);
    t := clock_timestamp();
    -- Recheck time after waiting for shared quota rows. TTLs are sorted
    -- earliest first, NULLs last, so only an expired prefix can be skipped.
    IF expirations[1] <= t THEN
        SELECT array_agg(u.pos ORDER BY u.ord) INTO positions
        FROM unnest(positions, expirations) WITH ORDINALITY AS u(pos, expiry, ord)
        WHERE u.expiry IS NULL OR u.expiry > t;
        IF positions IS NULL THEN RETURN; END IF;
    END IF;

    SELECT q.granted INTO STRICT grant_count
    FROM tammarpg._take_locked_quota_at(quota_keys, cardinality(positions), t) AS q;
    IF grant_count = 0 THEN RETURN; END IF;
    deadline := tammarpg._deadline(t, p_timeout);
    RETURN QUERY
    UPDATE ONLY tammarpg.once_job AS j SET receipt = tammarpg._uuid7(), issued_at = t, ack_due_at = deadline
    WHERE j.ctid = ANY(positions[1:grant_count])
    RETURNING j.event_id, j.receipt,
          CASE WHEN j.hourly THEN coalesce((SELECT d.payload FROM tammarpg.ttl_payload AS d
              WHERE d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block),tammarpg._missing_body())
          ELSE j.payload END, j.expires_at, j.ack_due_at;
    GET DIAGNOSTICS issued_count = ROW_COUNT;
    IF issued_count <> grant_count THEN
        RAISE EXCEPTION 'lost a locked dispatch row' USING ERRCODE = '40001';
    END IF;
END
$$;

-- Terminal outcomes are mutually exclusive. A late ACK resolves an unconfirmed
-- dispatch. Its receipt remains available for retries after a lost ACK response.
CREATE FUNCTION tammarpg.ack_once(p_event_id uuid, p_receipt uuid)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    UPDATE tammarpg.once_job AS j SET acked_at = clock_timestamp(), payload = NULL
    WHERE j.event_id = p_event_id AND j.receipt = p_receipt
      AND j.failed_at IS NULL AND j.acked_at IS NULL;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS (SELECT FROM tammarpg.once_job AS j WHERE j.event_id = p_event_id
                   AND j.receipt = p_receipt AND j.acked_at IS NOT NULL);
END
$$;

CREATE FUNCTION tammarpg.fail_once(p_event_id uuid, p_receipt uuid, p_error text)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_error IS NULL OR btrim(p_error) = '' THEN
        RAISE EXCEPTION 'failure description required' USING ERRCODE = '22023';
    END IF;
    UPDATE tammarpg.once_job AS j SET failed_at = clock_timestamp(), error_text = p_error
    WHERE j.event_id = p_event_id AND j.receipt = p_receipt
      AND j.failed_at IS NULL AND j.acked_at IS NULL;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS (SELECT FROM tammarpg.once_job AS j WHERE j.event_id = p_event_id
                   AND j.receipt = p_receipt AND j.failed_at IS NOT NULL AND j.error_text = p_error);
END
$$;

REVOKE ALL ON TABLE tammarpg.once_job, tammarpg.once_dlq FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg.enqueue_once(bigint,uuid,text,interval),
    tammarpg.consume_once(bigint,interval,integer), tammarpg.ack_once(uuid,uuid),
    tammarpg.fail_once(uuid,uuid,text) FROM PUBLIC;

-- Each event retains its own identity, receipt and deadline.

CREATE FUNCTION tammarpg.enqueue_once_mask(
    p_lane bigint, p_event_ids uuid[], p_payloads text[], p_ttl interval DEFAULT NULL
) RETURNS boolean[] LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    expires timestamptz := tammarpg._deadline(statement_timestamp(), p_ttl);
    flags integer := tammarpg._publish_flags(p_lane,expires);
    timed boolean := (flags & 1)=1;
    cold boolean := (flags & 2)=2;
    added uuid[];
    inserted integer;
BEGIN
    IF p_lane IS NULL OR p_event_ids IS NULL OR p_payloads IS NULL
       OR cardinality(p_event_ids) NOT BETWEEN 1 AND 10000
       OR cardinality(p_payloads) <> cardinality(p_event_ids)
       OR array_ndims(p_event_ids) <> 1 OR array_ndims(p_payloads) <> 1 THEN
        RAISE EXCEPTION 'provide a lane and 1..10000 paired event IDs and payloads'
            USING ERRCODE = '22023';
    END IF;
    IF array_position(p_event_ids, NULL) IS NOT NULL OR array_position(p_payloads, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'event IDs and payloads cannot be null' USING ERRCODE = '22023';
    END IF;

    WITH fresh AS (
        INSERT INTO tammarpg.once_job(hibernated,event_id,lane_id,payload,payload_hash,expires_at,hourly)
        SELECT cold,i.id,p_lane,CASE WHEN NOT timed THEN i.body END,sha256(convert_to(i.body,'UTF8')),expires,timed
        FROM unnest(p_event_ids,p_payloads) WITH ORDINALITY i(id,body,ord)
        ORDER BY i.id,i.ord ON CONFLICT(event_id) DO NOTHING RETURNING event_id
    )
    SELECT coalesce(array_agg(event_id),'{}') INTO added FROM fresh;
    inserted:=cardinality(added);

    -- A second command sees a concurrent winner in READ COMMITTED. Check both
    -- previous events and repeated IDs in this request, even after ACK cleared
    -- the payload. A mismatched pair rolls back the entire insert.
    IF inserted < cardinality(p_event_ids) AND EXISTS (
        SELECT FROM unnest(p_event_ids, p_payloads) AS i(id, body)
        LEFT JOIN LATERAL (
            SELECT existing.lane_id, existing.payload_hash FROM tammarpg.once_job AS existing
            WHERE existing.event_id = i.id LIMIT 1
        ) AS j ON true
        WHERE j.lane_id IS DISTINCT FROM p_lane
           OR j.payload_hash IS DISTINCT FROM sha256(convert_to(i.body, 'UTF8'))
    ) THEN
        RAISE EXCEPTION 'event ID reused with a different lane or payload' USING ERRCODE = '22023';
    END IF;
    IF inserted=cardinality(p_event_ids) THEN
        IF timed THEN
            INSERT INTO tammarpg.ttl_payload(expires_at,id,is_block,payload)
            SELECT expires,id,false,body FROM unnest(p_event_ids,p_payloads) i(id,body);
        END IF;
        RETURN array_fill(true,ARRAY[inserted]);
    END IF;
    IF timed AND inserted>0 THEN
        INSERT INTO tammarpg.ttl_payload(expires_at,id,is_block,payload)
        SELECT DISTINCT ON (i.id) expires,i.id,false,i.body
        FROM unnest(p_event_ids,p_payloads) i(id,body)
        JOIN unnest(added) a(id) USING(id) ORDER BY i.id;
    END IF;
    RETURN ARRAY(
        SELECT a.id IS NOT NULL AND row_number() OVER (PARTITION BY i.id ORDER BY i.ord)=1
        FROM unnest(p_event_ids) WITH ORDINALITY i(id,ord)
        LEFT JOIN unnest(added) a(id) USING(id) ORDER BY i.ord
    );
END
$$;
REVOKE ALL ON FUNCTION tammarpg.enqueue_once_mask(bigint,uuid[],text[],interval) FROM PUBLIC;

CREATE FUNCTION tammarpg.enqueue_once_batch(
    p_lane bigint, p_event_ids uuid[], p_payloads text[], p_ttl interval DEFAULT NULL
) RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
    SELECT count(*)::integer FROM unnest(tammarpg.enqueue_once_mask(p_lane,p_event_ids,p_payloads,p_ttl)) v WHERE v
$$;

CREATE FUNCTION tammarpg.ack_once_batch(p_event_ids uuid[], p_receipts uuid[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    matched integer;
    pending tid[];
    changed integer;
BEGIN
    IF p_event_ids IS NULL OR p_receipts IS NULL
       OR cardinality(p_event_ids) NOT BETWEEN 1 AND 10000
       OR cardinality(p_receipts) <> cardinality(p_event_ids)
       OR array_ndims(p_event_ids) <> 1 OR array_ndims(p_receipts) <> 1 THEN
        RAISE EXCEPTION 'provide 1..10000 paired event IDs and receipts' USING ERRCODE = '22023';
    END IF;
    IF array_position(p_event_ids, NULL) IS NOT NULL OR array_position(p_receipts, NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'event IDs and receipts cannot be null' USING ERRCODE = '22023';
    END IF;
    IF EXISTS (
        SELECT FROM unnest(p_event_ids, p_receipts) AS i(id, token)
        GROUP BY i.id HAVING count(DISTINCT i.token) > 1
    ) THEN
        RAISE EXCEPTION 'multiple receipts for one event ID' USING ERRCODE = '22023';
    END IF;

    -- Drive one primary-key lookup per distinct input ID in a common lock
    -- order. A table-first join can rescan an entire lane for each input
    -- if the planner still sees the statistics of a recently emptied queue.
    SELECT count(*), array_agg(accepted.ctid) FILTER (WHERE accepted.acked_at IS NULL)
    INTO matched, pending
    FROM (
        SELECT DISTINCT i.id, i.token
        FROM unnest(p_event_ids, p_receipts) AS i(id, token)
        ORDER BY i.id, i.token
    ) AS requested
    CROSS JOIN LATERAL (
        SELECT j.ctid, j.acked_at
        FROM ONLY tammarpg.once_job AS j
        WHERE j.event_id = requested.id AND j.receipt = requested.token
          AND j.failed_at IS NULL
        FOR NO KEY UPDATE OF j
    ) AS accepted;

    -- Physical tuple IDs are safe only while these rows remain locked in
    -- this transaction. Retry hits count as successes without issuing writes.
    IF pending IS NOT NULL THEN
        UPDATE ONLY tammarpg.once_job AS j SET acked_at = clock_timestamp(), payload = NULL
        WHERE j.ctid = ANY(pending);
        GET DIAGNOSTICS changed = ROW_COUNT;
        IF changed <> cardinality(pending) THEN
            RAISE EXCEPTION 'lost a locked ACK row' USING ERRCODE = '40001';
        END IF;
    END IF;
    RETURN matched;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.enqueue_once_batch(bigint, uuid[], text[], interval),
    tammarpg.ack_once_batch(uuid[], uuid[]) FROM PUBLIC;

-- Each transaction acknowledges at most one event
-- and issues at most one new receipt. Use a short READ COMMITTED transaction.

CREATE FUNCTION tammarpg.ack_and_consume_once(
    p_lane bigint,
    p_done_id uuid,
    p_receipt uuid,
    p_timeout interval DEFAULT interval '15 minutes'
) RETURNS TABLE(
    acknowledged boolean,
    event_id uuid,
    receipt uuid,
    payload text,
    expires_at timestamptz,
    ack_due_at timestamptz
) LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR (p_done_id IS NULL) <> (p_receipt IS NULL) THEN
        RAISE EXCEPTION 'provide a lane and either both or neither of event ID and receipt'
            USING ERRCODE = '22023';
    END IF;

    acknowledged := false;
    IF p_done_id IS NOT NULL THEN
        -- Only the transition to success authorizes a new receive. The normal
        -- ack_once also returns true on retries and cannot signal this transition.
        UPDATE tammarpg.once_job AS j SET acked_at = clock_timestamp(), payload = NULL
        WHERE j.event_id = p_done_id AND j.lane_id = p_lane AND j.receipt = p_receipt
          AND j.acked_at IS NULL AND j.failed_at IS NULL;
        IF NOT FOUND THEN
            acknowledged := EXISTS (
                SELECT FROM tammarpg.once_job AS j
                WHERE j.event_id = p_done_id AND j.lane_id = p_lane
                  AND j.receipt = p_receipt AND j.acked_at IS NOT NULL
            );
            RETURN NEXT;
            RETURN;
        END IF;
        acknowledged := true;
    END IF;

    -- If this receive fails, the preceding ACK also rolls back. A committed
    -- but unseen receipt becomes a DLQ entry at its original deadline.
    SELECT c.event_id, c.receipt, c.payload, c.expires_at, c.ack_due_at
    INTO event_id, receipt, payload, expires_at, ack_due_at
    FROM tammarpg.consume_once(p_lane, p_timeout, 1) AS c;
    RETURN NEXT;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.ack_and_consume_once(bigint, uuid, uuid, interval) FROM PUBLIC;
