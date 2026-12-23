-- Measure retries from failure or deadline, regardless of scheduler lag.
CREATE OR REPLACE FUNCTION tammarpg._consumer_retry(p_delay interval,p_ceiling interval,p_attempt integer)
RETURNS interval LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT pg_catalog.make_interval(secs=>least(extract(epoch FROM p_ceiling)::float8,
        extract(epoch FROM p_delay)::float8*pg_catalog.power(2::float8,least(40,p_attempt-1))))
$$;

CREATE OR REPLACE FUNCTION tammarpg.fail_events(p_lane bigint,p_name text,p_receipts uuid[],p_error text)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; n integer;
BEGIN
    IF p_error IS NULL OR octet_length(p_error) NOT BETWEEN 1 AND 2048 OR p_receipts IS NULL
        OR cardinality(p_receipts) NOT BETWEEN 1 AND 1000 OR array_ndims(p_receipts)<>1
        OR array_position(p_receipts,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'expected receipts and 1..2048 error bytes' USING ERRCODE='22023';
    END IF;
    SELECT * INTO STRICT g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    IF EXISTS (SELECT FROM unnest(p_receipts) r WHERE get_byte(uuid_send(r),6)>>4=8) THEN
        PERFORM tammarpg._expand_tickets(g.group_id,p_receipts);
    END IF;
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.ack_due_at,d.attempt,d.expires_at FROM tammarpg.consumer_delivery d
        WHERE d.receipt=ANY(p_receipts) AND d.group_id+0=g.group_id AND d.state||''='inflight'
        ORDER BY uuid_send(d.event_id) FOR UPDATE
    ), checked AS MATERIALIZED (
        SELECT r.*,clock_timestamp() AS t FROM locked r
    ), decisions AS MATERIALIZED (
        SELECT c.*,c.t+tammarpg._consumer_retry(g.retry_delay,g.retry_max,c.attempt) AS due
        FROM checked c WHERE c.ack_due_at>c.t
    )
    UPDATE tammarpg.consumer_delivery d SET
        state=CASE WHEN r.attempt<=g.max_retries AND (r.expires_at IS NULL OR r.due<r.expires_at)
            THEN 'ready' ELSE 'dead' END,
        attempt=least(r.attempt,2147483646),reason=p_error,failed_at=r.t,visible_at=r.due,ack_due_at=NULL,receipt=NULL
    FROM decisions r WHERE d.ctid=r.pos;
    GET DIAGNOSTICS n=ROW_COUNT;
    -- A retry can come before the lease deadline that a sleeper waits for.
    IF tammarpg._asleep(g.group_id,false) THEN PERFORM tammarpg._wake_event(p_name,false,clock_timestamp()+g.retry_delay); END IF;
    IF tammarpg._asleep(g.group_id,true) THEN PERFORM tammarpg._wake_event(p_name,true,clock_timestamp()+g.retry_delay); END IF;
    RETURN n;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg._consumer_timeouts(p_group bigint,p_limit integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET enable_seqscan=off AS $$
DECLARE t timestamptz:=clock_timestamp(); n integer;
BEGIN
    PERFORM tammarpg._expand_overdue(p_group,p_limit);
    WITH global_due AS (
        SELECT d.ctid AS pos,d.group_id,d.attempt,d.ack_due_at,d.expires_at FROM tammarpg.consumer_delivery d
        WHERE p_group IS NULL AND d.state='inflight' AND d.ack_due_at<=t
        ORDER BY d.ack_due_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), group_due AS (
        SELECT d.ctid AS pos,d.group_id,d.attempt,d.ack_due_at,d.expires_at FROM tammarpg.consumer_delivery d
        WHERE p_group IS NOT NULL AND d.group_id=p_group AND d.state='inflight'
          AND (d.group_id,d.ack_due_at)<=(p_group,t)
        ORDER BY d.ack_due_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), due AS (
        SELECT * FROM global_due UNION ALL SELECT * FROM group_due
    ), decisions AS MATERIALIZED (
        SELECT r.*,g.max_retries,r.ack_due_at+tammarpg._consumer_retry(g.retry_delay,g.retry_max,r.attempt) AS next_try
        FROM due r JOIN tammarpg.consumer_group g ON g.group_id=r.group_id
    )
    UPDATE tammarpg.consumer_delivery d SET
        state=CASE WHEN r.attempt<=r.max_retries AND (r.expires_at IS NULL OR
             greatest(t,r.next_try)<r.expires_at) THEN 'ready' ELSE 'dead' END,
        attempt=least(r.attempt,2147483646),visible_at=r.next_try,reason='ack_timeout',failed_at=r.ack_due_at,ack_due_at=NULL,receipt=NULL
    FROM decisions r WHERE d.ctid=r.pos;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.consumer_dead_letters_wire(p_lane bigint,p_name text,p_limit integer DEFAULT 100)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,attempt integer,reason text,
    failed_at timestamptz,worker text,scheduled_at timestamptz,expires_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
-- Prefer the grouped date-and-ID order over sorting rows from the global maintenance indexes.
SET enable_incremental_sort=off SET enable_seqscan=off AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; t timestamptz:=clock_timestamp();
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN RAISE invalid_parameter_value; END IF;
    SELECT * INTO STRICT g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    -- Read-only including terminal timeouts even before the next scheduler tick.
    -- An item beyond its source's page cannot enter the merged page.
    RETURN QUERY WITH failed(event_id,attempt,reason,failed_at,worker) AS (
        (SELECT d.event_id,d.attempt,d.reason,d.failed_at,d.worker FROM tammarpg.consumer_delivery d
         WHERE d.group_id=g.group_id AND d.state='dead'
         ORDER BY d.failed_at,d.event_id LIMIT p_limit)
        UNION ALL
        (SELECT d.event_id,d.attempt,'ack_timeout',d.ack_due_at,d.worker FROM tammarpg.consumer_delivery d
         WHERE d.group_id=g.group_id AND d.state='inflight' AND (d.group_id,d.ack_due_at)<=(g.group_id,t)
           AND (d.attempt>g.max_retries OR d.expires_at<=greatest(t,d.ack_due_at+
               tammarpg._consumer_retry(g.retry_delay,g.retry_max,d.attempt)))
         ORDER BY d.ack_due_at,d.event_id LIMIT p_limit)
        UNION ALL
        (SELECT d.event_id,d.attempt,'expired',d.expires_at,d.worker FROM tammarpg.consumer_delivery d
         WHERE d.group_id=g.group_id AND d.state='ready' AND d.expires_at IS NOT NULL
           AND (d.group_id,d.expires_at)<=(g.group_id,t) AND (g.required OR d.attempt>0)
         ORDER BY d.expires_at,d.event_id LIMIT p_limit)
        UNION ALL
        SELECT x.id,1,'ack_timeout',p.ack_due_at,p.worker
        FROM (
            -- Every skipped pack comes after at least p_limit member UUIDs.
            SELECT b.pack_id,b.ack_due_at,b.worker
            FROM tammarpg.consumer_pack b
            WHERE b.group_id=g.group_id AND b.state='inflight' AND (b.group_id,b.ack_due_at)<=(g.group_id,t)
              AND (g.max_retries=0 OR b.expires_at<=greatest(t,b.ack_due_at+g.retry_delay))
            ORDER BY b.ack_due_at,b.min_event_id LIMIT p_limit
        ) p CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_pack q WHERE q.pack_id=p.pack_id OFFSET 0) s
        CROSS JOIN LATERAL unnest(s.event_ids) x(id)
        UNION ALL
        SELECT x.id,0,'expired',p.expires_at,NULL
        FROM (
            SELECT b.pack_id,b.expires_at
            FROM tammarpg.consumer_pack b
            WHERE g.required AND b.group_id=g.group_id AND b.state='ready' AND b.expires_at IS NOT NULL
              AND (b.group_id,b.expires_at)<=(g.group_id,t)
            ORDER BY b.expires_at,b.min_event_id LIMIT p_limit
        ) p CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_pack q WHERE q.pack_id=p.pack_id OFFSET 0) s
        CROSS JOIN LATERAL unnest(s.event_ids) x(id)
    ), page AS MATERIALIZED (
        SELECT f.* FROM failed f ORDER BY f.failed_at,f.event_id LIMIT p_limit
    )
    SELECT f.event_id,e.event_type,e.payload,f.attempt,f.reason,f.failed_at,f.worker,
           e.scheduled_at,e.expires_at,
           CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index::integer,
           CASE WHEN e.frame_index IS NOT NULL AND
                row_number() OVER (PARTITION BY e.pack_id ORDER BY f.failed_at,f.event_id)=1
             THEN (SELECT z.data FROM tammarpg.shared_frame z WHERE z.frame_id=e.pack_id) END
    FROM page f CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=f.event_id OFFSET 0) e
    ORDER BY f.failed_at,f.event_id;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.consumer_dead_letters_wire(bigint,text,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION tammarpg.consumer_dead_letters(p_lane bigint,p_name text,p_limit integer DEFAULT 100)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,attempt integer,reason text,
    failed_at timestamptz,worker text,scheduled_at timestamptz,expires_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT w.event_id,w.event_type,CASE WHEN w.frame_id IS NULL THEN w.payload ELSE tammarpg._wire_required() END,
           w.attempt,w.reason,w.failed_at,w.worker,w.scheduled_at,w.expires_at
    FROM tammarpg.consumer_dead_letters_wire(p_lane,p_name,p_limit) w
$$;

-- Redrive one subscription without extending the original TTL.
CREATE OR REPLACE FUNCTION tammarpg._resolve_delivery(p_lane bigint,p_name text,p_ids uuid[],p_replay boolean)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET enable_seqscan=off AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; n integer; b record; cutoff timestamptz;
BEGIN
    IF p_ids IS NULL OR cardinality(p_ids) NOT BETWEEN 1 AND 1000 OR array_ndims(p_ids)<>1
       OR array_position(p_ids,NULL) IS NOT NULL THEN RAISE invalid_parameter_value; END IF;
    SELECT * INTO STRICT g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    cutoff:=clock_timestamp();
    FOR b IN SELECT c.pack_id,c.expires_at FROM tammarpg.consumer_pack c WHERE c.group_id=g.group_id
        AND c.pack_id IN (SELECT e.pack_id FROM tammarpg.shared_event e WHERE e.event_id=ANY(p_ids))
        AND (NOT p_replay OR c.expires_at IS NULL OR c.expires_at>cutoff)
        AND ((c.state='inflight' AND c.ack_due_at<=cutoff AND
                (g.max_retries=0 OR c.expires_at<=greatest(cutoff,c.ack_due_at+g.retry_delay)))
             OR (c.state='ready' AND g.required AND c.expires_at<=cutoff))
        ORDER BY c.pack_id FOR UPDATE
    LOOP
        IF NOT p_replay OR b.expires_at IS NULL OR b.expires_at>clock_timestamp() THEN
            PERFORM tammarpg._expand_delivery(g.group_id,b.pack_id);
        END IF;
    END LOOP;
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.state,d.ack_due_at,d.attempt,d.expires_at
        FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.event_id=ANY(p_ids)
        ORDER BY d.event_id FOR UPDATE
    ), checked AS MATERIALIZED (SELECT r.*,clock_timestamp() AS t FROM locked r)
    UPDATE tammarpg.consumer_delivery d SET
        state=CASE WHEN p_replay THEN 'ready' ELSE 'discarded' END,
        attempt=CASE WHEN p_replay THEN 0 ELSE d.attempt END,
        receipt=NULL,ack_due_at=NULL,visible_at=r.t,reason=NULL,worker=NULL,failed_at=NULL
    FROM checked r WHERE d.ctid=r.pos AND (NOT p_replay OR r.expires_at IS NULL OR r.expires_at>r.t)
      AND (r.state='dead' OR (r.state='ready' AND r.expires_at<=r.t AND (g.required OR r.attempt>0))
        OR (r.state='inflight' AND r.ack_due_at<=r.t AND (r.attempt>g.max_retries OR
          r.expires_at<=greatest(r.t,r.ack_due_at+tammarpg._consumer_retry(g.retry_delay,g.retry_max,r.attempt)))));
    GET DIAGNOSTICS n=ROW_COUNT;
    IF p_replay THEN
        PERFORM tammarpg._wake_event(p_name,m.late,clock_timestamp()) FROM (VALUES (false),(true)) m(late);
    END IF;
    RETURN n;
END
$$;
CREATE OR REPLACE FUNCTION tammarpg.redrive_events(p_lane bigint,p_name text,p_ids uuid[])
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._resolve_delivery(p_lane,p_name,p_ids,true)
$$;
CREATE OR REPLACE FUNCTION tammarpg.discard_events(p_lane bigint,p_name text,p_ids uuid[])
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._resolve_delivery(p_lane,p_name,p_ids,false)
$$;

-- Cancels one event that waits for an attempt, in one group or, with p_name NULL, in every group that still
-- waits for it. 'processing' (a worker holds it) and 'not_waiting' change nothing. The ID stays a duplicate.
CREATE OR REPLACE FUNCTION tammarpg.cancel_event(p_lane bigint,p_id uuid,p_name text DEFAULT NULL) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE t timestamptz; pack bigint; busy boolean; singles bigint[]; packed bigint[];
BEGIN
    IF p_lane IS NULL OR p_id IS NULL THEN RAISE invalid_parameter_value; END IF;
    IF p_name IS NOT NULL AND NOT EXISTS(SELECT FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=p_name) THEN
        RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023';
    END IF;
    FOR i IN 1..20 LOOP
        SELECT e.pack_id INTO pack FROM tammarpg.shared_event e
        WHERE e.event_id=p_id AND e.lane_id=p_lane AND e.closed_at IS NULL;
        IF NOT FOUND THEN RETURN 'not_waiting'; END IF;
        t:=clock_timestamp();
        SELECT bool_or(d.ack_due_at>t),array_agg(d.group_id) FILTER (WHERE d.waits AND NOT d.packed),
               array_agg(d.group_id) FILTER (WHERE d.waits AND d.packed) INTO busy,singles,packed
        FROM (
            SELECT r.*,(r.expires_at IS NULL OR r.expires_at>greatest(t,r.ack_due_at+
                       tammarpg._consumer_retry(g.retry_delay,g.retry_max,r.attempt)))
                   AND (r.state='ready' OR (r.ack_due_at<=t AND r.attempt<=g.max_retries)) AS waits
            FROM (
                SELECT q.group_id,q.state,q.ack_due_at,q.expires_at,q.attempt,false AS packed
                FROM tammarpg.consumer_delivery q WHERE q.event_id=p_id AND q.state IN ('ready','inflight')
                UNION ALL SELECT q.group_id,q.state,q.ack_due_at,q.expires_at,1,true
                FROM tammarpg.consumer_pack q WHERE q.pack_id=pack AND q.state IN ('ready','inflight')
            ) r JOIN tammarpg.consumer_group g ON g.group_id=r.group_id WHERE p_name IS NULL OR g.group_name=p_name
        ) d;
        IF busy THEN RETURN 'processing'; END IF;
        IF singles IS NULL AND packed IS NULL THEN RETURN 'not_waiting'; END IF;
        BEGIN
            -- A row that is locked or gone is being claimed right now. Undo the other locks and look again.
            IF (SELECT count(*) FROM (SELECT FROM tammarpg.consumer_delivery d WHERE d.event_id=p_id AND d.group_id=ANY(singles)
                    AND (d.state='ready' OR d.ack_due_at<=t) FOR UPDATE SKIP LOCKED) s)<>coalesce(cardinality(singles),0)
               OR (SELECT count(*) FROM (SELECT FROM tammarpg.consumer_pack c WHERE c.pack_id=pack AND c.group_id=ANY(packed)
                    AND (c.state='ready' OR c.ack_due_at<=t) FOR UPDATE SKIP LOCKED) s)<>coalesce(cardinality(packed),0) THEN
                RAISE lock_not_available;
            END IF;
            PERFORM tammarpg._expand_delivery(g,pack) FROM unnest(packed) g;
            UPDATE tammarpg.consumer_delivery d SET state='discarded',receipt=NULL,ack_due_at=NULL
            WHERE d.event_id=p_id AND d.group_id=ANY(singles||packed);
            RETURN 'cancelled';
        EXCEPTION WHEN lock_not_available THEN PERFORM pg_sleep(0.005);
        END;
    END LOOP;
    RETURN 'processing';
END
$$;

REVOKE ALL ON FUNCTION tammarpg.cancel_event(bigint,uuid,text),tammarpg._consumer_retry(interval,interval,integer),tammarpg._consumer_timeouts(bigint,integer),
    tammarpg.fail_events(bigint,text,uuid[],text),tammarpg.consumer_dead_letters(bigint,text,integer),
    tammarpg._resolve_delivery(bigint,text,uuid[],boolean),tammarpg.redrive_events(bigint,text,uuid[]),
    tammarpg.discard_events(bigint,text,uuid[]) FROM PUBLIC;

-- Purge closed UUIDs independently of delivery cleanup.
CREATE OR REPLACE FUNCTION tammarpg._purge_consumer_history(p_limit integer,p_hours integer)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE t timestamptz:=clock_timestamp(); n integer; packed uuid[]; m integer;
BEGIN
    IF p_hours IS NULL OR p_hours NOT BETWEEN 24 AND 876000
        OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN RAISE invalid_parameter_value; END IF;
    WITH old AS MATERIALIZED (
        SELECT e.ctid AS pos FROM tammarpg.shared_event e
        WHERE e.closed_at<=t-make_interval(hours=>p_hours) ORDER BY e.closed_at
        LIMIT greatest(1,p_limit/2) FOR UPDATE SKIP LOCKED
    )
    DELETE FROM tammarpg.shared_event e USING old WHERE e.ctid=old.pos;
    GET DIAGNOSTICS n=ROW_COUNT;

    -- Each slice reserves up to half its budget for single events.
    -- The last frame can exceed the remaining budget by at most 63 IDs.
    WITH candidates AS MATERIALIZED (
        SELECT frame_id,closed_at,cardinality(event_ids) AS size FROM tammarpg.closed_frame
        WHERE closed_at<=t-make_interval(hours=>p_hours) ORDER BY closed_at
        LIMIT least(1000,p_limit) FOR UPDATE SKIP LOCKED
    ), measured AS (
        SELECT frame_id,sum(size) OVER (ORDER BY closed_at,frame_id)-size AS prior FROM candidates
    ), old AS (
        DELETE FROM tammarpg.closed_frame f USING measured c
        WHERE f.frame_id=c.frame_id AND c.prior<p_limit-n RETURNING f.event_ids
    )
    SELECT array_agg(id) INTO packed FROM old CROSS JOIN LATERAL unnest(event_ids) AS item(id);
    IF packed IS NOT NULL THEN
        DELETE FROM tammarpg.shared_event WHERE event_id=ANY(packed);
        GET DIAGNOSTICS m=ROW_COUNT;
        IF m<>cardinality(packed) THEN RAISE EXCEPTION 'incomplete frame history'; END IF;
        n:=n+m;
    END IF;
    RETURN n;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._purge_consumer_history(integer,integer) FROM PUBLIC;

-- Concurrent subscription splits can both observe the other subscription.
-- Scan a bounded number of lists per slice and resume after the last one.
CREATE OR REPLACE FUNCTION tammarpg._sweep_orphan_consumer_packs(p_limit integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET enable_seqscan=off AS $$
DECLARE last_pack bigint; next_pack bigint; scanned integer; batch_size integer:=least(p_limit,1000);
BEGIN
    IF NOT pg_try_advisory_xact_lock(170525,111) THEN RETURN 0; END IF;
    SELECT after_pack INTO last_pack FROM tammarpg.shared_pack_sweep WHERE singleton;
    WITH candidates AS MATERIALIZED (
        SELECT s.pack_id FROM tammarpg.shared_pack s
        WHERE s.pack_id>coalesce(last_pack,0) ORDER BY s.pack_id LIMIT batch_size
    ), orphaned AS MATERIALIZED (
        SELECT s.ctid AS pos FROM tammarpg.shared_pack s WHERE s.pack_id=ANY(ARRAY(SELECT pack_id FROM candidates))
          AND NOT EXISTS (SELECT FROM tammarpg.consumer_pack c WHERE c.pack_id=s.pack_id OFFSET 0)
        FOR UPDATE OF s SKIP LOCKED
    ), removed AS (
        DELETE FROM tammarpg.shared_pack s USING orphaned o WHERE s.ctid=o.pos
    )
    SELECT max(pack_id),count(*) INTO next_pack,scanned FROM candidates;
    IF scanned=batch_size THEN
        INSERT INTO tammarpg.shared_pack_sweep(after_pack) VALUES(next_pack)
        ON CONFLICT (singleton) DO UPDATE SET after_pack=EXCLUDED.after_pack;
    ELSIF last_pack IS NOT NULL THEN
        DELETE FROM tammarpg.shared_pack_sweep WHERE singleton;
    END IF;
    RETURN scanned;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._sweep_orphan_consumer_packs(integer) FROM PUBLIC;

-- Run as the owner. Bodies up to p_bytes stay until their IDs are purged, which closes 2..64 events with
-- one row instead of rewriting each. 0, the default, clears every body as its event closes.
CREATE OR REPLACE FUNCTION tammarpg.keep_event_bodies(p_bytes integer) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_bytes IS NULL OR p_bytes<0 THEN RAISE invalid_parameter_value; END IF;
    LOCK TABLE tammarpg.kept_body IN SHARE ROW EXCLUSIVE MODE;
    DELETE FROM tammarpg.kept_body;
    INSERT INTO tammarpg.kept_body SELECT p_bytes WHERE p_bytes>0;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.keep_event_bodies(integer) FROM PUBLIC;

-- Unresolved dead letters still pin the original.
CREATE OR REPLACE FUNCTION tammarpg._maintain_consumer_events(p_limit integer,p_hours integer)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET enable_seqscan=off AS $$
DECLARE
    t timestamptz:=clock_timestamp();
    ids uuid[]; packed_ids uuid[]; expired_ids uuid[]; packs bigint[]; intact_packs bigint[]; b record; expanded integer:=0;
    whole_packs boolean;
    n integer:=0;
    m integer;
    keep integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 OR p_hours IS NULL OR
       (p_hours<>0 AND p_hours NOT BETWEEN 24 AND 876000) OR
       current_setting('transaction_isolation')<>'read committed' THEN RAISE invalid_parameter_value; END IF;
    IF NOT pg_try_advisory_xact_lock(170525,111) THEN RETURN 0; END IF;
    n:=tammarpg._consumer_timeouts(NULL,p_limit);
    FOR b IN SELECT c.ctid AS pos,c.pack_id,c.group_id,c.item_count AS items,g.required
        FROM tammarpg.consumer_pack c JOIN tammarpg.consumer_group g ON c.group_id=g.group_id
        WHERE c.state='ready' AND c.expires_at<=t ORDER BY c.expires_at
        LIMIT p_limit FOR UPDATE OF c SKIP LOCKED
    LOOP
        IF b.required THEN
            PERFORM tammarpg._expand_delivery(b.group_id,b.pack_id);
        ELSE
            UPDATE tammarpg.consumer_pack SET state='discarded' WHERE ctid=b.pos;
        END IF;
        expanded:=expanded+b.items;
        EXIT WHEN expanded>=p_limit;
    END LOOP;
    WITH expired AS MATERIALIZED (
        SELECT d.ctid AS pos,(d.attempt>0 OR g.required) AS keep
        FROM tammarpg.consumer_delivery d JOIN tammarpg.consumer_group g ON g.group_id=d.group_id
        WHERE d.state='ready' AND d.expires_at<=t ORDER BY d.expires_at
        LIMIT p_limit FOR UPDATE OF d SKIP LOCKED
    ), retained AS (
        UPDATE tammarpg.consumer_delivery d SET state='dead',reason='expired',failed_at=d.expires_at
        FROM expired r WHERE r.keep AND d.ctid=r.pos
    ), dropped AS (
        -- Optional unissued expirations need no intermediate discarded tuple.
        DELETE FROM tammarpg.consumer_delivery d USING expired r WHERE NOT r.keep AND d.ctid=r.pos
        RETURNING d.event_id
    ) SELECT (SELECT count(*) FROM expired),array_agg(event_id) INTO m,expired_ids FROM dropped;
    n:=n+m;
    WITH settled AS MATERIALIZED (
        SELECT d.ctid AS pos FROM tammarpg.consumer_delivery d WHERE d.state IN ('acked','discarded')
        LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), removed AS (
        DELETE FROM tammarpg.consumer_delivery d USING settled s WHERE d.ctid=s.pos RETURNING d.event_id
    ) SELECT array_agg(event_id) INTO ids FROM removed;
    -- Bound the number of referenced originals, not just the number of packs.
    WITH candidates AS MATERIALIZED (
        SELECT c.ctid AS pos,c.item_count AS items,c.pack_id,c.group_id
        FROM tammarpg.consumer_pack c WHERE c.state IN ('acked','discarded')
        ORDER BY c.pack_id LIMIT least(p_limit,1000) FOR UPDATE SKIP LOCKED
    ), measured AS (
        SELECT pos,sum(items) OVER (ORDER BY pack_id,group_id ROWS UNBOUNDED PRECEDING)-items AS prior
        FROM candidates
    ), removed AS (
        DELETE FROM tammarpg.consumer_pack c USING measured m WHERE c.ctid=m.pos AND m.prior<p_limit
        RETURNING c.pack_id,c.item_count
    ) SELECT coalesce(sum(item_count),0),array_agg(DISTINCT pack_id)
      INTO m,packs FROM removed;
    -- Retired packs already passed the last packed-subscriber check. Split
    -- deliveries still have to be checked by UUID.
    whole_packs:=ids IS NULL AND expired_ids IS NULL;
    IF packs IS NOT NULL THEN
        -- Recheck surviving packs in a new statement after DELETE.
        WITH retired AS (
            DELETE FROM tammarpg.shared_pack s WHERE s.pack_id=ANY(packs) AND NOT EXISTS
                (SELECT FROM tammarpg.consumer_pack c WHERE c.pack_id=s.pack_id OFFSET 0)
            RETURNING s.pack_id,s.event_ids,s.frame_type
        ), intact AS (
            -- A split subscriber can still hold any member. Check it in the same snapshot.
            INSERT INTO tammarpg.closed_frame(frame_id,closed_at,event_ids)
            SELECT r.pack_id,t,r.event_ids FROM retired r
            CROSS JOIN LATERAL (SELECT FROM tammarpg.shared_frame q WHERE q.frame_id=r.pack_id
                AND q.remaining=cardinality(r.event_ids) OFFSET 0) f
            WHERE r.frame_type IS NOT NULL AND NOT EXISTS
                (SELECT FROM tammarpg.consumer_delivery d WHERE d.event_id=ANY(r.event_ids) OFFSET 0)
            RETURNING frame_id
        ), released AS (
            DELETE FROM tammarpg.shared_frame f USING intact i WHERE f.frame_id=i.frame_id
        )
        SELECT array_agg(x.id),(SELECT array_agg(frame_id) FROM intact) INTO packed_ids,intact_packs
        FROM retired r CROSS JOIN LATERAL unnest(r.event_ids) x(id)
        WHERE NOT EXISTS(SELECT FROM intact i WHERE i.frame_id=r.pack_id);
    END IF;
    n:=n+m+coalesce(cardinality(ids),0);
    ids:=ids||packed_ids||expired_ids;
    IF cardinality(ids)>1 THEN SELECT k.max_bytes INTO keep FROM tammarpg.kept_body k; END IF;
    IF keep IS NOT NULL THEN
        -- Larger, framed and lone events go on to the statement below.
        WITH closed AS MATERIALIZED (
            SELECT r.event_id,CASE WHEN r.small AND (r.i<r.n OR r.n%64<>1) THEN (r.i-1)/64 END AS part
            FROM (
                SELECT s.event_id,s.small,row_number() OVER w AS i,count(*) OVER w AS n FROM (
                    SELECT e.event_id,e.frame_index IS NULL AND octet_length(e.payload)<=keep AS small
                    FROM tammarpg.shared_event e WHERE e.event_id=ANY(ids) AND e.closed_at IS NULL AND NOT EXISTS
                      (SELECT FROM tammarpg.consumer_delivery d WHERE d.event_id=e.event_id OFFSET 0)
                      AND (intact_packs IS NULL OR e.pack_id IS NULL OR e.pack_id<>ALL(intact_packs))
                      AND (whole_packs OR e.pack_id IS NULL OR NOT EXISTS(SELECT FROM tammarpg.consumer_pack c
                          WHERE c.pack_id=e.pack_id OFFSET 0))
                ) s WINDOW w AS (PARTITION BY s.small)
            ) r
        ), kept AS (
            INSERT INTO tammarpg.closed_frame(frame_id,closed_at,event_ids)
            SELECT nextval('tammarpg.consumer_pack_id'),t,array_agg(event_id) FROM closed
            WHERE part IS NOT NULL GROUP BY part
        )
        SELECT array_agg(event_id) FILTER (WHERE part IS NULL) INTO ids FROM closed;
    END IF;
    IF ids IS NOT NULL THEN
        -- Concurrent splits may leave shared IDs until the final event closes.
        WITH closed AS (
            UPDATE tammarpg.shared_event e SET payload=NULL,closed_at=t
            WHERE e.event_id=ANY(ids) AND e.closed_at IS NULL AND NOT EXISTS
              (SELECT FROM tammarpg.consumer_delivery d WHERE d.event_id=e.event_id OFFSET 0)
              AND (intact_packs IS NULL OR e.pack_id IS NULL OR e.pack_id<>ALL(intact_packs))
              AND (whole_packs OR e.pack_id IS NULL OR NOT EXISTS(SELECT FROM tammarpg.consumer_pack c
                  WHERE c.pack_id=e.pack_id OFFSET 0))
            RETURNING e.pack_id,e.frame_index
        ), delta AS MATERIALIZED (
            SELECT pack_id,count(*)::integer AS n,bit_or(1::bigint << frame_index::integer) AS mask
            FROM closed WHERE frame_index IS NOT NULL GROUP BY pack_id
        ), partial AS (
            UPDATE tammarpg.shared_frame f SET remaining=f.remaining-d.n,
                removed=f.removed|d.mask,pending=true
            FROM delta d WHERE f.frame_id=d.pack_id AND f.remaining>d.n
        )
        DELETE FROM tammarpg.shared_frame f USING delta d WHERE f.frame_id=d.pack_id AND f.remaining=d.n;
    END IF;
    IF p_hours>0 THEN
        m:=tammarpg._purge_consumer_history(p_limit,p_hours);
        n:=n+m;
    END IF;
    -- Leftovers are rare and the check reads up to 1000 packs, so it waits for an idle slice.
    IF n=0 THEN PERFORM tammarpg._sweep_orphan_consumer_packs(p_limit); END IF;
    RETURN n;
END
$$;
-- Never purges history, so the deduplication window stays intact.
CREATE OR REPLACE FUNCTION tammarpg.maintain_consumer_events(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._maintain_consumer_events(p_limit,0)
$$;
CREATE OR REPLACE PROCEDURE tammarpg.run_consumer_maintenance(p_history_hours integer DEFAULT 24)
LANGUAGE plpgsql AS $$
DECLARE stop_at timestamptz:=clock_timestamp()+interval '8 seconds'; n integer;
BEGIN
    LOOP
        n:=tammarpg._maintain_consumer_events(5000,p_history_hours);
        COMMIT;
        EXIT WHEN n=0 OR clock_timestamp()>=stop_at;
        PERFORM pg_sleep(0.002);
    END LOOP;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._maintain_consumer_events(integer,integer),tammarpg.maintain_consumer_events(integer) FROM PUBLIC;
REVOKE ALL ON PROCEDURE tammarpg.run_consumer_maintenance(integer) FROM PUBLIC;
