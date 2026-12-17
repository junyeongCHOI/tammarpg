-- Measure retries from failure or deadline, regardless of scheduler lag.
CREATE FUNCTION tammarpg._consumer_retry(p_delay interval,p_ceiling interval,p_attempt integer)
RETURNS interval LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT pg_catalog.make_interval(secs=>least(extract(epoch FROM p_ceiling)::float8,
        extract(epoch FROM p_delay)::float8*pg_catalog.power(2::float8,least(40,p_attempt-1))))
$$;

CREATE FUNCTION tammarpg.fail_events(p_lane bigint,p_name text,p_receipts uuid[],p_error text)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; n integer;
BEGIN
    IF p_error IS NULL OR octet_length(p_error) NOT BETWEEN 1 AND 2048 OR p_receipts IS NULL
        OR cardinality(p_receipts) NOT BETWEEN 1 AND 1000 OR array_ndims(p_receipts)<>1
        OR array_position(p_receipts,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'expected receipts and 1..2048 error bytes' USING ERRCODE='22023';
    END IF;
    SELECT * INTO STRICT g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    PERFORM tammarpg._expand_tickets(g.group_id,p_receipts);
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.ack_due_at,d.attempt,d.expires_at FROM tammarpg.consumer_delivery d
        WHERE d.group_id=g.group_id AND d.receipt=ANY(p_receipts) AND d.state='inflight'
        ORDER BY d.event_id FOR UPDATE
    ), checked AS MATERIALIZED (
        SELECT r.*,clock_timestamp() AS t FROM locked r
    ), decisions AS MATERIALIZED (
        SELECT c.*,c.t+tammarpg._consumer_retry(g.retry_delay,g.retry_max,c.attempt) AS due
        FROM checked c WHERE c.ack_due_at>c.t
    )
    UPDATE tammarpg.consumer_delivery d SET
        state=CASE WHEN r.attempt<=g.max_retries AND (r.expires_at IS NULL OR r.due<r.expires_at)
            THEN 'ready' ELSE 'dead' END,
        reason=p_error,failed_at=r.t,visible_at=r.due,ack_due_at=NULL,receipt=NULL
    FROM decisions r WHERE d.ctid=r.pos;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

CREATE FUNCTION tammarpg._consumer_timeouts(p_group bigint,p_limit integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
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
        visible_at=r.next_try,reason='ack_timeout',failed_at=r.ack_due_at,ack_due_at=NULL,receipt=NULL
    FROM decisions r WHERE d.ctid=r.pos;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

CREATE FUNCTION tammarpg.consumer_dead_letters_wire(p_lane bigint,p_name text,p_limit integer DEFAULT 100)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,attempt integer,reason text,
    failed_at timestamptz,worker text,scheduled_at timestamptz,expires_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
-- Prefer the grouped date-and-ID order over sorting rows from the global maintenance indexes.
SET enable_incremental_sort=off AS $$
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
            -- Each pack contributes at least one item. Include tied deadlines for UUID ordering.
            SELECT b.ack_due_at,b.worker,s.event_ids AS ids
            FROM tammarpg.consumer_pack b JOIN tammarpg.shared_pack s ON s.pack_id=b.pack_id
            WHERE b.group_id=g.group_id AND b.state='inflight' AND (b.group_id,b.ack_due_at)<=(g.group_id,t)
              AND (g.max_retries=0 OR b.expires_at<=greatest(t,b.ack_due_at+g.retry_delay))
            ORDER BY b.ack_due_at FETCH FIRST (p_limit) ROWS WITH TIES
        ) p CROSS JOIN LATERAL unnest(p.ids) x(id)
        UNION ALL
        SELECT x.id,0,'expired',p.expires_at,NULL
        FROM (
            SELECT b.expires_at,s.event_ids AS ids
            FROM tammarpg.consumer_pack b JOIN tammarpg.shared_pack s ON s.pack_id=b.pack_id
            WHERE g.required AND b.group_id=g.group_id AND b.state='ready' AND b.expires_at IS NOT NULL
              AND (b.group_id,b.expires_at)<=(g.group_id,t)
            ORDER BY b.expires_at FETCH FIRST (p_limit) ROWS WITH TIES
        ) p CROSS JOIN LATERAL unnest(p.ids) x(id)
    ), page AS MATERIALIZED (
        SELECT f.* FROM failed f ORDER BY f.failed_at,f.event_id LIMIT p_limit
    )
    SELECT f.event_id,e.event_type,e.payload,f.attempt,f.reason,f.failed_at,f.worker,
           e.scheduled_at,e.expires_at,
           CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index::integer,
           CASE WHEN e.frame_index IS NOT NULL AND
                row_number() OVER (PARTITION BY e.pack_id ORDER BY f.failed_at,f.event_id)=1
             THEN (SELECT z.data FROM tammarpg.shared_frame z WHERE z.frame_id=e.pack_id) END
    FROM page f JOIN tammarpg.shared_event e ON e.event_id=f.event_id
    ORDER BY f.failed_at,f.event_id;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.consumer_dead_letters_wire(bigint,text,integer) FROM PUBLIC;

CREATE FUNCTION tammarpg.consumer_dead_letters(p_lane bigint,p_name text,p_limit integer DEFAULT 100)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,attempt integer,reason text,
    failed_at timestamptz,worker text,scheduled_at timestamptz,expires_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT w.event_id,w.event_type,CASE WHEN w.frame_id IS NULL THEN w.payload ELSE tammarpg._wire_required() END,
           w.attempt,w.reason,w.failed_at,w.worker,w.scheduled_at,w.expires_at
    FROM tammarpg.consumer_dead_letters_wire(p_lane,p_name,p_limit) w
$$;

-- Redrive one subscription without extending the original TTL.
CREATE FUNCTION tammarpg._resolve_delivery(p_lane bigint,p_name text,p_ids uuid[],p_replay boolean)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; n integer; pack bigint;
BEGIN
    IF p_ids IS NULL OR cardinality(p_ids) NOT BETWEEN 1 AND 1000 OR array_ndims(p_ids)<>1
       OR array_position(p_ids,NULL) IS NOT NULL THEN RAISE invalid_parameter_value; END IF;
    SELECT * INTO STRICT g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    FOR pack IN SELECT b.pack_id FROM tammarpg.consumer_pack b WHERE b.group_id=g.group_id
        AND b.pack_id IN (SELECT e.pack_id FROM tammarpg.shared_event e WHERE e.event_id=ANY(p_ids))
        AND ((b.state='inflight' AND b.ack_due_at<=clock_timestamp()) OR
             (b.state='ready' AND b.expires_at<=clock_timestamp()))
        ORDER BY b.pack_id FOR UPDATE
    LOOP
        PERFORM tammarpg._expand_delivery(g.group_id,pack);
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
    RETURN n;
END
$$;
CREATE FUNCTION tammarpg.redrive_events(p_lane bigint,p_name text,p_ids uuid[])
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._resolve_delivery(p_lane,p_name,p_ids,true)
$$;
CREATE FUNCTION tammarpg.discard_events(p_lane bigint,p_name text,p_ids uuid[])
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._resolve_delivery(p_lane,p_name,p_ids,false)
$$;

REVOKE ALL ON FUNCTION tammarpg._consumer_retry(interval,interval,integer),tammarpg._consumer_timeouts(bigint,integer),
    tammarpg.fail_events(bigint,text,uuid[],text),tammarpg.consumer_dead_letters(bigint,text,integer),
    tammarpg._resolve_delivery(bigint,text,uuid[],boolean),tammarpg.redrive_events(bigint,text,uuid[]),
    tammarpg.discard_events(bigint,text,uuid[]) FROM PUBLIC;

-- Purge closed UUIDs independently of delivery cleanup.
CREATE FUNCTION tammarpg._purge_consumer_history(p_limit integer,p_hours integer)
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

-- Unresolved dead letters still pin the original.
CREATE FUNCTION tammarpg._maintain_consumer_events(p_limit integer,p_hours integer)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    t timestamptz:=clock_timestamp();
    frames bigint[]; ids uuid[]; packed_ids uuid[]; expired_ids uuid[]; packs bigint[]; b record; expanded integer:=0;
    whole_packs boolean;
    n integer:=0;
    m integer;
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
    -- On an all-pack slice, retired IDs below already passed the last
    -- subscriber check. Split deliveries still have to be checked by UUID.
    whole_packs:=ids IS NULL AND expired_ids IS NULL;
    IF packs IS NOT NULL THEN
        -- Recheck surviving packs in a new statement after DELETE.
        WITH retired AS (
            DELETE FROM tammarpg.shared_pack s WHERE s.pack_id=ANY(packs) AND NOT EXISTS
                (SELECT FROM tammarpg.consumer_pack c WHERE c.pack_id=s.pack_id)
            RETURNING s.pack_id,s.event_ids,s.frame_type
        ), intact AS (
            -- A split subscriber can still hold any member. Check it in the same snapshot.
            INSERT INTO tammarpg.closed_frame(frame_id,closed_at,event_ids)
            SELECT r.pack_id,t,r.event_ids FROM retired r
            WHERE whole_packs AND r.frame_type IS NOT NULL AND NOT EXISTS
                (SELECT FROM tammarpg.consumer_delivery d WHERE d.event_id=ANY(r.event_ids))
            RETURNING frame_id
        ), released AS (
            DELETE FROM tammarpg.shared_frame f USING intact i WHERE f.frame_id=i.frame_id
        )
        SELECT array_agg(x.id) INTO packed_ids
        FROM retired r CROSS JOIN LATERAL unnest(r.event_ids) x(id)
        WHERE NOT EXISTS(SELECT FROM intact i WHERE i.frame_id=r.pack_id);
    END IF;
    n:=n+m+coalesce(cardinality(ids),0);
    ids:=ids||packed_ids||expired_ids;
    IF ids IS NOT NULL THEN
        -- Concurrent splits may leave shared IDs until the final event closes.
        WITH closed AS (
            UPDATE tammarpg.shared_event e SET payload=NULL,closed_at=t
            WHERE e.event_id=ANY(ids) AND e.closed_at IS NULL AND NOT EXISTS
              (SELECT FROM tammarpg.consumer_delivery d WHERE d.event_id=e.event_id)
              AND (whole_packs OR e.pack_id IS NULL OR NOT EXISTS(SELECT FROM tammarpg.consumer_pack c WHERE c.pack_id=e.pack_id))
            RETURNING e.pack_id,e.frame_index
        ), released AS (
            DELETE FROM tammarpg.shared_pack s
            WHERE NOT whole_packs AND s.pack_id IN (SELECT pack_id FROM closed WHERE pack_id IS NOT NULL)
        )
        SELECT array_agg(pack_id) FILTER (WHERE frame_index IS NOT NULL) INTO frames FROM closed;
        IF frames IS NOT NULL THEN
            -- Update each frame once per cleanup slice.
            WITH delta AS MATERIALIZED (
                SELECT id,count(*)::integer AS n FROM unnest(frames) id GROUP BY id
            ), partial AS (
                UPDATE tammarpg.shared_frame f SET remaining=f.remaining-d.n
                FROM delta d WHERE f.frame_id=d.id AND f.remaining>d.n
            )
            DELETE FROM tammarpg.shared_frame f USING delta d WHERE f.frame_id=d.id AND f.remaining=d.n;
        END IF;
    END IF;
    IF p_hours>0 THEN
        m:=tammarpg._purge_consumer_history(p_limit,p_hours);
        n:=n+m;
    END IF;
    RETURN n;
END
$$;
-- On-demand cleanup preserves the configured deduplication window.
CREATE FUNCTION tammarpg.maintain_consumer_events(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._maintain_consumer_events(p_limit,0)
$$;
CREATE PROCEDURE tammarpg.run_consumer_maintenance(p_history_hours integer DEFAULT 24)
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
