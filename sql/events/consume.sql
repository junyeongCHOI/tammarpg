-- Claims and quota reservations roll back together.
CREATE FUNCTION tammarpg.consume_event_frames(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea,member_ids uuid[])
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
-- Avoid caching a sequential scan while the UUID ledger is empty.
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    g record;
    budget tammarpg.consumer_budget%ROWTYPE;
    starts timestamptz;
    spent bigint;
    t timestamptz;
    due timestamptz;
    expiry timestamptz;
    id uuid;
    pos tid;
    positions tid[];
    wanted integer;
    n integer;
    checked boolean:=false;
    b record;
    pack_ids uuid[];
    prefix text;
    frame_kind text;
    packed boolean;
    packed_count integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 OR p_scheduled IS NULL
        OR octet_length(p_worker) NOT BETWEEN 1 AND 128
        OR p_worker COLLATE "C" ~ '^[[:space:]]|[[:space:]]$|[[:cntrl:]]' THEN
        RAISE EXCEPTION 'invalid consumer limit, mode or worker' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'consumption requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    SELECT l.quota_keys,c.group_id,c.paused,c.ack_timeout,c.capacity,c.window_seconds INTO STRICT g
    FROM tammarpg.lane l JOIN tammarpg.consumer_group c ON c.lane_id=l.lane_id
    WHERE l.lane_id=p_lane AND c.group_name=p_name FOR KEY SHARE OF l FOR SHARE OF c;
    IF g.paused THEN RETURN; END IF;
    LOOP
        t:=clock_timestamp();
        IF p_limit=1 THEN
            -- When no pack is ready, claim a split item without a separate delivery probe.
            SELECT d.ctid,d.visible_at,d.expires_at INTO pos,due,expiry
            FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
              AND d.scheduled=p_scheduled AND d.visible_at<=t AND (d.expires_at IS NULL OR d.expires_at>t)
              AND NOT EXISTS (
                SELECT FROM tammarpg.consumer_pack c
                WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled
                  AND c.visible_at<=t AND (c.expires_at IS NULL OR c.expires_at>t)
              )
            ORDER BY d.visible_at LIMIT 1 FOR UPDATE SKIP LOCKED;
            IF FOUND THEN
                packed:=false;
                wanted:=1;
                EXIT;
            END IF;
        END IF;
        -- Read the split cutoff once and keep it even when no pack is available.
        SELECT p.*,oldest.visible_at IS NOT NULL AS has_split INTO b
        FROM (
            SELECT (
                SELECT d.visible_at FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id
                  AND d.scheduled=p_scheduled AND d.state='ready' AND d.visible_at<=t
                  AND (d.expires_at IS NULL OR d.expires_at>t)
                ORDER BY d.visible_at LIMIT 1
            ) AS visible_at OFFSET 0
        ) oldest LEFT JOIN LATERAL (
            SELECT c.ctid AS loc,c.pack_id,c.item_count,c.batchable,c.scheduled,c.visible_at,c.expires_at FROM tammarpg.consumer_pack c
            WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled
              AND c.visible_at<=least(t,oldest.visible_at) AND (c.expires_at IS NULL OR c.expires_at>t)
            ORDER BY c.visible_at LIMIT 1 FOR UPDATE OF c SKIP LOCKED
        ) p ON true;
        packed:=b.pack_id IS NOT NULL;
        IF packed THEN
            wanted:=least(p_limit,b.item_count);
        ELSIF NOT b.has_split THEN
            wanted:=0;
        ELSE
            IF p_limit=1 THEN
                SELECT d.ctid,d.visible_at,d.expires_at INTO pos,due,expiry
                FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
                  AND d.scheduled=p_scheduled AND d.visible_at<=t AND (d.expires_at IS NULL OR d.expires_at>t)
                ORDER BY d.visible_at LIMIT 1 FOR UPDATE SKIP LOCKED;
                wanted:=CASE WHEN FOUND THEN 1 ELSE 0 END;
            ELSE
                SELECT array_agg(tk.pos),max(tk.ready),min(tk.ex) INTO positions,due,expiry FROM (
                    SELECT d.ctid AS pos,d.visible_at AS ready,d.expires_at AS ex
                    FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
                      AND d.scheduled=p_scheduled AND d.visible_at<=t AND (d.expires_at IS NULL OR d.expires_at>t)
                    ORDER BY d.visible_at LIMIT p_limit FOR UPDATE SKIP LOCKED
                ) tk;
                wanted:=coalesce(cardinality(positions),0);
            END IF;
            IF wanted=0 THEN
                -- The older split items could not be locked. Recheck packs without their cutoff.
                SELECT c.ctid AS loc,c.pack_id,c.item_count,c.batchable,c.scheduled,c.visible_at,c.expires_at,false AS has_split
                INTO b FROM tammarpg.consumer_pack c
                WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled
                  AND c.visible_at<=t AND (c.expires_at IS NULL OR c.expires_at>t)
                ORDER BY c.visible_at LIMIT 1 FOR UPDATE OF c SKIP LOCKED;
                packed:=FOUND;
                IF packed THEN wanted:=least(p_limit,b.item_count); END IF;
            END IF;
        END IF;
        IF packed THEN
            due:=b.visible_at;
            expiry:=b.expires_at;
        END IF;
        EXIT WHEN wanted>0;
        -- An empty poll can resolve timeouts without waiting for cron.
        IF checked THEN RETURN; END IF;
        IF NOT EXISTS(SELECT FROM tammarpg.consumer_pack c WHERE c.state='inflight' AND c.group_id=g.group_id
            AND (c.group_id,c.ack_due_at)<=(g.group_id,t))
          AND NOT EXISTS(SELECT FROM tammarpg.consumer_delivery d WHERE d.state='inflight' AND d.group_id=g.group_id
            AND (d.group_id,d.ack_due_at)<=(g.group_id,t)) THEN RETURN; END IF;
        PERFORM tammarpg._consumer_timeouts(g.group_id,least(1000,greatest(32,p_limit)));
        checked:=true;
    END LOOP;
    IF g.capacity IS NULL THEN
        IF cardinality(g.quota_keys)=0 THEN
            t:=clock_timestamp();
            IF due>t OR expiry<=t THEN RETURN; END IF;
            n:=wanted;
        ELSE
            SELECT q.granted,q.admitted_at INTO STRICT n,t FROM tammarpg._scale_take(
                p_lane,pg_backend_pid() & 15,wanted,due,expiry) q;
        END IF;
    ELSE
        -- Lock the subscriber first and recheck its window after shared quota locks.
        SELECT * INTO STRICT budget FROM tammarpg.consumer_budget cb WHERE cb.group_id=g.group_id FOR NO KEY UPDATE;
        t:=clock_timestamp();
        IF due>t OR expiry<=t OR budget.hold_until>t THEN RETURN; END IF;
        starts:=date_bin(make_interval(secs=>g.window_seconds),t,'epoch'::timestamptz);
        IF budget.window_start>starts THEN RETURN; END IF;
        spent:=CASE WHEN budget.window_start=starts THEN budget.used ELSE 0 END;
        IF spent>=g.capacity THEN RETURN; END IF;
        n:=least(wanted,g.capacity-spent)::integer;
        IF cardinality(g.quota_keys)>0 THEN
            SELECT q.granted,q.admitted_at INTO STRICT n,t FROM tammarpg._scale_take(
                p_lane,pg_backend_pid() & 15,n,greatest(due,starts,budget.hold_until),
                least(expiry,starts+make_interval(secs=>g.window_seconds))) q;
        END IF;
        IF n>0 THEN
            UPDATE tammarpg.consumer_budget cb SET used=spent+n,window_start=starts WHERE cb.group_id=g.group_id;
        END IF;
    END IF;
    IF n<=0 THEN RETURN; END IF;
    ack_due_at:=t+g.ack_timeout;
    IF packed THEN
        -- A full ready frame pins all 64 members. Lock at most 15 frames
        -- with the same deadlines, then fetch each body once after the claim.
        IF b.batchable AND n=64 AND p_limit>=128 AND g.capacity IS NULL
           AND cardinality(g.quota_keys)=0 THEN
            RETURN QUERY
            WITH siblings AS MATERIALIZED (
                SELECT c.ctid AS pos FROM tammarpg.consumer_pack c
                WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled
                  AND c.visible_at=due AND c.expires_at IS NOT DISTINCT FROM expiry
                  AND c.ctid<>b.loc AND c.batchable
                LIMIT (p_limit/64)-1 FOR UPDATE SKIP LOCKED
            ), issued AS (
                UPDATE tammarpg.consumer_pack c SET state='inflight',
                    ticket=left(overlay(tammarpg._uuid7()::text placing '8' from 15 for 1),33),
                    worker=p_worker,ack_due_at=consume_event_frames.ack_due_at
                FROM (SELECT b.loc AS pos UNION ALL SELECT x.pos FROM siblings x
                      WHERE due<=clock_timestamp() AND (expiry IS NULL OR expiry>clock_timestamp())
                        AND consume_event_frames.ack_due_at>clock_timestamp()) x
                WHERE c.ctid=x.pos RETURNING c.pack_id,c.ticket
            )
            SELECT NULL::uuid,s.frame_type,NULL::bytea,tammarpg._item_ticket(i.ticket,1),
                1,CASE WHEN p_scheduled THEN due END,expiry,consume_event_frames.ack_due_at,
                i.pack_id,NULL::integer,f.data,s.event_ids
            FROM issued i JOIN tammarpg.shared_pack s ON s.pack_id=i.pack_id
            JOIN tammarpg.shared_frame f ON f.frame_id=i.pack_id;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
            RETURN;
        END IF;
        packed_count:=b.item_count;
        SELECT s.event_ids,s.frame_type INTO STRICT pack_ids,frame_kind
        FROM tammarpg.shared_pack s WHERE s.pack_id=b.pack_id;
    END IF;
    IF packed AND n=packed_count THEN
        prefix:=left(overlay(tammarpg._uuid7()::text placing '8' from 15 for 1),33);
        UPDATE tammarpg.consumer_pack c SET state='inflight',ticket=prefix,worker=p_worker,
            ack_due_at=consume_event_frames.ack_due_at
        WHERE c.ctid=b.loc;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
        IF frame_kind IS NOT NULL THEN
            -- A ready pack pins all members in their original order.
            SELECT f.data INTO STRICT frame_data FROM tammarpg.shared_frame f
            WHERE f.frame_id=b.pack_id AND f.remaining=n;
            -- Common metadata crosses the wire once. Receipts are the claim
            -- prefix followed by a three-digit hexadecimal member number.
            event_type:=frame_kind;
            receipt:=tammarpg._item_ticket(prefix,1);
            attempt:=1;
            scheduled_at:=CASE WHEN b.scheduled THEN b.visible_at END;
            expires_at:=b.expires_at;
            frame_id:=b.pack_id;
            member_ids:=pack_ids;
            RETURN NEXT;
            RETURN;
        END IF;
        RETURN QUERY SELECT e.event_id,e.event_type,e.payload,tammarpg._item_ticket(prefix,x.i::integer),
             1,e.scheduled_at,e.expires_at,consume_event_frames.ack_due_at,
             NULL::bigint,NULL::integer,NULL::bytea,NULL::uuid[]
        FROM unnest(pack_ids) WITH ORDINALITY x(id,i)
        JOIN tammarpg.shared_event e ON e.event_id=x.id WHERE e.payload IS NOT NULL ORDER BY x.i;
        GET DIAGNOSTICS wanted=ROW_COUNT;
        IF wanted<>n THEN RAISE EXCEPTION 'incomplete packed delivery'; END IF;
        RETURN;
    ELSIF packed THEN
        -- Split this subscription only. Its permits are already charged.
        PERFORM tammarpg._expand_delivery(g.group_id,b.pack_id);
        SELECT array_agg(d.ctid ORDER BY x.i) INTO positions
        FROM unnest(pack_ids) WITH ORDINALITY x(id,i)
        JOIN tammarpg.consumer_delivery d ON d.event_id=x.id AND d.group_id=g.group_id;
        IF cardinality(positions) IS DISTINCT FROM b.item_count THEN RAISE serialization_failure; END IF;
        pos:=positions[1];
    END IF;
    IF p_limit=1 THEN
        receipt:=tammarpg._uuid7();
        UPDATE tammarpg.consumer_delivery d SET state='inflight',receipt=consume_event_frames.receipt,
            ack_due_at=consume_event_frames.ack_due_at,worker=p_worker,attempt=d.attempt+1,reason=NULL,failed_at=NULL
        WHERE d.ctid=pos RETURNING d.event_id,d.attempt INTO STRICT id,attempt;
        SELECT e.event_id,e.event_type,e.payload,e.scheduled_at,e.expires_at,
               CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index
        INTO STRICT event_id,event_type,payload,scheduled_at,expires_at,frame_id,frame_index FROM tammarpg.shared_event e WHERE e.event_id=id;
        IF payload IS NULL AND frame_id IS NULL THEN RAISE EXCEPTION 'missing shared payload'; END IF;
        IF frame_id IS NOT NULL THEN
            SELECT f.data INTO STRICT frame_data FROM tammarpg.shared_frame f WHERE f.frame_id=consume_event_frames.frame_id;
        END IF;
        RETURN NEXT;
    ELSE
        RETURN QUERY WITH issued AS (
            UPDATE tammarpg.consumer_delivery d SET state='inflight',receipt=tammarpg._uuid7(),
                ack_due_at=consume_event_frames.ack_due_at,worker=p_worker,attempt=d.attempt+1,reason=NULL,failed_at=NULL
            FROM unnest(positions[1:n]) x(loc) WHERE d.ctid=x.loc
            RETURNING d.event_id,d.receipt,d.attempt,d.ack_due_at
        )
        SELECT i.event_id,e.event_type,e.payload,i.receipt,i.attempt,e.scheduled_at,e.expires_at,i.ack_due_at,
               CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index::integer,
               CASE WHEN e.frame_index IS NOT NULL AND row_number() OVER (PARTITION BY e.pack_id)=1
                   THEN (SELECT f.data FROM tammarpg.shared_frame f WHERE f.frame_id=e.pack_id) END,NULL::uuid[]
        FROM issued i JOIN tammarpg.shared_event e ON e.event_id=i.event_id WHERE e.closed_at IS NULL;
        GET DIAGNOSTICS wanted=ROW_COUNT;
        IF wanted<>n THEN RAISE EXCEPTION 'incomplete delivery'; END IF;
    END IF;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.consume_event_frames(bigint,text,integer,boolean,text) FROM PUBLIC;

-- Preserve the row-per-event contract for existing SQL callers.
CREATE FUNCTION tammarpg.consume_events_wire(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT coalesce(m.id,f.event_id),f.event_type,
           CASE WHEN m.i IS NULL THEN f.payload ELSE ''::bytea END,
           CASE WHEN m.i>1 THEN tammarpg._item_ticket(left(f.receipt::text,33),m.i::integer) ELSE f.receipt END,
           f.attempt,f.scheduled_at,f.expires_at,f.ack_due_at,f.frame_id,
           coalesce(m.i::integer-1,f.frame_index),
           CASE WHEN m.i IS NULL OR m.i=1 THEN f.frame_data END
    FROM tammarpg.consume_event_frames(p_lane,p_name,p_limit,p_scheduled,p_worker) f
    LEFT JOIN LATERAL unnest(f.member_ids) WITH ORDINALITY m(id,i) ON true
$$;

REVOKE ALL ON FUNCTION tammarpg.consume_events_wire(bigint,text,integer,boolean,text) FROM PUBLIC;

CREATE FUNCTION tammarpg.consume_events(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT w.event_id,w.event_type,CASE WHEN w.frame_id IS NULL THEN w.payload ELSE tammarpg._wire_required() END,
           w.receipt,w.attempt,w.scheduled_at,w.expires_at,w.ack_due_at
    FROM tammarpg.consume_event_frames(p_lane,p_name,p_limit,p_scheduled,p_worker) w
$$;

-- Lock all matching packs in the same order as a per-item fallback.
-- The count guard excludes partial sets before any row is updated.
CREATE FUNCTION tammarpg._ack_complete_frames(p_group bigint,p_prefixes text[])
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan AS $$
DECLARE matched integer; n integer;
BEGIN
    WITH locked AS MATERIALIZED (
        SELECT c.ctid AS pos,c.state,c.ack_due_at,c.item_count
        FROM tammarpg.consumer_pack c
        WHERE c.group_id=p_group AND c.ticket=ANY(p_prefixes)
          AND c.state IN ('inflight','acked')
        ORDER BY c.pack_id FOR UPDATE
    ), changed AS (
        UPDATE tammarpg.consumer_pack c SET state='acked',ack_due_at=NULL
        FROM locked l WHERE (SELECT count(*) FROM locked WHERE item_count=64)=cardinality(p_prefixes)
          AND c.ctid=l.pos AND l.state='inflight' AND l.ack_due_at>clock_timestamp() RETURNING 1
    )
    SELECT (SELECT count(*) FROM locked WHERE item_count=64),64*((SELECT count(*) FROM changed)+
        (SELECT count(*) FROM locked WHERE state='acked')) INTO matched,n;
    IF matched=cardinality(p_prefixes) THEN RETURN n; END IF;
    -- The count guard prevents a partial update when a frame was split.
    RETURN NULL;
END
$$;

CREATE FUNCTION tammarpg.ack_event_frames(p_lane bigint,p_name text,p_starts uuid[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan AS $$
DECLARE gid bigint; prefixes text[]; amount integer:=cardinality(p_starts);
    first_id text;
    item record;
BEGIN
    IF amount IS NULL OR amount NOT BETWEEN 1 AND 15 OR array_ndims(p_starts)<>1 THEN RETURN NULL; END IF;
    -- A single group has no lock ordering or partial set to unwind.
    IF amount=1 THEN
        first_id:=p_starts[array_lower(p_starts,1)]::text;
        IF first_id IS NULL OR substr(first_id,15,1)<>'8' OR right(first_id,3)<>'001' THEN RETURN NULL; END IF;
        SELECT c.ctid AS pos,c.state,c.ack_due_at INTO item
        FROM tammarpg.consumer_group g JOIN tammarpg.consumer_pack c ON c.group_id=g.group_id
        WHERE g.lane_id=p_lane AND g.group_name=p_name
          AND c.ticket=left(first_id,33) AND c.item_count=64 FOR UPDATE OF c;
        IF NOT FOUND THEN RETURN NULL; END IF;
        IF item.state='acked' THEN RETURN 64; END IF;
        IF item.state<>'inflight' OR item.ack_due_at<=clock_timestamp() THEN RETURN 0; END IF;
        UPDATE tammarpg.consumer_pack SET state='acked',ack_due_at=NULL WHERE ctid=item.pos;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
        RETURN 64;
    END IF;
    SELECT array_agg(left(x.r::text,33)) INTO prefixes FROM unnest(p_starts) x(r)
    WHERE get_byte(uuid_send(x.r),6)>>4=8 AND right(x.r::text,3)='001';
    IF cardinality(prefixes) IS DISTINCT FROM amount THEN RETURN NULL; END IF;
    SELECT g.group_id INTO STRICT gid FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND g.group_name=p_name;
    RETURN tammarpg._ack_complete_frames(gid,prefixes);
END
$$;

CREATE FUNCTION tammarpg.ack_events(p_lane bigint,p_name text,p_receipts uuid[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan AS $$
DECLARE r1 record; first_ticket uuid; prefix text; gid bigint; n integer; amount integer:=cardinality(p_receipts);
    prefixes text[]; replayed integer:=0;
BEGIN
    IF amount IS NULL OR amount NOT BETWEEN 1 AND 1000 OR array_ndims(p_receipts)<>1
        OR array_position(p_receipts,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'expected 1..1000 receipts' USING ERRCODE='22023';
    END IF;
    SELECT g.group_id INTO STRICT gid FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND g.group_name=p_name;
    first_ticket:=p_receipts[array_lower(p_receipts,1)];
    IF get_byte(uuid_send(first_ticket),6)>>4=8 AND amount>1 THEN
        prefix:=left(first_ticket::text,33);
        -- A complete sequence of frames can be ACKed in place. Lock in the
        -- same order as _expand_tickets and check deadlines after locking.
        IF amount>=128 AND amount%64=0 AND left(p_receipts[array_upper(p_receipts,1)]::text,33)<>prefix THEN
            SELECT array_agg(left(p_receipts[i]::text,33) ORDER BY i) INTO prefixes
            FROM generate_series(array_lower(p_receipts,1),array_upper(p_receipts,1),64) i;
            IF NOT EXISTS (SELECT FROM unnest(p_receipts) WITH ORDINALITY x(val,i)
                WHERE x.val<>tammarpg._item_ticket(prefixes[1+(x.i-1)/64],1+((x.i-1)%64)::integer)) THEN
                n:=tammarpg._ack_complete_frames(gid,prefixes);
                IF n IS NOT NULL THEN RETURN n; END IF;
            END IF;
        END IF;
        -- Only a complete, ordered receipt list qualifies for the fast path.
        IF NOT EXISTS (SELECT FROM unnest(p_receipts) WITH ORDINALITY x(val,i)
              WHERE x.val<>tammarpg._item_ticket(prefix,x.i::integer)) THEN
            SELECT c.ctid AS pos,c.state,c.ack_due_at INTO r1 FROM tammarpg.consumer_pack c
            WHERE c.group_id=gid AND c.ticket=prefix AND c.item_count=amount FOR UPDATE;
            IF FOUND THEN
                IF r1.state='acked' THEN RETURN amount; END IF;
                IF r1.state<>'inflight' OR r1.ack_due_at<=clock_timestamp() THEN RETURN 0; END IF;
                UPDATE tammarpg.consumer_pack SET state='acked',ack_due_at=NULL WHERE ctid=r1.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
                RETURN amount;
            END IF;
        END IF;
    END IF;
    IF get_byte(uuid_send(first_ticket),6)>>4=8 OR (amount>1 AND EXISTS (
        SELECT FROM unnest(p_receipts) r WHERE get_byte(uuid_send(r),6)>>4=8)) THEN
        replayed:=tammarpg._resolve_tickets(gid,p_receipts,true);
        IF replayed=amount THEN RETURN replayed; END IF;
    END IF;
    IF amount=1 THEN
        SELECT d.ctid AS pos,d.state,d.ack_due_at INTO r1 FROM tammarpg.consumer_delivery d
        WHERE d.receipt=p_receipts[array_lower(p_receipts,1)] AND d.group_id=gid FOR UPDATE;
        IF NOT FOUND THEN RETURN 0; END IF;
        IF r1.state='acked' THEN RETURN 1; END IF;
        IF r1.state<>'inflight' OR r1.ack_due_at<=clock_timestamp() THEN RETURN 0; END IF;
        UPDATE tammarpg.consumer_delivery d SET state='acked',ack_due_at=NULL WHERE d.ctid=r1.pos;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
        RETURN 1;
    END IF;
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.state,d.ack_due_at FROM tammarpg.consumer_delivery d
        WHERE d.receipt=ANY(p_receipts) AND d.group_id=gid AND d.state IN ('inflight','acked')
        ORDER BY d.event_id FOR UPDATE
    ), changed AS (
        UPDATE tammarpg.consumer_delivery d SET state='acked',ack_due_at=NULL
        FROM locked r WHERE d.ctid=r.pos AND r.state='inflight' AND r.ack_due_at>clock_timestamp() RETURNING 1
    )
    SELECT ((SELECT count(*) FROM changed)+(SELECT count(*) FROM locked WHERE state='acked'))::integer INTO n;
    RETURN n+replayed;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.consume_events(bigint,text,integer,boolean,text),
    tammarpg._ack_complete_frames(bigint,text[]),
    tammarpg.ack_event_frames(bigint,text,uuid[]),
    tammarpg.ack_events(bigint,text,uuid[]) FROM PUBLIC;

-- Discover ready lanes without claiming work. Walk one key per nonempty
-- subscription in each ready index, regardless of the number of messages.
-- The claim remains authoritative for expiry, locks, budgets and pauses.
CREATE FUNCTION tammarpg.ready_event_lanes(p_name text,p_scheduled boolean DEFAULT false,
    p_after bigint DEFAULT 0,p_limit integer DEFAULT 128)
RETURNS TABLE(lanes bigint[],next_group bigint)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
BEGIN
    IF p_name IS NULL OR octet_length(p_name) NOT BETWEEN 1 AND 128
       OR p_scheduled IS NULL OR p_after IS NULL OR p_after<0
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN
        RAISE invalid_parameter_value;
    END IF;
    RETURN QUERY
    WITH RECURSIVE page(id,step) AS (
        SELECT p_after,0
        UNION ALL
        SELECT least(
            (SELECT b.group_id FROM tammarpg.consumer_pack b
             WHERE b.state='ready' AND b.scheduled=p_scheduled AND b.group_id>=active.group_id ORDER BY b.group_id LIMIT 1),
            (SELECT d.group_id FROM tammarpg.consumer_delivery d
             WHERE d.state='ready' AND d.scheduled=p_scheduled AND d.group_id>=active.group_id ORDER BY d.group_id LIMIT 1)
        ),p.step+1
        FROM page p
        -- Seek past runs of paused or unrelated subscriptions before probing the ready indexes.
        CROSS JOIN LATERAL (
            SELECT g.group_id FROM tammarpg.consumer_group g
            WHERE g.group_name=p_name AND NOT g.paused AND g.group_id>p.id
            ORDER BY g.group_id LIMIT 1
        ) active
        WHERE p.id IS NOT NULL AND p.step<p_limit
    ), candidates AS MATERIALIZED (
        SELECT id FROM page WHERE step>0 AND id IS NOT NULL
    )
    SELECT ARRAY(
        SELECT g.lane_id FROM candidates c JOIN tammarpg.consumer_group g ON g.group_id=c.id
        JOIN tammarpg.lane l ON l.lane_id=g.lane_id
        WHERE g.group_name=p_name AND NOT g.paused
          AND NOT EXISTS (SELECT FROM tammarpg.quota q WHERE q.quota_key=ANY(l.quota_keys)
                          AND q.group_state IN ('PAUSED','STOPPED','CANCELLED'))
          AND (EXISTS(SELECT FROM tammarpg.consumer_pack b WHERE b.group_id=c.id AND b.state='ready'
                      AND b.scheduled=p_scheduled AND b.visible_at<=statement_timestamp())
            OR EXISTS(SELECT FROM tammarpg.consumer_delivery d WHERE d.group_id=c.id AND d.state='ready'
                      AND d.scheduled=p_scheduled AND d.visible_at<=statement_timestamp()))
        ORDER BY c.id
    ),CASE WHEN count(*)=p_limit THEN max(id) END FROM candidates;
END
$$;

-- ready_event_lanes plus lane weights for weighted worker turns.
CREATE FUNCTION tammarpg.ready_event_turns(p_name text,p_scheduled boolean DEFAULT false,
    p_after bigint DEFAULT 0,p_limit integer DEFAULT 128)
RETURNS TABLE(lanes bigint[],next_group bigint,weights smallint[])
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
BEGIN
    IF p_name IS NULL OR octet_length(p_name) NOT BETWEEN 1 AND 128
       OR p_scheduled IS NULL OR p_after IS NULL OR p_after<0
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN
        RAISE invalid_parameter_value;
    END IF;
    RETURN QUERY
    WITH RECURSIVE page(id,step) AS (
        SELECT p_after,0
        UNION ALL
        SELECT least(
            (SELECT b.group_id FROM tammarpg.consumer_pack b
             WHERE b.state='ready' AND b.scheduled=p_scheduled AND b.group_id>=active.group_id ORDER BY b.group_id LIMIT 1),
            (SELECT d.group_id FROM tammarpg.consumer_delivery d
             WHERE d.state='ready' AND d.scheduled=p_scheduled AND d.group_id>=active.group_id ORDER BY d.group_id LIMIT 1)
        ),p.step+1
        FROM page p
        -- Seek past runs of paused or unrelated subscriptions before probing the ready indexes.
        CROSS JOIN LATERAL (
            SELECT g.group_id FROM tammarpg.consumer_group g
            WHERE g.group_name=p_name AND NOT g.paused AND g.group_id>p.id
            ORDER BY g.group_id LIMIT 1
        ) active
        WHERE p.id IS NOT NULL AND p.step<p_limit
    ), candidates AS MATERIALIZED (
        SELECT id FROM page WHERE step>0 AND id IS NOT NULL
    )
    -- One sort feeds both arrays. Weights stay NULL while every ready lane
    -- has the default, so the common page is the same size as ready_event_lanes.
    SELECT coalesce(r.lanes,ARRAY[]::bigint[]),k.next_group,CASE WHEN r.weighted THEN r.weights END
    FROM (SELECT CASE WHEN count(*)=p_limit THEN max(id) END AS next_group FROM candidates) k
    CROSS JOIN (
        SELECT array_agg(s.lane_id) AS lanes,array_agg(s.weight) AS weights,bool_or(s.weight<>1) AS weighted
        FROM (
            SELECT g.lane_id,l.weight FROM candidates c JOIN tammarpg.consumer_group g ON g.group_id=c.id
            JOIN tammarpg.lane l ON l.lane_id=g.lane_id
            WHERE g.group_name=p_name AND NOT g.paused
              AND NOT EXISTS (SELECT FROM tammarpg.quota q WHERE q.quota_key=ANY(l.quota_keys)
                              AND q.group_state IN ('PAUSED','STOPPED','CANCELLED'))
              AND (EXISTS(SELECT FROM tammarpg.consumer_pack b WHERE b.group_id=c.id AND b.state='ready'
                          AND b.scheduled=p_scheduled AND b.visible_at<=statement_timestamp())
                OR EXISTS(SELECT FROM tammarpg.consumer_delivery d WHERE d.group_id=c.id AND d.state='ready'
                          AND d.scheduled=p_scheduled AND d.visible_at<=statement_timestamp()))
            ORDER BY c.id
        ) s
    ) r;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.ready_event_lanes(text,boolean,bigint,integer),
    tammarpg.ready_event_turns(text,boolean,bigint,integer) FROM PUBLIC;
