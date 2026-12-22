-- When a lane's shared limits next admit a claim: 'infinity' while a group is paused, NULL or a past time
-- when nothing defers it. Reads without locks. Prepaid credits outlast the window's count, so any this
-- lane can spend leave the claim to decide. As in _scale_take, group credits serve only a single-key lane
-- without its own credit rows.
CREATE OR REPLACE FUNCTION tammarpg._quota_resume(p_lane bigint,p_keys text[],t timestamptz) RETURNS timestamptz
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE resume_at timestamptz;
BEGIN
    SELECT max(CASE WHEN q.group_state IN ('PAUSED','STOPPED','CANCELLED') THEN 'infinity' ELSE greatest(
        CASE WHEN q.capacity<9223372036854775807 THEN q.group_hold_until END,
        CASE WHEN q.used>=q.capacity THEN q.window_start+make_interval(secs=>q.window_seconds) END) END)
    INTO resume_at FROM tammarpg.quota q WHERE q.quota_key=ANY(p_keys);
    IF resume_at>t AND (EXISTS(SELECT FROM tammarpg.scale_credit s WHERE s.lane_id=p_lane AND s.remaining>0 AND s.valid_until>t)
        OR (cardinality(p_keys)=1 AND NOT EXISTS(SELECT FROM tammarpg.scale_credit s WHERE s.lane_id=p_lane)
            AND EXISTS(SELECT FROM tammarpg.group_credit s WHERE s.group_key=ANY(p_keys)
                AND s.remaining>0 AND s.valid_until>t))) THEN RETURN NULL; END IF;
    RETURN resume_at;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._quota_resume(bigint,text[],timestamptz) FROM PUBLIC;

-- Whether a lease of the group has run out. One group's range sorted by the group first, with sorts off,
-- keeps every plan off the indexes of all groups' deadlines, also one made while nothing was leased.
CREATE OR REPLACE FUNCTION tammarpg._leases_ended(p_group bigint,t timestamptz) RETURNS boolean
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off SET enable_sort=off AS $$
BEGIN
    RETURN (SELECT true FROM tammarpg.consumer_pack p WHERE p.state='inflight' AND p.group_id BETWEEN p_group AND p_group
            AND (p.group_id,p.ack_due_at)<=(p_group,t) ORDER BY p.group_id,p.ack_due_at LIMIT 1) IS NOT NULL
        OR (SELECT true FROM tammarpg.consumer_delivery d WHERE d.state='inflight' AND d.group_id BETWEEN p_group AND p_group
            AND (d.group_id,d.ack_due_at)<=(p_group,t) ORDER BY d.group_id,d.ack_due_at LIMIT 1) IS NOT NULL;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._leases_ended(bigint,timestamptz) FROM PUBLIC;

-- Claims and quota reservations roll back together.
-- A plan cached while the tables were nearly empty must still suit a backlog. Without sequential scans,
-- ctid updates stay TID scans; OFFSET 0 keeps each lookup by key; "+0", "||''" and uuid_send(), which
-- sorts like the uuid, keep a query for given receipts off every index but the receipt's.
CREATE OR REPLACE FUNCTION tammarpg.consume_event_frames(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea,member_ids uuid[])
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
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
    locked boolean:=false;
    split_at timestamptz;
    pack_at timestamptz;
    pack_loc tid;
    oldest timestamptz;
    b record;
    pack_ids uuid[];
    prefix text;
    frame_kind text;
    packed boolean;
    packed_count integer;
    room integer;
    locs tid[];
    totals bigint[];
    last timestamptz;
    packs bigint[];
    tickets text[];
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 OR p_scheduled IS NULL
        OR octet_length(p_worker) NOT BETWEEN 1 AND 128
        OR p_worker COLLATE "C" ~ '^[[:space:]]|[[:space:]]$|[[:cntrl:]]' THEN
        RAISE EXCEPTION 'invalid consumer limit, mode or worker' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'consumption requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    SELECT l.quota_keys,c.group_id,c.paused,c.ack_timeout,c.capacity,c.window_seconds,l.ctid AS lane_loc,c.ctid AS group_loc
    INTO STRICT g FROM tammarpg.lane l JOIN tammarpg.consumer_group c ON c.lane_id=l.lane_id
    WHERE l.lane_id=p_lane AND c.group_name=p_name;
    IF g.paused THEN RETURN; END IF;
    LOOP
        t:=clock_timestamp();
        -- Look before locking: a claim that cannot return anything must not write, commit or wait.
        -- Claimed items leave dead index entries before the ready ones until vacuum. Walk past them once
        -- here and start every later scan at the oldest ready item.
        SELECT s.loc,s.visible_at,p.loc,p.visible_at,least(s.visible_at,p.visible_at) INTO pos,split_at,pack_loc,pack_at,oldest
        FROM (SELECT) one LEFT JOIN LATERAL (
            SELECT d.ctid AS loc,d.visible_at FROM tammarpg.consumer_delivery d
            WHERE d.group_id=g.group_id AND d.state='ready' AND d.scheduled=p_scheduled
              AND d.visible_at<=t AND (d.expires_at IS NULL OR d.expires_at>t)
            ORDER BY d.visible_at LIMIT 1
        ) s ON true LEFT JOIN LATERAL (
            SELECT c.ctid AS loc,c.visible_at FROM tammarpg.consumer_pack c
            WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled
              AND c.visible_at<=t AND (c.expires_at IS NULL OR c.expires_at>t)
            ORDER BY c.visible_at LIMIT 1
        ) p ON true;
        IF oldest IS NULL AND (checked OR NOT tammarpg._leases_ended(g.group_id,t)) THEN RETURN; END IF;
        IF NOT locked THEN
            IF g.capacity IS NOT NULL AND EXISTS(SELECT FROM tammarpg.consumer_budget cb WHERE cb.group_id=g.group_id
                AND (cb.hold_until>t OR (cb.used>=g.capacity AND cb.window_start+make_interval(secs=>g.window_seconds)>t))) THEN
                RETURN;
            END IF;
            IF cardinality(g.quota_keys)>0 AND tammarpg._quota_resume(p_lane,g.quota_keys,t)>t THEN RETURN; END IF;
            SELECT l.quota_keys,c.group_id,c.paused,c.ack_timeout,c.capacity,c.window_seconds INTO g
            FROM tammarpg.lane l CROSS JOIN tammarpg.consumer_group c
            WHERE l.ctid=g.lane_loc AND l.lane_id=p_lane AND c.ctid=g.group_loc AND c.lane_id=p_lane AND c.group_name=p_name
            FOR KEY SHARE OF l FOR SHARE OF c;
            IF NOT FOUND THEN
                SELECT l.quota_keys,c.group_id,c.paused,c.ack_timeout,c.capacity,c.window_seconds INTO STRICT g
                FROM tammarpg.lane l JOIN tammarpg.consumer_group c ON c.lane_id=l.lane_id
                WHERE l.lane_id=p_lane AND c.group_name=p_name FOR KEY SHARE OF l FOR SHARE OF c;
            END IF;
            IF g.paused THEN RETURN; END IF;
            locked:=true;
            t:=clock_timestamp();
        END IF;
        packed:=false;
        wanted:=0;
        IF pack_at<=coalesce(split_at,pack_at) THEN
            SELECT c.ctid AS loc,c.pack_id,c.item_count,c.batchable,c.scheduled,c.visible_at,c.expires_at
            INTO b FROM tammarpg.consumer_pack c
            WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled AND c.visible_at>=oldest
              AND c.visible_at<=least(t,split_at) AND (c.expires_at IS NULL OR c.expires_at>t)
            ORDER BY c.visible_at LIMIT 1 FOR UPDATE OF c SKIP LOCKED;
            packed:=FOUND;
        END IF;
        IF NOT packed THEN
            IF p_limit=1 THEN
                SELECT d.ctid,d.visible_at,d.expires_at INTO pos,due,expiry
                FROM tammarpg.consumer_delivery d WHERE d.ctid=pos AND d.group_id=g.group_id AND d.state='ready'
                  AND d.scheduled=p_scheduled AND d.visible_at<=t AND (d.expires_at IS NULL OR d.expires_at>t)
                FOR UPDATE SKIP LOCKED;
                IF NOT FOUND THEN
                    SELECT d.ctid,d.visible_at,d.expires_at INTO pos,due,expiry
                    FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
                      AND d.scheduled=p_scheduled AND d.visible_at>=oldest AND d.visible_at<=t
                      AND (d.expires_at IS NULL OR d.expires_at>t)
                    ORDER BY d.visible_at LIMIT 1 FOR UPDATE SKIP LOCKED;
                END IF;
                IF FOUND THEN wanted:=1; END IF;
            ELSE
                SELECT array_agg(tk.pos),max(tk.ready),min(tk.ex) INTO positions,due,expiry FROM (
                    SELECT d.ctid AS pos,d.visible_at AS ready,d.expires_at AS ex
                    FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
                      AND d.scheduled=p_scheduled AND d.visible_at>=oldest AND d.visible_at<=t
                      AND (d.expires_at IS NULL OR d.expires_at>t)
                    ORDER BY d.visible_at LIMIT p_limit FOR UPDATE SKIP LOCKED
                ) tk;
                wanted:=coalesce(cardinality(positions),0);
                IF wanted BETWEEN 1 AND p_limit-1 AND pack_loc IS NOT NULL THEN
                    -- A small claim that ends one split pack goes on into the next.
                    SELECT c.ctid AS loc,c.pack_id,c.item_count,c.batchable,c.scheduled,c.visible_at,c.expires_at
                    INTO b FROM tammarpg.consumer_pack c
                    WHERE c.ctid=pack_loc AND c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled
                      AND c.visible_at<=t AND (c.expires_at IS NULL OR c.expires_at>t) AND c.item_count>p_limit
                      AND (SELECT s.frame_type IS NULL FROM tammarpg.shared_pack s WHERE s.pack_id=c.pack_id)
                    FOR UPDATE OF c SKIP LOCKED;
                    packed:=FOUND;
                END IF;
            END IF;
            IF wanted=0 THEN
                -- No separate item could be locked. Take a pack even if it became ready after them.
                SELECT c.ctid AS loc,c.pack_id,c.item_count,c.batchable,c.scheduled,c.visible_at,c.expires_at
                INTO b FROM tammarpg.consumer_pack c
                WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled AND c.visible_at>=oldest
                  AND c.visible_at<=t AND (c.expires_at IS NULL OR c.expires_at>t)
                ORDER BY c.visible_at LIMIT 1 FOR UPDATE OF c SKIP LOCKED;
                packed:=FOUND;
            END IF;
        END IF;
        IF packed THEN
            wanted:=least(p_limit,b.item_count);
            due:=greatest(due,b.visible_at);
            expiry:=least(expiry,b.expires_at);
        END IF;
        EXIT WHEN wanted>0;
        -- An empty poll can resolve timeouts without waiting for cron.
        IF checked OR NOT tammarpg._leases_ended(g.group_id,t) THEN RETURN; END IF;
        PERFORM tammarpg._consumer_timeouts(g.group_id,least(1000,greatest(32,p_limit)));
        checked:=true;
    END LOOP;
    IF packed THEN
        packed_count:=b.item_count;
        SELECT s.event_ids,s.frame_type INTO STRICT pack_ids,frame_kind
        FROM tammarpg.shared_pack s WHERE s.pack_id=b.pack_id;
        -- A larger claim gathers the packs that became ready with this one: plain ones up to the limit, or
        -- full frames that no rate limit can split. A reader decides from the first row how to read the rest.
        room:=CASE WHEN frame_kind IS NULL THEN least(p_limit,g.capacity)
                   WHEN b.batchable AND g.capacity IS NULL AND cardinality(g.quota_keys)=0 THEN p_limit END;
        IF room>=packed_count+64 THEN
            -- Lock only what is returned: the caller's transaction may hold the locks for long.
            SELECT array_agg(s.pos ORDER BY s.total),array_agg(s.total ORDER BY s.total),max(s.visible_at) INTO locs,totals,last FROM (
                SELECT q.pos,q.visible_at,packed_count+sum(q.item_count) OVER (ORDER BY q.visible_at,q.pack_id) AS total FROM (
                    SELECT c.ctid AS pos,c.pack_id,c.item_count,c.visible_at FROM tammarpg.consumer_pack c
                    WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled AND c.visible_at>=due
                      AND c.visible_at<=least(t,due+CASE WHEN frame_kind IS NULL THEN interval '15 microseconds' ELSE '0' END)
                      AND c.expires_at IS NOT DISTINCT FROM expiry AND c.ctid<>b.loc AND c.item_count<=64
                      AND CASE WHEN frame_kind IS NOT NULL THEN c.batchable
                               ELSE (SELECT s.frame_type IS NULL FROM tammarpg.shared_pack s WHERE s.pack_id=c.pack_id) END
                    ORDER BY c.visible_at LIMIT (room-packed_count)/64 FOR UPDATE SKIP LOCKED
                ) q
            ) s;
            locs:=b.loc||locs;
            totals:=packed_count||totals;
            wanted:=totals[cardinality(totals)];
            IF frame_kind IS NULL AND wanted<room AND cardinality(totals)>(room-packed_count)/64 THEN
                -- The batch may end in a smaller pack, or the rate limit inside the next one.
                SELECT c.ctid,c.item_count INTO pos,n FROM tammarpg.consumer_pack c
                WHERE c.ctid=(SELECT q.ctid FROM tammarpg.consumer_pack q
                        WHERE q.group_id=g.group_id AND q.state='ready' AND q.scheduled=p_scheduled
                          AND q.visible_at>last AND q.visible_at<=least(t,due+interval '15 microseconds')
                        ORDER BY q.visible_at LIMIT 1)
                  AND c.state='ready' AND c.item_count<=p_limit-wanted AND c.expires_at IS NOT DISTINCT FROM expiry
                  AND (SELECT s.frame_type IS NULL FROM tammarpg.shared_pack s WHERE s.pack_id=c.pack_id)
                FOR UPDATE OF c SKIP LOCKED;
                IF FOUND THEN
                    locs:=locs||pos;
                    wanted:=wanted+n;
                    totals:=totals||wanted::bigint;
                END IF;
            END IF;
        END IF;
    END IF;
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
    IF totals IS NOT NULL AND n>=packed_count THEN
        WITH issued AS (
            UPDATE tammarpg.consumer_pack c SET state='inflight',
                ticket=left(overlay(tammarpg._uuid7()::text placing '8' from 15 for 1),33),
                worker=p_worker,ack_due_at=consume_event_frames.ack_due_at
            FROM unnest(locs,totals) x(pos,total) WHERE c.ctid=x.pos AND x.total<=n
            RETURNING x.total,c.pack_id,c.ticket
        ) SELECT array_agg(i.pack_id ORDER BY i.total),array_agg(i.ticket ORDER BY i.total),max(i.total)
        INTO packs,tickets,wanted FROM issued i;
        IF packs IS NULL THEN RAISE serialization_failure; END IF;
        IF frame_kind IS NOT NULL THEN
            RETURN QUERY SELECT NULL::uuid,m.frame_type,NULL::bytea,tammarpg._item_ticket(i.ticket,1),
                1,CASE WHEN p_scheduled THEN due END,expiry,consume_event_frames.ack_due_at,
                i.pack_id,NULL::integer,m.data,m.event_ids
            FROM unnest(packs,tickets) i(pack_id,ticket) CROSS JOIN LATERAL (
                SELECT s.frame_type,s.event_ids,f.data FROM tammarpg.shared_pack s
                JOIN tammarpg.shared_frame f ON f.frame_id=s.pack_id WHERE s.pack_id=i.pack_id OFFSET 0) m;
            GET DIAGNOSTICS packed_count=ROW_COUNT;
            IF packed_count<>cardinality(packs) THEN RAISE EXCEPTION 'incomplete packed delivery'; END IF;
            RETURN;
        END IF;
        RETURN QUERY SELECT e.event_id,e.event_type,e.payload,tammarpg._item_ticket(i.ticket,x.i::integer),
            1,e.scheduled_at,e.expires_at,consume_event_frames.ack_due_at,
            NULL::bigint,NULL::integer,NULL::bytea,NULL::uuid[]
        FROM unnest(packs,tickets) WITH ORDINALITY i(pack_id,ticket,ord)
        CROSS JOIN LATERAL (SELECT s.event_ids FROM tammarpg.shared_pack s WHERE s.pack_id=i.pack_id OFFSET 0) m
        CROSS JOIN LATERAL unnest(m.event_ids) WITH ORDINALITY x(id,i)
        CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=x.id
            AND q.payload IS NOT NULL OFFSET 0) e ORDER BY i.ord,x.i;
        GET DIAGNOSTICS packed_count=ROW_COUNT;
        IF packed_count<>wanted THEN RAISE EXCEPTION 'incomplete packed delivery'; END IF;
        n:=n-wanted;
        IF n=0 THEN RETURN; END IF;
        -- The rate limit ends inside the next pack.
        SELECT c.pack_id,c.item_count,s.event_ids INTO STRICT b FROM tammarpg.consumer_pack c
        CROSS JOIN LATERAL (SELECT q.event_ids FROM tammarpg.shared_pack q WHERE q.pack_id=c.pack_id OFFSET 0) s
        WHERE c.ctid=locs[cardinality(packs)+1];
        packed_count:=b.item_count;
        pack_ids:=b.event_ids;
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
            -- Common metadata crosses the wire once.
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
        CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=x.id
            AND q.payload IS NOT NULL OFFSET 0) e ORDER BY x.i;
        GET DIAGNOSTICS wanted=ROW_COUNT;
        IF wanted<>n THEN RAISE EXCEPTION 'incomplete packed delivery'; END IF;
        RETURN;
    ELSIF packed THEN
        -- Split this subscription only. Its permits are already charged.
        PERFORM tammarpg._expand_delivery(g.group_id,b.pack_id);
        wanted:=coalesce(cardinality(positions),0)+b.item_count;
        SELECT positions||array_agg(d.ctid ORDER BY x.i) INTO positions
        FROM unnest(pack_ids) WITH ORDINALITY x(id,i)
        CROSS JOIN LATERAL (SELECT q.ctid FROM tammarpg.consumer_delivery q WHERE q.event_id=x.id
            AND q.group_id=g.group_id OFFSET 0) d;
        IF cardinality(positions) IS DISTINCT FROM wanted THEN RAISE serialization_failure; END IF;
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
            FROM unnest(positions[1:n]) WITH ORDINALITY x(loc,i) WHERE d.ctid=x.loc
            RETURNING x.i,d.event_id,d.receipt,d.attempt,d.ack_due_at
        )
        SELECT i.event_id,e.event_type,e.payload,i.receipt,i.attempt,e.scheduled_at,e.expires_at,i.ack_due_at,
               CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index::integer,
               CASE WHEN e.frame_index IS NOT NULL AND row_number() OVER (PARTITION BY e.pack_id ORDER BY i.i)=1
                   THEN (SELECT f.data FROM tammarpg.shared_frame f WHERE f.frame_id=e.pack_id) END,NULL::uuid[]
        FROM issued i CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=i.event_id
            AND q.closed_at IS NULL OFFSET 0) e ORDER BY i.i;
        GET DIAGNOSTICS wanted=ROW_COUNT;
        IF wanted<>n THEN RAISE EXCEPTION 'incomplete delivery'; END IF;
    END IF;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.consume_event_frames(bigint,text,integer,boolean,text) FROM PUBLIC;

-- Expands frames to one row per event.
CREATE OR REPLACE FUNCTION tammarpg.consume_events_wire(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    -- PL/pgSQL keeps the plan between calls; before PostgreSQL 18 an SQL function plans each one.
    RETURN QUERY
    SELECT coalesce(m.id,f.event_id),f.event_type,
           CASE WHEN m.i IS NULL THEN f.payload ELSE ''::bytea END,
           CASE WHEN m.i>1 THEN tammarpg._item_ticket(left(f.receipt::text,33),m.i::integer) ELSE f.receipt END,
           f.attempt,f.scheduled_at,f.expires_at,f.ack_due_at,f.frame_id,
           coalesce(m.i::integer-1,f.frame_index),
           CASE WHEN m.i IS NULL OR m.i=1 THEN f.frame_data END
    FROM tammarpg.consume_event_frames(p_lane,p_name,p_limit,p_scheduled,p_worker) f
    LEFT JOIN LATERAL unnest(f.member_ids) WITH ORDINALITY m(id,i) ON true;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.consume_events_wire(bigint,text,integer,boolean,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION tammarpg.consume_events(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT w.event_id,w.event_type,CASE WHEN w.frame_id IS NULL THEN w.payload ELSE tammarpg._wire_required() END,
           w.receipt,w.attempt,w.scheduled_at,w.expires_at,w.ack_due_at
    FROM tammarpg.consume_event_frames(p_lane,p_name,p_limit,p_scheduled,p_worker) w
$$;

-- An ACK settles the packs it covers whole and splits the rest. A replay counts valid members once without
-- rebuilding settled rows.
CREATE OR REPLACE FUNCTION tammarpg._resolve_tickets(p_group bigint,p_receipts uuid[],p_ack boolean) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE b record; n integer:=0;
BEGIN
    FOR b IN
        WITH requested AS (
            SELECT left(x.receipt::text,33) COLLATE "C" AS ticket,
                   array_agg(DISTINCT right(x.receipt::text,3) COLLATE "C" ORDER BY right(x.receipt::text,3) COLLATE "C") AS members
            FROM unnest(p_receipts) x(receipt)
            WHERE get_byte(uuid_send(x.receipt),6)>>4=8 AND right(x.receipt::text,3)<>'000'
            GROUP BY 1
        )
        SELECT c.ctid AS pos,c.pack_id,c.ack_due_at,c.state,c.item_count,r.members FROM tammarpg.consumer_pack c
        JOIN requested r ON r.ticket=c.ticket AND r.members[1]<=lpad(to_hex(c.item_count::integer),3,'0')
        -- Always look packs up by ticket, even in a plan cached while there were few (see consume.sql).
        WHERE c.ticket=ANY(ARRAY(SELECT q.ticket FROM requested q)) AND c.group_id+0=p_group
          AND ((p_ack AND c.state||''='acked') OR (c.state||''='inflight' AND c.ack_due_at>clock_timestamp()))
        ORDER BY c.pack_id+0 FOR UPDATE OF c
    LOOP
        IF b.state='acked' THEN
            n:=n+(SELECT count(*) FROM unnest(b.members) m
                  WHERE m COLLATE "C"<=lpad(to_hex(b.item_count::integer),3,'0'));
        ELSIF b.ack_due_at>clock_timestamp() THEN
            IF p_ack AND cardinality(b.members)=b.item_count
               AND b.members[b.item_count]<=lpad(to_hex(b.item_count::integer),3,'0') THEN
                UPDATE tammarpg.consumer_pack c SET state='acked',ack_due_at=NULL WHERE c.ctid=b.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
                n:=n+b.item_count;
            ELSE
                PERFORM tammarpg._expand_delivery(p_group,b.pack_id);
            END IF;
        END IF;
    END LOOP;
    RETURN n;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg._expand_tickets(p_group bigint,p_receipts uuid[]) RETURNS void
LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._resolve_tickets(p_group,p_receipts,false)
$$;

REVOKE ALL ON FUNCTION tammarpg._expand_tickets(bigint,uuid[]),tammarpg._resolve_tickets(bigint,uuid[],boolean) FROM PUBLIC;

-- Lock all matching packs in the same order as a per-item fallback.
-- The count guard excludes partial sets before any row is updated.
CREATE OR REPLACE FUNCTION tammarpg._ack_complete_frames(p_group bigint,p_prefixes text[])
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE matched integer; n integer;
BEGIN
    WITH locked AS MATERIALIZED (
        SELECT c.ctid AS pos,c.state,c.ack_due_at,c.item_count
        FROM tammarpg.consumer_pack c
        WHERE c.group_id+0=p_group AND c.ticket=ANY(p_prefixes)
          AND c.state IN ('inflight','acked')
        ORDER BY c.pack_id+0 FOR UPDATE
    ), changed AS (
        UPDATE tammarpg.consumer_pack c SET state='acked',ack_due_at=NULL
        FROM locked l WHERE (SELECT count(*) FROM locked WHERE item_count=64)=cardinality(p_prefixes)
          AND c.ctid=l.pos AND l.state='inflight' AND l.ack_due_at>clock_timestamp() RETURNING 1
    )
    SELECT (SELECT count(*) FROM locked WHERE item_count=64),64*((SELECT count(*) FROM changed)+
        (SELECT count(*) FROM locked WHERE state='acked')) INTO matched,n;
    IF matched=cardinality(p_prefixes) THEN RETURN n; END IF;
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.ack_event_frames(p_lane bigint,p_name text,p_starts uuid[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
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

CREATE OR REPLACE FUNCTION tammarpg.ack_events(p_lane bigint,p_name text,p_receipts uuid[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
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
        UPDATE tammarpg.consumer_delivery d SET state='acked',ack_due_at=NULL WHERE d.receipt=first_ticket
          AND d.group_id+0=gid AND d.state||''='inflight' AND d.ack_due_at>clock_timestamp();
        IF FOUND THEN RETURN 1; END IF;
        RETURN (SELECT count(*) FROM tammarpg.consumer_delivery d WHERE d.receipt=first_ticket
          AND d.group_id+0=gid AND d.state||''='acked');
    END IF;
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.state,d.ack_due_at FROM tammarpg.consumer_delivery d
        WHERE d.receipt=ANY(p_receipts) AND d.group_id+0=gid AND d.state IN ('inflight','acked')
        ORDER BY uuid_send(d.event_id) FOR UPDATE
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

-- Lists ready lanes without claiming: one index probe per subscription, whatever the backlog. Leaves out
-- lanes whose limit is spent until the next window; the claim stays authoritative for all of it.
CREATE OR REPLACE FUNCTION tammarpg.ready_event_lanes(p_name text,p_scheduled boolean DEFAULT false,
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
        -- Skip-scan past paused or unrelated subscriptions.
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
        SELECT g.lane_id FROM candidates c
        CROSS JOIN LATERAL (SELECT * FROM tammarpg.consumer_group q WHERE q.group_id=c.id OFFSET 0) g
        CROSS JOIN LATERAL (SELECT * FROM tammarpg.lane q WHERE q.lane_id=g.lane_id OFFSET 0) l
        WHERE g.group_name=p_name AND NOT g.paused
          AND (g.capacity IS NULL OR NOT EXISTS(SELECT FROM tammarpg.consumer_budget cb WHERE cb.group_id=g.group_id
              AND (cb.hold_until>statement_timestamp() OR (cb.used>=g.capacity
                  AND cb.window_start+make_interval(secs=>g.window_seconds)>statement_timestamp())) OFFSET 0))
          AND (cardinality(l.quota_keys)=0 OR (tammarpg._quota_resume(l.lane_id,l.quota_keys,
              statement_timestamp())>statement_timestamp()) IS NOT TRUE)
          AND (EXISTS(SELECT FROM tammarpg.consumer_pack b WHERE b.group_id=c.id AND b.state='ready'
                      AND b.scheduled=p_scheduled AND b.visible_at<=statement_timestamp() OFFSET 0)
            OR EXISTS(SELECT FROM tammarpg.consumer_delivery d WHERE d.group_id=c.id AND d.state='ready'
                      AND d.scheduled=p_scheduled AND d.visible_at<=statement_timestamp() OFFSET 0))
        ORDER BY c.id
    ),CASE WHEN count(*)=p_limit THEN max(id) END FROM candidates;
END
$$;

-- ready_event_lanes plus lane weights for weighted worker turns.
CREATE OR REPLACE FUNCTION tammarpg.ready_event_turns(p_name text,p_scheduled boolean DEFAULT false,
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
        -- Skip-scan past paused or unrelated subscriptions.
        CROSS JOIN LATERAL (
            SELECT g.group_id FROM tammarpg.consumer_group g
            WHERE g.group_name=p_name AND NOT g.paused AND g.group_id>p.id
            ORDER BY g.group_id LIMIT 1
        ) active
        WHERE p.id IS NOT NULL AND p.step<p_limit
    ), candidates AS MATERIALIZED (
        SELECT id FROM page WHERE step>0 AND id IS NOT NULL
    )
    -- Weights stay NULL while every ready lane has the default weight.
    SELECT coalesce(r.lanes,ARRAY[]::bigint[]),k.next_group,CASE WHEN r.weighted THEN r.weights END
    FROM (SELECT CASE WHEN count(*)=p_limit THEN max(id) END AS next_group FROM candidates) k
    CROSS JOIN (
        SELECT array_agg(s.lane_id) AS lanes,array_agg(s.weight) AS weights,bool_or(s.weight<>1) AS weighted
        FROM (
            SELECT g.lane_id,l.weight FROM candidates c
            CROSS JOIN LATERAL (SELECT * FROM tammarpg.consumer_group q WHERE q.group_id=c.id OFFSET 0) g
            CROSS JOIN LATERAL (SELECT * FROM tammarpg.lane q WHERE q.lane_id=g.lane_id OFFSET 0) l
            WHERE g.group_name=p_name AND NOT g.paused
              AND (g.capacity IS NULL OR NOT EXISTS(SELECT FROM tammarpg.consumer_budget cb WHERE cb.group_id=g.group_id
                  AND (cb.hold_until>statement_timestamp() OR (cb.used>=g.capacity
                      AND cb.window_start+make_interval(secs=>g.window_seconds)>statement_timestamp())) OFFSET 0))
              AND (cardinality(l.quota_keys)=0 OR (tammarpg._quota_resume(l.lane_id,l.quota_keys,
                  statement_timestamp())>statement_timestamp()) IS NOT TRUE)
              AND (EXISTS(SELECT FROM tammarpg.consumer_pack b WHERE b.group_id=c.id AND b.state='ready'
                          AND b.scheduled=p_scheduled AND b.visible_at<=statement_timestamp() OFFSET 0)
                OR EXISTS(SELECT FROM tammarpg.consumer_delivery d WHERE d.group_id=c.id AND d.state='ready'
                          AND d.scheduled=p_scheduled AND d.visible_at<=statement_timestamp() OFFSET 0))
            ORDER BY c.id
        ) s
    ) r;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.ready_event_lanes(text,boolean,bigint,integer),
    tammarpg.ready_event_turns(text,boolean,bigint,integer) FROM PUBLIC;
