-- Events and their deliveries commit in one READ COMMITTED transaction.
CREATE OR REPLACE FUNCTION tammarpg._consumer_route_keys(kind text)
RETURNS text[] LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE
SET search_path=pg_catalog,pg_temp AS $$
DECLARE keys text[]:=ARRAY['*',kind]; pos integer:=0; step integer;
BEGIN
    LOOP
        step:=strpos(substr(kind,pos+1),'.');
        EXIT WHEN step=0;
        pos:=pos+step;
        keys:=array_append(keys,left(kind,pos)||'*');
    END LOOP;
    RETURN keys;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._consumer_route_keys(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION tammarpg._raise_unrouted_consumer_batch()
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RAISE EXCEPTION 'no subscriber for one or more new events' USING ERRCODE='22023';
END
$$;
REVOKE ALL ON FUNCTION tammarpg._raise_unrouted_consumer_batch() FROM PUBLIC;

-- p_required names consumers that must receive the event even before they
-- register. Without it, the statement and plan are exactly the filter route.
CREATE OR REPLACE FUNCTION tammarpg.publish_event(p_lane bigint,p_id uuid,p_type text,p_payload bytea,
    p_at timestamptz DEFAULT NULL,p_ttl interval DEFAULT NULL,p_required text[] DEFAULT NULL)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    created timestamptz:=statement_timestamp();
    due timestamptz:=coalesce(p_at,created);
    expiry timestamptz:=due+p_ttl;
    digest bytea:=sha256(p_payload);
    allowed boolean;
    routed bigint;
    named bigint;
    sleepers bigint;
BEGIN
    IF p_lane IS NULL OR p_id IS NULL OR p_type IS NULL OR octet_length(p_type)>128
       OR p_type COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*$'
       OR p_payload IS NULL OR NOT isfinite(p_at) OR NOT isfinite(p_ttl) OR extract(month FROM p_ttl)<>0 OR extract(year FROM p_ttl)<>0
       OR NOT isfinite(expiry) OR expiry<=due THEN
        RAISE EXCEPTION 'invalid event identity, type, payload, schedule or TTL' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'publication requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    -- Lock the subscription set before checking admission.
    SELECT l.accepting INTO STRICT allowed FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE;
    IF NOT allowed THEN RAISE EXCEPTION 'lane closed to publishing' USING ERRCODE='55000'; END IF;
    INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,created_at,scheduled_at,expires_at,payload,signature)
        VALUES (p_id,p_lane,p_type,created,p_at,expiry,p_payload,digest)
        ON CONFLICT (event_id) DO NOTHING;
    IF NOT FOUND THEN
        IF NOT EXISTS(SELECT FROM tammarpg.shared_event e WHERE e.event_id=p_id AND e.lane_id=p_lane
            AND e.event_type=p_type AND e.signature=digest AND e.scheduled_at IS NOT DISTINCT FROM p_at) THEN
            RAISE EXCEPTION 'conflicting event ID' USING ERRCODE='22023';
        END IF;
        RETURN false;
    END IF;
    IF coalesce(cardinality(p_required),0)=0 THEN
        -- See _asleep. Its expression would cost more than this second statement.
        sleepers:=pg_sequence_last_value('tammarpg.event_sleepers'::regclass);
        IF sleepers<>0 THEN
            INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
            SELECT p_id,g.group_id,p_at IS NOT NULL,CASE WHEN NOT g.paused AND sleepers&tammarpg._sleep_bit(g.group_id,p_at IS NOT NULL)<>0
                THEN tammarpg._wake_event(g.group_name,p_at IS NOT NULL,due) ELSE due END,expiry
            FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND g.filters&&(SELECT tammarpg._consumer_route_keys(p_type));
        ELSE
            INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
            SELECT p_id,g.group_id,p_at IS NOT NULL,due,expiry
            FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND g.filters&&(SELECT tammarpg._consumer_route_keys(p_type));
        END IF;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'no subscriber for event type %',p_type USING ERRCODE='22023';
        END IF;
        RETURN true;
    END IF;
    -- Only names never seen on this lane take the provisioning branch.
    WITH routes AS MATERIALIZED (
        SELECT g.group_id,g.group_name,g.paused,g.group_name=ANY(p_required) AS named FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(p_type))
            OR g.group_name=ANY(p_required))
    ), ins AS (
        INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
        SELECT p_id,r.group_id,p_at IS NOT NULL,CASE WHEN NOT r.paused AND tammarpg._asleep(r.group_id,p_at IS NOT NULL)
            THEN tammarpg._wake_event(r.group_name,p_at IS NOT NULL,due) ELSE due END,expiry FROM routes r
    ) SELECT count(*),count(*) FILTER (WHERE r.named) INTO routed,named FROM routes r;
    -- Provisioning validates the names, including more than 64 that all exist.
    IF named<>cardinality(p_required) OR named>64 THEN
        PERFORM tammarpg._provision_consumers(p_lane,p_required);
        INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
        SELECT p_id,g.group_id,p_at IS NOT NULL,CASE WHEN NOT g.paused AND tammarpg._asleep(g.group_id,p_at IS NOT NULL)
            THEN tammarpg._wake_event(g.group_name,p_at IS NOT NULL,due) ELSE due END,expiry
        FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=ANY(p_required)
        ON CONFLICT (event_id,group_id) DO NOTHING;
    END IF;
    RETURN true;
END
$$;

-- Build per-item results from INSERT RETURNING, never a preflight query.
CREATE OR REPLACE FUNCTION tammarpg._publish_events_core(p_lane bigint,p_ids uuid[],p_types text[],
    p_payloads bytea[],p_at timestamptz[],p_ttl interval,p_mask boolean,p_signatures bytea[],
    p_required text[],OUT inserted integer,OUT flags boolean[])
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp
SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    created timestamptz:=statement_timestamp();
    n integer:=cardinality(p_ids);
    allowed boolean;
    packs bigint[];
    routes integer;
    fresh uuid[];
    first_at timestamptz:=p_at[array_lower(p_at,1)];
    first_kind text:=p_types[array_lower(p_types,1)];
    due timestamptz:=coalesce(first_at,created);
    first_id uuid;
    first_body bytea;
    digest bytea;
    sleepers bigint;
BEGIN
    IF n=1 THEN
        -- One event needs no array queries. Same checks, routes and errors as below.
        first_id:=p_ids[array_lower(p_ids,1)];
        first_body:=p_payloads[array_lower(p_payloads,1)];
        digest:=p_signatures[array_lower(p_signatures,1)];
        IF p_lane IS NULL OR cardinality(p_types) IS DISTINCT FROM 1 OR cardinality(p_payloads) IS DISTINCT FROM 1
           OR (p_at IS NOT NULL AND cardinality(p_at)<>1) OR (p_signatures IS NOT NULL AND
               (cardinality(p_signatures)<>1 OR array_ndims(p_signatures)<>1 OR octet_length(digest) IS DISTINCT FROM 32))
           OR array_ndims(p_ids)<>1 OR array_ndims(p_types)<>1 OR array_ndims(p_payloads)<>1 OR array_ndims(p_at)<>1
           OR NOT isfinite(p_ttl) OR extract(month FROM p_ttl)<>0 OR extract(year FROM p_ttl)<>0 OR p_ttl<=interval '0'
           OR first_id IS NULL OR first_body IS NULL OR first_kind IS NULL OR octet_length(first_kind)>128
           OR first_kind COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*$' OR NOT isfinite(first_at) THEN
            RAISE EXCEPTION 'invalid event batch, duplicate ID or TTL' USING ERRCODE='22023';
        END IF;
    ELSIF p_lane IS NULL OR n IS NULL OR n NOT BETWEEN 1 AND 1000 OR cardinality(p_types) IS DISTINCT FROM n
       OR cardinality(p_payloads) IS DISTINCT FROM n OR (p_at IS NOT NULL AND cardinality(p_at)<>n)
       OR (p_signatures IS NOT NULL AND (cardinality(p_signatures)<>n OR array_ndims(p_signatures)<>1
           OR EXISTS(SELECT FROM unnest(p_signatures) s WHERE octet_length(s) IS DISTINCT FROM 32)))
       OR array_ndims(p_ids)<>1 OR array_ndims(p_types)<>1 OR array_ndims(p_payloads)<>1 OR array_ndims(p_at)<>1
       OR NOT isfinite(p_ttl) OR extract(month FROM p_ttl)<>0 OR extract(year FROM p_ttl)<>0 OR p_ttl<=interval '0' OR
       (SELECT count(DISTINCT id) FROM unnest(p_ids) id)<>n OR array_position(p_payloads,NULL) IS NOT NULL
       OR EXISTS (SELECT FROM (SELECT DISTINCT kind FROM unnest(p_types) kind) t WHERE kind IS NULL
         OR octet_length(kind)>128 OR kind COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*$')
       OR EXISTS (SELECT FROM unnest(p_at) t WHERE NOT isfinite(t)) THEN
        RAISE EXCEPTION 'invalid event batch, duplicate ID or TTL' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'publication requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    SELECT l.accepting INTO STRICT allowed FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE;
    IF NOT allowed THEN RAISE EXCEPTION 'lane closed to publishing' USING ERRCODE='55000'; END IF;
    -- Provision once per batch so routing below sees every required group.
    IF cardinality(p_required)>0 AND (cardinality(p_required)>64 OR (SELECT count(*) FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=ANY(p_required))<>cardinality(p_required)) THEN
        PERFORM tammarpg._provision_consumers(p_lane,p_required);
    END IF;
    IF n=1 THEN
        digest:=coalesce(digest,sha256(first_body));
        INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,created_at,scheduled_at,expires_at,payload,signature)
            VALUES (first_id,p_lane,first_kind,created,first_at,coalesce(first_at,created)+p_ttl,first_body,digest)
            ON CONFLICT (event_id) DO NOTHING;
        IF FOUND THEN
            sleepers:=pg_sequence_last_value('tammarpg.event_sleepers'::regclass);
            IF sleepers<>0 THEN
                INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
                SELECT first_id,g.group_id,first_at IS NOT NULL,CASE WHEN NOT g.paused AND sleepers&tammarpg._sleep_bit(g.group_id,first_at IS NOT NULL)<>0
                    THEN tammarpg._wake_event(g.group_name,first_at IS NOT NULL,due) ELSE due END,due+p_ttl
                FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(first_kind))
                    OR g.group_name=ANY(p_required));
            ELSE
                INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
                SELECT first_id,g.group_id,first_at IS NOT NULL,due,due+p_ttl
                FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(first_kind))
                    OR g.group_name=ANY(p_required));
            END IF;
            IF NOT FOUND THEN PERFORM tammarpg._raise_unrouted_consumer_batch(); END IF;
            inserted:=1;
        ELSIF EXISTS(SELECT FROM tammarpg.shared_event e WHERE e.event_id=first_id AND e.lane_id=p_lane
            AND e.event_type=first_kind AND e.signature=digest AND e.scheduled_at IS NOT DISTINCT FROM first_at) THEN
            inserted:=0;
        ELSE
            RAISE EXCEPTION 'conflicting event ID in batch' USING ERRCODE='22023';
        END IF;
        IF p_mask THEN flags:=ARRAY[inserted=1]; END IF;
        RETURN;
    END IF;
    IF n>=8 AND NOT EXISTS(SELECT FROM unnest(p_types) kind WHERE kind<>first_kind)
       AND (p_at IS NULL OR NOT EXISTS(SELECT FROM unnest(p_at) ts WHERE ts IS DISTINCT FROM first_at)) THEN
        -- A homogeneous batch needs one delivery row per group for every 64 events, which a claim of 64
        -- takes whole and a larger claim gathers. A replay conflicts before it writes a body to TOAST.
        SELECT array_agg(nextval('tammarpg.consumer_pack_id')) INTO packs FROM generate_series(1,(n+63)/64);
        WITH ins AS (
            INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,pack_id,created_at,scheduled_at,expires_at,payload,signature)
            SELECT id,p_lane,first_kind,packs[(ord+63)/64],created,first_at,coalesce(first_at,created)+p_ttl,body,coalesce(sig,sha256(body))
            FROM unnest(p_ids,p_payloads,p_signatures) WITH ORDINALITY a(id,body,sig,ord) ORDER BY id
            ON CONFLICT(event_id) DO NOTHING RETURNING event_id,pack_id
        ), parts AS MATERIALIZED (
            SELECT i.pack_id,count(*)::integer AS items,array_agg(i.event_id ORDER BY i.event_id) AS ids,
                   64*(array_position(packs,i.pack_id)-1) AS skipped FROM ins i GROUP BY i.pack_id
        ), members AS (
            -- Keep the published order unless part of the 64 already existed.
            INSERT INTO tammarpg.shared_pack(pack_id,event_ids)
            SELECT p.pack_id,CASE WHEN p.items=least(64,n-p.skipped)
                THEN p_ids[array_lower(p_ids,1)+p.skipped:array_lower(p_ids,1)+p.skipped+63] ELSE p.ids END FROM parts p
        ), routed AS (
            -- Packs become ready a microsecond apart, so claims take them in the published order.
            INSERT INTO tammarpg.consumer_pack(pack_id,group_id,item_count,scheduled,visible_at,expires_at,min_event_id)
            SELECT p.pack_id,g.group_id,p.items,first_at IS NOT NULL,
                   CASE WHEN NOT g.paused AND tammarpg._asleep(g.group_id,first_at IS NOT NULL)
                       THEN tammarpg._wake_event(g.group_name,first_at IS NOT NULL,due) ELSE due END
                       +p.skipped/64*interval '1 microsecond',due+p_ttl,p.ids[1]
            FROM tammarpg.consumer_group g CROSS JOIN parts p
            WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(first_kind))
                OR g.group_name=ANY(p_required)) ORDER BY p.pack_id RETURNING 1
        ) SELECT count(*),array_agg(event_id) FILTER (WHERE p_mask),(SELECT count(*) FROM routed)
        INTO inserted,fresh,routes FROM ins;
        IF inserted>0 AND routes=0 THEN RAISE EXCEPTION 'no subscriber for event type %',first_kind USING ERRCODE='22023'; END IF;
    ELSE
        -- Acquire overlapping IDs in the same order and route each type once.
        WITH ins AS (
            INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,created_at,scheduled_at,expires_at,payload,signature)
            SELECT id,p_lane,kind,created,at_time,coalesce(at_time,created)+p_ttl,body,coalesce(sig,sha256(body))
            FROM unnest(p_ids,p_types,p_payloads,p_at,p_signatures) a(id,kind,body,at_time,sig)
            ORDER BY id ON CONFLICT(event_id) DO NOTHING
            RETURNING event_id,event_type,scheduled_at,expires_at
        ), types AS MATERIALIZED (
            SELECT t.event_type,tammarpg._consumer_route_keys(t.event_type) AS keys
            FROM (SELECT DISTINCT event_type FROM ins) t
        ), routed AS (
            INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
            SELECT e.event_id,coalesce(g.group_id,tammarpg._raise_unrouted_consumer_batch()),
                   e.scheduled_at IS NOT NULL,CASE WHEN CASE WHEN e.scheduled_at IS NULL THEN g.asleep ELSE g.asleep_late END
                       THEN tammarpg._wake_event(g.group_name,e.scheduled_at IS NOT NULL,coalesce(e.scheduled_at,created))
                       ELSE coalesce(e.scheduled_at,created) END,e.expires_at
            FROM ins e JOIN (
                SELECT t.event_type,g.*
                FROM types t LEFT JOIN LATERAL (
                    SELECT c.group_id,c.group_name,NOT c.paused AND tammarpg._asleep(c.group_id,false) AS asleep,
                           NOT c.paused AND tammarpg._asleep(c.group_id,true) AS asleep_late FROM tammarpg.consumer_group c WHERE c.lane_id=p_lane
                      AND (c.filters&&t.keys OR c.group_name=ANY(p_required))
                    OFFSET 0
                ) g ON true
                -- OFFSET 0 resolves each distinct type once before joining back to its events.
                OFFSET 0
            ) g USING(event_type)
        )
        SELECT count(*),array_agg(event_id) FILTER (WHERE p_mask) INTO inserted,fresh FROM ins;
    END IF;
    IF inserted<n AND EXISTS(
        SELECT FROM unnest(p_ids,p_types,p_payloads,p_at,p_signatures) a(id,kind,body,at_time,sig)
        LEFT JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=a.id OFFSET 0) e ON true
        WHERE e.event_id IS NULL OR e.lane_id<>p_lane OR e.event_type<>a.kind
           OR e.scheduled_at IS DISTINCT FROM a.at_time OR e.signature<>coalesce(a.sig,sha256(a.body))
    ) THEN
        RAISE EXCEPTION 'conflicting event ID in batch' USING ERRCODE='22023';
    END IF;
    IF p_mask THEN
        IF inserted=0 OR inserted=n THEN
            flags:=array_fill(inserted=n,ARRAY[n]);
        ELSE
            SELECT array_agg(f.id IS NOT NULL ORDER BY i.ord) INTO flags
            FROM unnest(p_ids) WITH ORDINALITY i(id,ord) LEFT JOIN unnest(fresh) f(id) USING(id);
        END IF;
    END IF;
END
$$;
CREATE OR REPLACE FUNCTION tammarpg._publish_events(p_lane bigint,p_ids uuid[],p_types text[],
    p_payloads bytea[],p_at timestamptz[],p_ttl interval,p_mask boolean,p_required text[],
    OUT inserted integer,OUT flags boolean[])
LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT * FROM tammarpg._publish_events_core(p_lane,p_ids,p_types,p_payloads,p_at,p_ttl,p_mask,NULL,p_required)
$$;

-- Trusted SDK writers hash the original bytes before encoding.
CREATE OR REPLACE FUNCTION tammarpg.publish_encoded_events(p_lane bigint,p_ids uuid[],p_types text[],
    p_payloads bytea[],p_at timestamptz[],p_ttl interval,p_signatures bytea[],p_required text[] DEFAULT NULL)
RETURNS boolean[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    -- PL/pgSQL keeps the plan between calls; before PostgreSQL 18 an SQL function plans each one.
    RETURN (SELECT c.flags FROM tammarpg._publish_events_core(p_lane,p_ids,p_types,p_payloads,p_at,p_ttl,true,p_signatures,p_required) c);
END
$$;
REVOKE ALL ON FUNCTION
    tammarpg._publish_events_core(bigint,uuid[],text[],bytea[],timestamptz[],interval,boolean,bytea[],text[]),
    tammarpg.publish_encoded_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,bytea[],text[]) FROM PUBLIC;
CREATE OR REPLACE FUNCTION tammarpg.publish_events(p_lane bigint,p_ids uuid[],p_types text[],
    p_payloads bytea[],p_at timestamptz[] DEFAULT NULL,p_ttl interval DEFAULT NULL,p_required text[] DEFAULT NULL)
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT inserted FROM tammarpg._publish_events(p_lane,p_ids,p_types,p_payloads,p_at,p_ttl,false,p_required)
$$;
CREATE OR REPLACE FUNCTION tammarpg.publish_events_mask(p_lane bigint,p_ids uuid[],p_types text[],
    p_payloads bytea[],p_at timestamptz[] DEFAULT NULL,p_ttl interval DEFAULT NULL,p_required text[] DEFAULT NULL)
RETURNS boolean[] LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT flags FROM tammarpg._publish_events(p_lane,p_ids,p_types,p_payloads,p_at,p_ttl,true,p_required)
$$;
-- Bound the envelope here. Only trusted SDKs can verify zstd content and member hashes.
CREATE OR REPLACE FUNCTION tammarpg._valid_event_frame(data bytea,items integer)
RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN pg_catalog.octet_length(data) BETWEEN 31 AND 16777216 THEN
        pg_catalog.substr(data,1,10)=pg_catalog.decode('895450470d0a1a0a0101','hex')
        AND pg_catalog.substr(data,15,4)=pg_catalog.decode('28b52ffd','hex')
        AND (pg_catalog.get_byte(data,18) & 31)=4
        AND pg_catalog.substr(data,11,4) BETWEEN
            pg_catalog.int4send(greatest(pg_catalog.octet_length(data),20+4*items))
            AND pg_catalog.int4send(16777216)
    ELSE false END
$$;

-- Keep single-frame writes free of array copies and multi-frame requests atomic.
CREATE OR REPLACE FUNCTION tammarpg._publish_frames(
    p_lane bigint,p_ids uuid[],p_type text,p_signatures bytea[],p_frame bytea,p_frames bytea[],
    p_at timestamptz,p_ttl interval,p_required text[]
) RETURNS boolean[] LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp
SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    created timestamptz:=statement_timestamp();
    due timestamptz:=coalesce(p_at,created);
    expiry timestamptz:=due+p_ttl;
    n integer:=cardinality(p_ids);
    allowed boolean;
    pack bigint;
    packs bigint[];
    total integer:=(n+63)/64;
    single_frame boolean:=p_frames IS NULL;
BEGIN
    IF p_lane IS NULL OR n IS NULL OR n NOT BETWEEN 2 AND 1000 OR cardinality(p_signatures) IS DISTINCT FROM n
       OR array_ndims(p_ids)<>1 OR array_ndims(p_signatures)<>1
       OR array_lower(p_ids,1)<>1 OR array_lower(p_signatures,1)<>1
       OR array_position(p_ids,NULL) IS NOT NULL
       OR EXISTS(SELECT FROM unnest(p_signatures) s WHERE octet_length(s) IS DISTINCT FROM 32)
       OR (CASE WHEN single_frame THEN n>64 OR NOT tammarpg._valid_event_frame(p_frame,n)
               ELSE n<=64 OR array_ndims(p_frames)<>1 OR array_lower(p_frames,1)<>1
                    OR cardinality(p_frames)<>total
                    OR EXISTS(SELECT FROM unnest(p_frames) WITH ORDINALITY x(data,i)
                        WHERE NOT tammarpg._valid_event_frame(x.data,CASE WHEN x.i=total THEN greatest(2,n-(total-1)*64)
                            WHEN x.i=total-1 AND n%64=1 THEN 63 ELSE 64 END))
          END)
       OR p_type IS NULL OR octet_length(p_type)>128
       OR p_type COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*$'
       OR NOT isfinite(p_at) OR NOT isfinite(p_ttl) OR extract(month FROM p_ttl)<>0 OR extract(year FROM p_ttl)<>0
       OR NOT isfinite(expiry) OR expiry<=due THEN
        RAISE EXCEPTION 'invalid frame, membership, type, schedule or TTL' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'publication requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    SELECT l.accepting INTO STRICT allowed FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE;
    IF NOT allowed THEN RAISE EXCEPTION 'lane closed to publishing' USING ERRCODE='55000'; END IF;
    IF cardinality(p_required)>0 AND (cardinality(p_required)>64 OR (SELECT count(*) FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=ANY(p_required))<>cardinality(p_required)) THEN
        PERFORM tammarpg._provision_consumers(p_lane,p_required);
    END IF;
    -- Plain INSERT skips speculative writes; on conflict, roll back before comparing UUIDs.
    BEGIN
        IF single_frame THEN
            pack:=nextval('tammarpg.consumer_pack_id');
            INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,pack_id,frame_index,created_at,
                                        scheduled_at,expires_at,payload,signature)
            SELECT a.id,p_lane,p_type,pack,a.ord-1,created,p_at,expiry,NULL,a.sig
            FROM unnest(p_ids,p_signatures) WITH ORDINALITY a(id,sig,ord)
            ORDER BY a.id;
        ELSE
            SELECT array_agg(nextval('tammarpg.consumer_pack_id')) INTO packs FROM generate_series(1,total);
            -- Keep a global UUID lock order. A 65-item tail splits into 63+2.
            INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,pack_id,frame_index,created_at,
                                        scheduled_at,expires_at,payload,signature)
            SELECT a.id,p_lane,p_type,packs[x.part],a.ord-least((x.part-1)*64+1,n-1),
                   created,p_at,expiry,NULL,a.sig
            FROM unnest(p_ids,p_signatures) WITH ORDINALITY a(id,sig,ord)
            CROSS JOIN LATERAL (SELECT CASE WHEN a.ord>=n-1 THEN total ELSE (a.ord+63)/64 END AS part) x
            ORDER BY a.id;
        END IF;
    EXCEPTION WHEN unique_violation THEN
        -- Tell a malformed input array from a legitimate retry.
        IF (SELECT count(DISTINCT id) FROM unnest(p_ids) id)<>n THEN
            RAISE EXCEPTION 'duplicate ID in frame' USING ERRCODE='22023';
        END IF;
        IF NOT EXISTS(
            SELECT FROM unnest(p_ids,p_signatures) a(id,sig)
            LEFT JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=a.id OFFSET 0) e ON true
            WHERE e.event_id IS NULL OR e.lane_id<>p_lane OR e.event_type<>p_type
               OR e.scheduled_at IS DISTINCT FROM p_at OR e.signature<>a.sig
        ) THEN RETURN array_fill(false,ARRAY[n]); END IF;
        RAISE EXCEPTION 'frame needs per-item conflict checks' USING ERRCODE='TP001';
    END;
    IF single_frame THEN
        WITH frame AS (
            INSERT INTO tammarpg.shared_frame(frame_id,data,remaining) VALUES(pack,p_frame,n)
        ), members AS (
            INSERT INTO tammarpg.shared_pack(pack_id,event_ids,frame_type) VALUES(pack,p_ids,p_type)
        )
        INSERT INTO tammarpg.consumer_pack(pack_id,group_id,item_count,scheduled,visible_at,expires_at,min_event_id,batchable)
        SELECT pack,g.group_id,n,p_at IS NOT NULL,CASE WHEN NOT g.paused AND tammarpg._asleep(g.group_id,p_at IS NOT NULL)
            THEN tammarpg._wake_event(g.group_name,p_at IS NOT NULL,due) ELSE due END,expiry,
               (SELECT id FROM unnest(p_ids) id ORDER BY id LIMIT 1),
               n=64 AND substr(p_frame,11,4)<=int4send(1048576)
        FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(p_type))
            OR g.group_name=ANY(p_required));
    ELSE
        WITH boundaries AS MATERIALIZED (
            SELECT i,lo,hi,(SELECT id FROM unnest(p_ids[lo:hi]) id ORDER BY id LIMIT 1) AS first_id,
                   hi-lo=63 AND substr(p_frames[i],11,4)<=int4send(1048576) AS batchable
            FROM generate_series(1,total) i CROSS JOIN LATERAL (
                SELECT least((i-1)*64+1,n-1) lo,CASE WHEN i=total THEN n ELSE least(i*64,n-2) END hi
            ) bounds
        ), frames AS (
            INSERT INTO tammarpg.shared_frame(frame_id,data,remaining)
            SELECT packs[i],p_frames[i],hi-lo+1 FROM boundaries
        ), members AS (
            INSERT INTO tammarpg.shared_pack(pack_id,event_ids,frame_type)
            SELECT packs[i],p_ids[lo:hi],p_type FROM boundaries
        )
        INSERT INTO tammarpg.consumer_pack(pack_id,group_id,item_count,scheduled,visible_at,expires_at,min_event_id,batchable)
        SELECT packs[b.i],g.group_id,b.hi-b.lo+1,p_at IS NOT NULL,CASE WHEN NOT g.paused AND tammarpg._asleep(g.group_id,p_at IS NOT NULL)
            THEN tammarpg._wake_event(g.group_name,p_at IS NOT NULL,due) ELSE due END,expiry,b.first_id,b.batchable
        FROM tammarpg.consumer_group g CROSS JOIN boundaries b
        WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(p_type))
            OR g.group_name=ANY(p_required));
    END IF;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'no subscriber for event type %',p_type USING ERRCODE='22023';
    END IF;
    RETURN array_fill(true,ARRAY[n]);
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.publish_frame(
    p_lane bigint,p_ids uuid[],p_type text,p_signatures bytea[],p_frame bytea,
    p_at timestamptz DEFAULT NULL,p_ttl interval DEFAULT NULL,p_required text[] DEFAULT NULL
) RETURNS boolean[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RETURN tammarpg._publish_frames(p_lane,p_ids,p_type,p_signatures,p_frame,NULL,p_at,p_ttl,p_required);
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.publish_frames(
    p_lane bigint,p_ids uuid[],p_type text,p_signatures bytea[],p_frames bytea[],
    p_at timestamptz DEFAULT NULL,p_ttl interval DEFAULT NULL,p_required text[] DEFAULT NULL
) RETURNS boolean[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RETURN tammarpg._publish_frames(p_lane,p_ids,p_type,p_signatures,NULL,p_frames,p_at,p_ttl,p_required);
END
$$;

REVOKE ALL ON FUNCTION
    tammarpg._valid_event_frame(bytea,integer),
    tammarpg._publish_frames(bigint,uuid[],text,bytea[],bytea,bytea[],timestamptz,interval,text[]),
    tammarpg.publish_frame(bigint,uuid[],text,bytea[],bytea,timestamptz,interval,text[]),
    tammarpg.publish_frames(bigint,uuid[],text,bytea[],bytea[],timestamptz,interval,text[]) FROM PUBLIC;
REVOKE ALL ON FUNCTION
    tammarpg._publish_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,boolean,text[]),
    tammarpg.publish_events_mask(bigint,uuid[],text[],bytea[],timestamptz[],interval,text[]),
    tammarpg.publish_event(bigint,uuid,text,bytea,timestamptz,interval,text[]),
    tammarpg.publish_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,text[]) FROM PUBLIC;
