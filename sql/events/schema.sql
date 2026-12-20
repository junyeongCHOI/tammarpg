-- A group ID puts a hash slot of its name above a global sequence, so a name's groups
-- are contiguous and discovery never walks another name's backlog.
CREATE SEQUENCE tammarpg.consumer_group_id AS bigint MAXVALUE 17592186044415 CACHE 64;
-- Inlined into each insert, so it has no SET clause and qualifies every name.
CREATE FUNCTION tammarpg._group_slot(p_name text) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN pg_catalog.int8shl(pg_catalog.int8and(pg_catalog.hashtext(p_name),524287),44);
CREATE TABLE tammarpg.consumer_group (
    group_id bigint PRIMARY KEY,
    lane_id bigint NOT NULL REFERENCES tammarpg.lane,
    group_name text COLLATE "C" NOT NULL,
    filters text[] COLLATE "C" NOT NULL,
    ack_timeout interval NOT NULL,
    max_retries integer NOT NULL CHECK (max_retries BETWEEN 0 AND 100),
    -- Separate holds behind paused, so resuming one never lifts the other.
    -- Placed in the alignment gap before an interval, they add no row bytes.
    user_paused boolean NOT NULL DEFAULT false,
    topic_paused boolean NOT NULL DEFAULT false,
    -- Named as required by a publisher before registering; keeps its deliveries until adopted.
    provisional boolean NOT NULL DEFAULT false,
    retry_delay interval NOT NULL,
    retry_max interval NOT NULL,
    required boolean NOT NULL,
    -- Claims read only the effective flag.
    paused boolean NOT NULL DEFAULT false,
    capacity bigint,
    window_seconds integer NOT NULL,
    UNIQUE(lane_id,group_name),
    CHECK (paused=(user_paused OR topic_paused OR provisional))
);
CREATE INDEX active_subscriptions ON tammarpg.consumer_group(group_name,group_id) WHERE NOT paused;
-- Worth its update cost: on lanes with many narrow groups it beats reading every group.
CREATE INDEX consumer_group_filters ON tammarpg.consumer_group USING gin(filters);
-- An uncapped claim locks policy without writing a counter.
CREATE TABLE tammarpg.consumer_budget (
    group_id bigint PRIMARY KEY REFERENCES tammarpg.consumer_group,
    window_start timestamptz,
    used bigint NOT NULL DEFAULT 0,
    hold_until timestamptz
) WITH (fillfactor=60);

-- Retain the UUID and signature after the final delivery closes.
CREATE TABLE tammarpg.shared_event (
    event_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL,
    event_type text COLLATE "C" NOT NULL,
    pack_id bigint,
    created_at timestamptz NOT NULL,
    scheduled_at timestamptz,
    expires_at timestamptz,
    payload bytea,
    signature bytea NOT NULL,
    closed_at timestamptz,
    frame_index smallint,
    CHECK (CASE WHEN frame_index IS NULL THEN (payload IS NULL)=(closed_at IS NOT NULL)
                ELSE pack_id IS NOT NULL AND payload IS NULL END)
);
ALTER TABLE tammarpg.shared_event ALTER COLUMN payload SET STORAGE EXTERNAL;
CREATE INDEX shared_closed ON tammarpg.shared_event(closed_at) WHERE closed_at IS NOT NULL;

-- Keep event_id first for the last-subscriber lookup.
CREATE TABLE tammarpg.consumer_delivery (
    event_id uuid NOT NULL,
    group_id bigint NOT NULL,
    scheduled boolean NOT NULL,
    visible_at timestamptz NOT NULL,
    expires_at timestamptz,
    receipt uuid,
    ack_due_at timestamptz,
    attempt integer NOT NULL DEFAULT 0,
    state text NOT NULL DEFAULT 'ready',
    worker text,
    reason text,
    failed_at timestamptz,
    PRIMARY KEY(event_id,group_id),
    CHECK (state IN ('ready','inflight','acked','dead','discarded')),
    CHECK ((state='inflight')=(ack_due_at IS NOT NULL)),
    CHECK (state<>'inflight' OR receipt IS NOT NULL)
) WITH (fillfactor=78);
CREATE INDEX delivery_ready ON tammarpg.consumer_delivery(scheduled,group_id,visible_at)
    WHERE state='ready';
CREATE UNIQUE INDEX delivery_ticket ON tammarpg.consumer_delivery(receipt)
    WHERE receipt IS NOT NULL;
CREATE INDEX delivery_due ON tammarpg.consumer_delivery(ack_due_at)
    WHERE state='inflight';
CREATE INDEX delivery_group_due ON tammarpg.consumer_delivery(group_id,ack_due_at,event_id)
    WHERE state='inflight';
CREATE INDEX delivery_expiry ON tammarpg.consumer_delivery(expires_at)
    WHERE state='ready' AND expires_at IS NOT NULL;
CREATE INDEX delivery_group_expiry ON tammarpg.consumer_delivery(group_id,expires_at,event_id)
    WHERE state='ready' AND expires_at IS NOT NULL;
CREATE INDEX delivery_failures ON tammarpg.consumer_delivery(group_id,failed_at,event_id)
    WHERE state='dead';
CREATE INDEX delivery_finished ON tammarpg.consumer_delivery(event_id)
    WHERE state IN ('acked','discarded');
REVOKE ALL ON tammarpg.consumer_group,tammarpg.consumer_budget,tammarpg.shared_event,tammarpg.consumer_delivery FROM PUBLIC;

CREATE FUNCTION tammarpg._consumer_filters(p_filters text[]) RETURNS text[]
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_filters IS NULL OR array_ndims(p_filters)>1 OR cardinality(p_filters)>256 OR
       EXISTS (SELECT FROM unnest(p_filters) f WHERE f IS NULL OR octet_length(f)>128
         OR (f<>'*' AND f COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*([.][*])?$')) THEN
        RAISE EXCEPTION 'invalid event filter list' USING ERRCODE='22023';
    END IF;
    IF '*'=ANY(p_filters) THEN RETURN ARRAY['*']; END IF;
    RETURN ARRAY(SELECT DISTINCT f COLLATE "C" FROM unnest(p_filters) f ORDER BY 1);
END
$$;

CREATE FUNCTION tammarpg._check_consumer(p_name text,p_ack_timeout interval,p_max_retries integer,
    p_retry_delay interval,p_retry_max interval,p_required boolean) RETURNS void
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_name IS NULL OR octet_length(p_name) NOT BETWEEN 1 AND 128 OR
       p_name COLLATE "C" ~ '^[[:space:]]|[[:space:]]$|[[:cntrl:]]' OR
       p_max_retries IS NULL OR p_max_retries NOT BETWEEN 0 AND 100 OR p_required IS NULL OR
       p_ack_timeout IS NULL OR p_ack_timeout<=interval '0' OR p_ack_timeout>interval '7 days' OR
       p_retry_delay IS NULL OR p_retry_delay<interval '0' OR
       p_retry_max IS NULL OR p_retry_max<p_retry_delay OR p_retry_max>interval '7 days' OR
       EXISTS (SELECT FROM unnest(ARRAY[p_ack_timeout,p_retry_delay,p_retry_max]) v
          WHERE NOT isfinite(v) OR extract(year FROM v)<>0 OR extract(month FROM v)<>0) THEN
        RAISE EXCEPTION 'invalid consumer group, timeout or retry policy' USING ERRCODE='22023';
    END IF;
END
$$;

CREATE FUNCTION tammarpg.create_consumer_group(
    p_lane bigint,p_name text,p_filters text[] DEFAULT ARRAY['*'],
    p_ack_timeout interval DEFAULT '15 minutes',p_max_retries integer DEFAULT 0,
    p_retry_delay interval DEFAULT '1 second',p_retry_max interval DEFAULT '5 minutes',
    p_required boolean DEFAULT false,p_capacity bigint DEFAULT NULL,p_window interval DEFAULT '1 second'
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    secs integer:=tammarpg._group_seconds(p_window,p_capacity);
    patterns text[]:=tammarpg._consumer_filters(p_filters);
    g tammarpg.consumer_group%ROWTYPE;
    id bigint;
BEGIN
    PERFORM tammarpg._check_consumer(p_name,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required);
    PERFORM FROM tammarpg.lane WHERE lane_id=p_lane FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown lane' USING ERRCODE='23503'; END IF;
    SELECT * INTO g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    IF FOUND AND g.provisional THEN
        UPDATE tammarpg.consumer_group SET filters=patterns,ack_timeout=p_ack_timeout,max_retries=p_max_retries,
            retry_delay=p_retry_delay,retry_max=p_retry_max,required=p_required,capacity=p_capacity,
            window_seconds=secs,provisional=false,paused=user_paused OR topic_paused
        WHERE group_id=g.group_id;
        RETURN g.group_id;
    ELSIF FOUND THEN
        IF (g.filters,g.ack_timeout,g.max_retries,g.retry_delay,g.retry_max,g.required,g.capacity,g.window_seconds)
           IS DISTINCT FROM (patterns,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required,p_capacity,secs) THEN
            RAISE EXCEPTION 'consumer group already has another policy' USING ERRCODE='22023';
        END IF;
        RETURN g.group_id;
    END IF;
    INSERT INTO tammarpg.consumer_group(group_id,lane_id,group_name,filters,ack_timeout,max_retries,retry_delay,
        retry_max,required,capacity,window_seconds,topic_paused,paused)
    SELECT tammarpg._group_slot(p_name)|nextval('tammarpg.consumer_group_id'),p_lane,p_name,patterns,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required,
        p_capacity,secs,h,h FROM (SELECT tammarpg._topic_held(p_lane,p_name) AS h) x
    RETURNING group_id INTO id;
    INSERT INTO tammarpg.consumer_budget(group_id) VALUES(id);
    RETURN id;
END
$$;

CREATE FUNCTION tammarpg.set_consumer_filters(p_lane bigint,p_name text,p_filters text[])
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    -- Serialize with publishing. A replay never adds subscriptions.
    PERFORM FROM tammarpg.lane WHERE lane_id=p_lane FOR UPDATE;
    UPDATE tammarpg.consumer_group SET filters=tammarpg._consumer_filters(p_filters)
    WHERE lane_id=p_lane AND group_name=p_name;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023'; END IF;
END
$$;
CREATE FUNCTION tammarpg.set_consumer_rate(p_lane bigint,p_name text,p_capacity bigint,
    p_window interval DEFAULT '1 second') RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; secs integer:=tammarpg._group_seconds(p_window,p_capacity);
    width interval:=make_interval(secs=>secs); t timestamptz;
BEGIN
    SELECT * INTO STRICT g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name FOR UPDATE;
    IF g.capacity IS NOT DISTINCT FROM p_capacity AND g.window_seconds=secs THEN RETURN; END IF;
    t:=clock_timestamp();
    IF g.window_seconds<>secs THEN
        -- Changing the window defers new permits. A cap-only edit preserves spend.
        UPDATE tammarpg.consumer_budget SET hold_until=CASE WHEN window_start IS NOT NULL OR hold_until>t
            THEN greatest(hold_until,date_bin(width,t,'epoch'::timestamptz)+width) END,
            window_start=NULL,used=0 WHERE group_id=g.group_id;
    END IF;
    UPDATE tammarpg.consumer_group SET capacity=p_capacity,window_seconds=secs WHERE group_id=g.group_id;
END
$$;
CREATE FUNCTION tammarpg.pause_consumer_group(p_lane bigint,p_name text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE tammarpg.consumer_group SET user_paused=true,paused=true WHERE lane_id=p_lane AND group_name=p_name;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023'; END IF;
END
$$;
CREATE FUNCTION tammarpg.resume_consumer_group(p_lane bigint,p_name text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE pending boolean;
BEGIN
    UPDATE tammarpg.consumer_group SET user_paused=false,paused=topic_paused OR provisional
    WHERE lane_id=p_lane AND group_name=p_name RETURNING provisional INTO pending;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023'; END IF;
    IF pending THEN
        RAISE EXCEPTION 'consumer group % is not registered on lane %',p_name,p_lane USING ERRCODE='55000';
    END IF;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._consumer_filters(text[]),
    tammarpg._check_consumer(text,interval,integer,interval,interval,boolean),
    tammarpg.create_consumer_group(bigint,text,text[],interval,integer,interval,interval,boolean,bigint,interval),
    tammarpg.set_consumer_filters(bigint,text,text[]),tammarpg.set_consumer_rate(bigint,text,bigint,interval),
    tammarpg.pause_consumer_group(bigint,text),tammarpg.resume_consumer_group(bigint,text) FROM PUBLIC;

-- Topics are ':'-separated lane paths. Patterns are matched only when a topic or
-- subscription is created; publishing and claiming never evaluate one.
CREATE SEQUENCE tammarpg.topic_lane AS bigint
    MINVALUE 4503599627370496 MAXVALUE 9007199254740991 START 4503599627370496;
CREATE TABLE tammarpg.topic (
    lane_id bigint PRIMARY KEY REFERENCES tammarpg.lane,
    path text COLLATE "C" NOT NULL UNIQUE
);
-- One consumer name across every topic its patterns match.
CREATE TABLE tammarpg.subscription (
    group_name text COLLATE "C" PRIMARY KEY,
    patterns text[] COLLATE "C" NOT NULL,
    regexes text[] COLLATE "C" NOT NULL,
    prefixes text[] COLLATE "C" NOT NULL,
    filters text[] COLLATE "C" NOT NULL,
    ack_timeout interval NOT NULL,
    max_retries integer NOT NULL,
    retry_delay interval NOT NULL,
    retry_max interval NOT NULL,
    required boolean NOT NULL,
    capacity bigint,
    window_seconds integer NOT NULL
);
-- Settings inherited by every topic at or below a path prefix.
CREATE TABLE tammarpg.topic_rule (
    prefix text COLLATE "C" PRIMARY KEY,
    weight smallint CHECK (weight BETWEEN 1 AND 1000),
    paused text[] COLLATE "C" NOT NULL DEFAULT ARRAY[]::text[],
    limited boolean NOT NULL DEFAULT false,
    quantum integer CHECK (quantum BETWEEN 1 AND 65536)
);
REVOKE ALL ON tammarpg.topic,tammarpg.subscription,tammarpg.topic_rule FROM PUBLIC;
REVOKE ALL ON SEQUENCE tammarpg.topic_lane FROM PUBLIC;

-- 'A:B:C' yields the root '', A, A:B and A:B:C.
CREATE FUNCTION tammarpg._topic_prefixes(p_path text) RETURNS text[]
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE SET search_path=pg_catalog,pg_temp AS $$
DECLARE keys text[]:=ARRAY['']; pos integer:=0; step integer;
BEGIN
    LOOP
        step:=strpos(substr(p_path,pos+1),':');
        EXIT WHEN step=0;
        pos:=pos+step;
        keys:=array_append(keys,left(p_path,pos-1));
    END LOOP;
    RETURN array_append(keys,p_path);
END
$$;

-- A lane outside the topic tree has no inherited holds.
CREATE FUNCTION tammarpg._topic_held(p_lane bigint,p_name text) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS(SELECT FROM tammarpg.topic t JOIN tammarpg.topic_rule r
        ON r.prefix=ANY(tammarpg._topic_prefixes(t.path))
        WHERE t.lane_id=p_lane AND (r.paused @> ARRAY['*'] OR r.paused @> ARRAY[p_name]))
$$;

-- Missing names get a provisional group, or a full one if a subscription has that name.
-- Only missing names are validated; existing ones already were.
CREATE FUNCTION tammarpg._provision_consumers(p_lane bigint,p_names text[]) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE missing text[];
BEGIN
    IF array_ndims(p_names)<>1 OR cardinality(p_names)>64 OR array_position(p_names,NULL) IS NOT NULL
       OR (SELECT count(DISTINCT n COLLATE "C") FROM unnest(p_names) n)<>cardinality(p_names) THEN
        RAISE EXCEPTION 'expected up to 64 distinct required consumer names' USING ERRCODE='22023';
    END IF;
    missing:=ARRAY(SELECT n FROM unnest(p_names) n WHERE NOT EXISTS(SELECT FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=n) ORDER BY n COLLATE "C");
    IF cardinality(missing)=0 THEN RETURN; END IF;
    IF EXISTS(SELECT FROM unnest(missing) n WHERE octet_length(n) NOT BETWEEN 1 AND 128
        OR n COLLATE "C" ~ '^[[:space:]]|[[:space:]]$|[[:cntrl:]]') THEN
        RAISE EXCEPTION 'invalid required consumer name' USING ERRCODE='22023';
    END IF;
    -- A template supplies the delivery policy, but not its filters: this lane
    -- was outside its patterns, so only explicitly required events arrive.
    WITH ins AS (
        INSERT INTO tammarpg.consumer_group(group_id,lane_id,group_name,filters,ack_timeout,max_retries,retry_delay,
            retry_max,required,capacity,window_seconds,provisional,topic_paused,paused)
        SELECT tammarpg._group_slot(n)|nextval('tammarpg.consumer_group_id'),p_lane,n,ARRAY[]::text[],coalesce(s.ack_timeout,'15 minutes'),coalesce(s.max_retries,0),
            coalesce(s.retry_delay,'1 second'),coalesce(s.retry_max,'5 minutes'),coalesce(s.required,true),
            s.capacity,coalesce(s.window_seconds,1),s.group_name IS NULL,h,h OR s.group_name IS NULL
        FROM unnest(missing) n LEFT JOIN tammarpg.subscription s ON s.group_name=n
        CROSS JOIN LATERAL (SELECT tammarpg._topic_held(p_lane,n) AS h) x
        ORDER BY n COLLATE "C"
        ON CONFLICT (lane_id,group_name) DO NOTHING RETURNING group_id
    ) INSERT INTO tammarpg.consumer_budget(group_id) SELECT group_id FROM ins;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._group_slot(text),tammarpg._topic_prefixes(text),tammarpg._topic_held(bigint,text),
    tammarpg._provision_consumers(bigint,text[]) FROM PUBLIC;

-- A partial claim or ACK expands only the affected subscription.
CREATE SEQUENCE tammarpg.consumer_pack_id AS bigint CACHE 64;
-- Share one immutable ID array across subscribers.
CREATE TABLE tammarpg.shared_pack (
    pack_id bigint PRIMARY KEY,
    event_ids uuid[] NOT NULL CHECK (cardinality(event_ids) BETWEEN 1 AND 1000),
    frame_type text
);
ALTER TABLE tammarpg.shared_pack ALTER COLUMN event_ids SET STORAGE EXTERNAL;
REVOKE ALL ON tammarpg.shared_pack FROM PUBLIC;

-- Advance a bounded scan independently of delivery settlement.
CREATE TABLE tammarpg.shared_pack_sweep (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    after_pack bigint NOT NULL
);
REVOKE ALL ON tammarpg.shared_pack_sweep FROM PUBLIC;

-- Compressed bodies live here only. Count open events, not subscriptions.
CREATE TABLE tammarpg.shared_frame (
    frame_id bigint PRIMARY KEY,
    data bytea NOT NULL,
    remaining smallint NOT NULL CHECK (remaining BETWEEN 1 AND 64),
    removed bigint NOT NULL DEFAULT 0,
    pending boolean NOT NULL DEFAULT false
);
ALTER TABLE tammarpg.shared_frame ALTER COLUMN data SET STORAGE EXTERNAL;
CREATE INDEX shared_frame_pending ON tammarpg.shared_frame(frame_id) WHERE pending;
REVOKE ALL ON tammarpg.shared_frame FROM PUBLIC;

-- The plain-row API must roll back any claim that needs a compressed frame.
CREATE FUNCTION tammarpg._wire_required() RETURNS bytea
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RAISE EXCEPTION 'compressed frame requires a wire-capable queue reader' USING ERRCODE='0A000';
END
$$;
REVOKE ALL ON FUNCTION tammarpg._wire_required() FROM PUBLIC;

-- A frame that closes in one step needs only one retention deadline.
-- Its UUIDs stay in shared_event for duplicate detection until this entry expires.
CREATE TABLE tammarpg.closed_frame (
    frame_id bigint PRIMARY KEY,
    closed_at timestamptz NOT NULL,
    event_ids uuid[] NOT NULL CHECK (cardinality(event_ids) BETWEEN 2 AND 64)
);
CREATE INDEX closed_frame_deadline ON tammarpg.closed_frame(closed_at);
REVOKE ALL ON tammarpg.closed_frame FROM PUBLIC;

CREATE TABLE tammarpg.consumer_pack (
    pack_id bigint NOT NULL,
    group_id bigint NOT NULL,
    scheduled boolean NOT NULL,
    visible_at timestamptz NOT NULL,
    expires_at timestamptz,
    state text NOT NULL DEFAULT 'ready' CHECK (state IN ('ready','inflight','acked','discarded')),
    ticket text COLLATE "C",
    worker text,
    ack_due_at timestamptz,
    item_count smallint NOT NULL CHECK (item_count BETWEEN 1 AND 1000),
    min_event_id uuid NOT NULL,
    batchable boolean NOT NULL DEFAULT false,
    PRIMARY KEY(pack_id,group_id),
    CHECK ((state='inflight')=(ack_due_at IS NOT NULL))
) WITH (fillfactor=80);
CREATE INDEX consumer_pack_ready ON tammarpg.consumer_pack(scheduled,group_id,visible_at)
    WHERE state='ready';
CREATE UNIQUE INDEX consumer_pack_receipt ON tammarpg.consumer_pack(ticket) WHERE ticket IS NOT NULL;
CREATE INDEX consumer_pack_timeout ON tammarpg.consumer_pack(ack_due_at) WHERE state='inflight';
CREATE INDEX consumer_pack_group_timeout ON tammarpg.consumer_pack(group_id,ack_due_at,min_event_id)
    WHERE state='inflight';
CREATE INDEX consumer_pack_expiry ON tammarpg.consumer_pack(expires_at)
    WHERE state='ready' AND expires_at IS NOT NULL;
CREATE INDEX consumer_pack_group_expiry ON tammarpg.consumer_pack(group_id,expires_at,min_event_id)
    WHERE state='ready' AND expires_at IS NOT NULL;
CREATE INDEX consumer_pack_closed ON tammarpg.consumer_pack(pack_id)
    WHERE state IN ('acked','discarded');
REVOKE ALL ON tammarpg.consumer_pack FROM PUBLIC;
REVOKE ALL ON SEQUENCE tammarpg.consumer_pack_id FROM PUBLIC;

-- UUIDv8 receipts share a random claim prefix and use a 12-bit member index.
CREATE FUNCTION tammarpg._item_ticket(prefix text,i integer) RETURNS uuid
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT (prefix||pg_catalog.lpad(pg_catalog.to_hex(i),3,'0'))::uuid
$$;
CREATE FUNCTION tammarpg._expand_delivery(p_group bigint,p_pack bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE b tammarpg.consumer_pack%ROWTYPE; ids uuid[];
BEGIN
    DELETE FROM tammarpg.consumer_pack WHERE group_id=p_group AND pack_id=p_pack
        AND state IN ('ready','inflight','acked') RETURNING * INTO b;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT s.event_ids INTO STRICT ids FROM tammarpg.shared_pack s WHERE s.pack_id=p_pack;
    DELETE FROM tammarpg.shared_pack s WHERE s.pack_id=p_pack
       AND NOT EXISTS (SELECT FROM tammarpg.consumer_pack c WHERE c.pack_id=p_pack);
    INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at,state,receipt,worker,ack_due_at,attempt)
    SELECT x.id,p_group,b.scheduled,b.visible_at,b.expires_at,b.state,
           tammarpg._item_ticket(b.ticket,x.i::integer),b.worker,b.ack_due_at,
           CASE WHEN b.state IN ('inflight','acked') THEN 1 ELSE 0 END
    FROM unnest(ids) WITH ORDINALITY x(id,i);
END
$$;

-- An ACK replay counts valid members once without rebuilding settled rows.
CREATE FUNCTION tammarpg._resolve_tickets(p_group bigint,p_receipts uuid[],p_ack boolean) RETURNS integer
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
        SELECT c.pack_id,c.ack_due_at,c.state,c.item_count,r.members FROM tammarpg.consumer_pack c
        JOIN requested r ON r.ticket=c.ticket AND r.members[1]<=lpad(to_hex(c.item_count::integer),3,'0')
        WHERE c.group_id=p_group AND ((p_ack AND c.state='acked') OR
            (c.state='inflight' AND c.ack_due_at>clock_timestamp()))
        ORDER BY c.pack_id FOR UPDATE OF c
    LOOP
        IF b.state='acked' THEN
            n:=n+(SELECT count(*) FROM unnest(b.members) m
                  WHERE m COLLATE "C"<=lpad(to_hex(b.item_count::integer),3,'0'));
        ELSIF b.ack_due_at>clock_timestamp() THEN
            PERFORM tammarpg._expand_delivery(p_group,b.pack_id);
        END IF;
    END LOOP;
    RETURN n;
END
$$;

CREATE FUNCTION tammarpg._expand_tickets(p_group bigint,p_receipts uuid[]) RETURNS void
LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._resolve_tickets(p_group,p_receipts,false)
$$;

CREATE FUNCTION tammarpg._expand_overdue(p_group bigint,p_limit integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE r record; n integer:=0; cutoff timestamptz:=clock_timestamp();
BEGIN
    -- The two modes use different leading keys, even in a cached plan.
    FOR r IN
        WITH global_due AS (
         SELECT b.group_id,b.pack_id,b.item_count AS items FROM tammarpg.consumer_pack b
         WHERE p_group IS NULL AND b.state='inflight' AND b.ack_due_at<=cutoff
         ORDER BY b.ack_due_at LIMIT p_limit FOR UPDATE SKIP LOCKED
        ), group_due AS (
         SELECT b.group_id,b.pack_id,b.item_count AS items FROM tammarpg.consumer_pack b
         WHERE p_group IS NOT NULL AND b.group_id=p_group AND b.state='inflight'
           AND (b.group_id,b.ack_due_at)<=(p_group,cutoff)
         ORDER BY b.ack_due_at LIMIT p_limit FOR UPDATE SKIP LOCKED
        )
        SELECT * FROM global_due
        UNION ALL
        SELECT * FROM group_due
    LOOP
        PERFORM tammarpg._expand_delivery(r.group_id,r.pack_id);
        n:=n+r.items;
        EXIT WHEN n>=p_limit;
    END LOOP;
    RETURN n;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._item_ticket(text,integer),tammarpg._expand_delivery(bigint,bigint),
    tammarpg._expand_tickets(bigint,uuid[]),tammarpg._resolve_tickets(bigint,uuid[],boolean),
    tammarpg._expand_overdue(bigint,integer) FROM PUBLIC;
