-- Delivery policies. A NULL p_max_retries retries without limit.
CREATE OR REPLACE FUNCTION tammarpg._check_consumer(p_name text,p_ack_timeout interval,p_max_retries integer,
    p_retry_delay interval,p_retry_max interval,p_required boolean) RETURNS void
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_name IS NULL OR octet_length(p_name) NOT BETWEEN 1 AND 128 OR
       p_name COLLATE "C" ~ '^[[:space:]]|[[:space:]]$|[[:cntrl:]]' OR
       p_max_retries NOT BETWEEN 0 AND 100 OR p_required IS NULL OR
       p_ack_timeout IS NULL OR p_ack_timeout<=interval '0' OR p_ack_timeout>interval '7 days' OR
       p_retry_delay IS NULL OR p_retry_delay<interval '0' OR
       p_retry_max IS NULL OR p_retry_max<p_retry_delay OR p_retry_max>interval '7 days' OR
       EXISTS (SELECT FROM unnest(ARRAY[p_ack_timeout,p_retry_delay,p_retry_max]) v
          WHERE NOT isfinite(v) OR extract(year FROM v)<>0 OR extract(month FROM v)<>0) THEN
        RAISE EXCEPTION 'invalid consumer group, timeout or retry policy' USING ERRCODE='22023';
    END IF;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.create_consumer_group(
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
    p_max_retries:=coalesce(p_max_retries,2147483647);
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

-- One consumer name and policy on every topic its patterns match, now or later.
-- Idempotent; returns the number of topics newly subscribed.
CREATE OR REPLACE FUNCTION tammarpg.create_subscription(p_name text,p_patterns text[],p_filters text[] DEFAULT ARRAY['*'],
    p_ack_timeout interval DEFAULT '15 minutes',p_max_retries integer DEFAULT 0,
    p_retry_delay interval DEFAULT '1 second',p_retry_max interval DEFAULT '5 minutes',
    p_required boolean DEFAULT false,p_capacity bigint DEFAULT NULL,p_window interval DEFAULT '1 second')
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    secs integer:=tammarpg._group_seconds(p_window,p_capacity);
    kinds text[]:=tammarpg._consumer_filters(p_filters);
    pats text[]; res text[]; pres text[];
    old tammarpg.subscription%ROWTYPE;
    ids bigint[]:=ARRAY[]::bigint[];
    part bigint[];
    n integer;
    m integer;
BEGIN
    PERFORM tammarpg._check_consumer(p_name,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required);
    p_max_retries:=coalesce(p_max_retries,2147483647);
    IF p_patterns IS NULL OR array_ndims(p_patterns)<>1 OR cardinality(p_patterns) NOT BETWEEN 1 AND 64 THEN
        RAISE EXCEPTION 'expected 1..64 topic patterns' USING ERRCODE='22023';
    END IF;
    pats:=ARRAY(SELECT DISTINCT p COLLATE "C" FROM unnest(p_patterns) p ORDER BY 1);
    SELECT array_agg(c.regex ORDER BY p.ord),array_agg(c.prefix ORDER BY p.ord) INTO res,pres
    FROM unnest(pats) WITH ORDINALITY p(pattern,ord) CROSS JOIN LATERAL tammarpg._topic_pattern(p.pattern) c;
    PERFORM pg_advisory_xact_lock(1634828657,11);
    SELECT * INTO old FROM tammarpg.subscription WHERE group_name=p_name;
    IF FOUND THEN
        IF (old.patterns,old.filters,old.ack_timeout,old.max_retries,old.retry_delay,old.retry_max,old.required,
            old.capacity,old.window_seconds) IS DISTINCT FROM
           (pats,kinds,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required,p_capacity,secs) THEN
            RAISE EXCEPTION 'subscription % already has another definition',p_name USING ERRCODE='22023';
        END IF;
        RETURN 0;
    END IF;
    INSERT INTO tammarpg.subscription VALUES(p_name,pats,res,pres,kinds,p_ack_timeout,p_max_retries,
        p_retry_delay,p_retry_max,p_required,p_capacity,secs);
    -- A literal LIKE prefix gives each pattern an index range scan.
    FOR i IN 1..cardinality(res) LOOP
        EXECUTE format('SELECT array_agg(lane_id) FROM tammarpg.topic WHERE path LIKE %L AND path ~ %L',
            replace(replace(replace(pres[i],'\','\\'),'%','\%'),'_','\_')||'%',res[i]) INTO part;
        ids:=ids||coalesce(part,ARRAY[]::bigint[]);
    END LOOP;
    ids:=ARRAY(SELECT DISTINCT x FROM unnest(ids) x ORDER BY 1);
    IF cardinality(ids)=0 THEN RETURN 0; END IF;
    -- Fence publishers exactly as create_consumer_group does.
    PERFORM FROM tammarpg.lane WHERE lane_id=ANY(ids) ORDER BY lane_id FOR UPDATE;
    IF EXISTS(SELECT FROM tammarpg.consumer_group g WHERE g.lane_id=ANY(ids) AND g.group_name=p_name
        AND NOT g.provisional AND (g.filters,g.ack_timeout,g.max_retries,g.retry_delay,g.retry_max,g.required,
            g.capacity,g.window_seconds) IS DISTINCT FROM
           (kinds,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required,p_capacity,secs)) THEN
        RAISE EXCEPTION 'consumer group % already has another policy on a matching topic',p_name USING ERRCODE='22023';
    END IF;
    UPDATE tammarpg.consumer_group SET filters=kinds,ack_timeout=p_ack_timeout,max_retries=p_max_retries,
        retry_delay=p_retry_delay,retry_max=p_retry_max,required=p_required,capacity=p_capacity,
        window_seconds=secs,provisional=false,paused=user_paused OR topic_paused
    WHERE lane_id=ANY(ids) AND group_name=p_name AND provisional;
    GET DIAGNOSTICS m=ROW_COUNT;
    WITH ins AS (
        INSERT INTO tammarpg.consumer_group(group_id,lane_id,group_name,filters,ack_timeout,max_retries,retry_delay,
            retry_max,required,capacity,window_seconds,topic_paused,paused)
        SELECT tammarpg._group_slot(p_name)|nextval('tammarpg.consumer_group_id'),t.lane_id,p_name,kinds,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required,
            p_capacity,secs,h,h FROM tammarpg.topic t
        CROSS JOIN LATERAL (SELECT EXISTS(SELECT FROM tammarpg.topic_rule r
            WHERE r.prefix=ANY(tammarpg._topic_prefixes(t.path))
              AND (r.paused @> ARRAY['*'] OR r.paused @> ARRAY[p_name])) AS h) x
        WHERE t.lane_id=ANY(ids) ORDER BY t.lane_id
        ON CONFLICT (lane_id,group_name) DO NOTHING RETURNING group_id
    ), budgets AS (
        INSERT INTO tammarpg.consumer_budget(group_id) SELECT group_id FROM ins RETURNING 1
    ) SELECT count(*) INTO n FROM budgets;
    RETURN n+m;
END
$$;

REVOKE ALL ON FUNCTION tammarpg._check_consumer(text,interval,integer,interval,interval,boolean),
    tammarpg.create_consumer_group(bigint,text,text[],interval,integer,interval,interval,boolean,bigint,interval),
    tammarpg.create_subscription(text,text[],text[],interval,integer,interval,interval,boolean,bigint,interval) FROM PUBLIC;
