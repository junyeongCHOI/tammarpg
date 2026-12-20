-- Lock order: topic tree (1634828657,11), group admin (1634828657,7), then lanes by ID.
-- Topic creation takes the tree lock shared; rule and subscription changes see a stable tree.

CREATE FUNCTION tammarpg._topic_path(p_path text,p_root boolean DEFAULT false) RETURNS text
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_path IS NULL OR NOT ((p_root AND p_path='') OR (octet_length(p_path) BETWEEN 1 AND 1024
       AND p_path COLLATE "C" ~ '^[^:*[:space:][:cntrl:]]+(:[^:*[:space:][:cntrl:]]+)*$')) THEN
        RAISE EXCEPTION 'expected a topic path of nonempty ":"-separated segments, 1..1024 bytes, without "*", spaces or controls'
            USING ERRCODE='22023';
    END IF;
    RETURN p_path;
END
$$;

-- Each limited prefix owns one shared quota group, keyed by its path.
CREATE FUNCTION tammarpg._topic_key(p_prefix text) RETURNS text
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM tammarpg._topic_path(p_prefix,true);
    IF octet_length(p_prefix)>250 THEN
        RAISE EXCEPTION 'a limited topic prefix must not exceed 250 bytes' USING ERRCODE='22023';
    END IF;
    RETURN 'topic:'||p_prefix;
END
$$;

-- '' is the root and yields every topic.
CREATE FUNCTION tammarpg._topic_tree(p_prefix text) RETURNS TABLE(lane_id bigint,path text)
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_prefix='' THEN
        RETURN QUERY SELECT t.lane_id,t.path FROM tammarpg.topic t;
    ELSE
        RETURN QUERY SELECT t.lane_id,t.path FROM tammarpg.topic t WHERE t.path=p_prefix
            UNION ALL SELECT t.lane_id,t.path FROM tammarpg.topic t
            WHERE t.path>=p_prefix||':' AND t.path<p_prefix||';';
    END IF;
END
$$;

-- Literal prefix of every match of an anchored regex, or '', so topic creation can skip
-- unrelated paths and subscriptions can scan an index range. Stops at the first metacharacter,
-- drops a character a quantifier makes optional, and is '' under a top-level alternation.
CREATE FUNCTION tammarpg._regex_prefix(p_regex text) RETURNS text
LANGUAGE plpgsql IMMUTABLE STRICT SET search_path=pg_catalog,pg_temp AS $$
DECLARE run text; c text; i integer:=2; n integer:=length(p_regex); depth integer:=0; k integer;
BEGIN
    IF left(p_regex,1)<>'^' THEN RETURN ''; END IF;
    WHILE i<=n LOOP
        c:=substr(p_regex,i,1);
        IF c='\' THEN
            i:=i+2;
        ELSIF c='[' THEN
            -- A leading ']' is literal, \ escapes, and [:x:], [.x.] and [=x=] nest.
            i:=i+1;
            IF substr(p_regex,i,1)='^' THEN i:=i+1; END IF;
            IF substr(p_regex,i,1)=']' THEN i:=i+1; END IF;
            LOOP
                IF i>n THEN RETURN ''; END IF;
                c:=substr(p_regex,i,1);
                EXIT WHEN c=']';
                IF c='\' THEN
                    i:=i+2;
                ELSIF c='[' AND substr(p_regex,i+1,1) IN (':','.','=') THEN
                    k:=strpos(substr(p_regex,i+2),substr(p_regex,i+1,1)||']');
                    IF k=0 THEN RETURN ''; END IF;
                    i:=i+k+3;
                ELSE
                    i:=i+1;
                END IF;
            END LOOP;
            i:=i+1;
        ELSE
            IF c='(' THEN depth:=depth+1;
            ELSIF c=')' THEN depth:=depth-1;
            ELSIF c='|' AND depth<=0 THEN RETURN '';
            END IF;
            i:=i+1;
        END IF;
    END LOOP;
    run:=coalesce(substring(p_regex FROM '^\^([^][\\.^$|()*+?{}]*)'),'');
    IF substr(p_regex,length(run)+2,1) IN ('*','+','?','{') THEN run:=left(run,-1); END IF;
    RETURN run;
END
$$;

-- Glob: '*' is one segment, '**' any number (at least one when alone), and '*' inside
-- a segment matches within it. '~' introduces a raw regex.
CREATE FUNCTION tammarpg._topic_pattern(p_pattern text,OUT regex text,OUT prefix text)
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
DECLARE segs text[]; seg text; n integer; out text:='^'; literal boolean:=true; joined boolean:=false;
BEGIN
    IF p_pattern IS NULL OR octet_length(p_pattern) NOT BETWEEN 1 AND 1024 OR p_pattern COLLATE "C" ~ '[[:cntrl:]]' THEN
        RAISE EXCEPTION 'invalid topic pattern' USING ERRCODE='22023';
    END IF;
    prefix:='';
    IF left(p_pattern,1)='~' THEN
        regex:=substr(p_pattern,2);
        PERFORM ''~regex;
        prefix:=tammarpg._regex_prefix(regex);
        RETURN;
    END IF;
    segs:=string_to_array(p_pattern,':');
    n:=cardinality(segs);
    FOR i IN 1..n LOOP
        seg:=segs[i];
        IF seg='' OR seg COLLATE "C" ~ '[[:space:]]' OR (strpos(seg,'**')>0 AND seg<>'**')
           OR (seg='**' AND i>1 AND segs[i-1]='**') THEN
            RAISE EXCEPTION 'invalid topic pattern %',p_pattern USING ERRCODE='22023';
        END IF;
        IF seg='**' THEN
            -- It may match zero segments, so the parent itself stays in range.
            IF literal THEN prefix:=rtrim(prefix,':'); END IF;
            literal:=false;
            IF n=1 THEN out:=out||'[^:]+(?::[^:]+)*';
            ELSIF i=1 THEN out:=out||'(?:[^:]+:)*';
            ELSE out:=out||'(?::[^:]+)*';
            END IF;
            CONTINUE;
        END IF;
        -- A leading '**' already ends with the separator.
        IF joined THEN out:=out||':'; END IF;
        joined:=true;
        out:=out||CASE WHEN seg='*' THEN '[^:]+'
            ELSE replace(regexp_replace(seg,'([.^$|()\[\]{}+?\\])','\\\1','g'),'*','[^:]*') END;
        IF literal THEN
            IF strpos(seg,'*')>0 THEN
                prefix:=prefix||left(seg,strpos(seg,'*')-1);
                literal:=false;
            ELSE
                prefix:=prefix||seg||CASE WHEN i<n THEN ':' ELSE '' END;
            END IF;
        END IF;
    END LOOP;
    regex:=out||'$';
END
$$;

-- The publish hot path never calls this once a path is cached by the client.
CREATE FUNCTION tammarpg.ensure_topic(p_path text) RETURNS bigint
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE id bigint; ancestors text[]; keys text[]; w smallint;
BEGIN
    SELECT t.lane_id INTO id FROM tammarpg.topic t WHERE t.path=p_path;
    IF FOUND THEN RETURN id; END IF;
    PERFORM tammarpg._topic_path(p_path);
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'topic creation requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    PERFORM pg_advisory_xact_lock_shared(1634828657,11);
    PERFORM pg_advisory_xact_lock(1634828658,hashtext(p_path));
    SELECT t.lane_id INTO id FROM tammarpg.topic t WHERE t.path=p_path;
    IF FOUND THEN RETURN id; END IF;
    ancestors:=tammarpg._topic_prefixes(p_path);
    SELECT array_agg('topic:'||r.prefix ORDER BY 'topic:'||r.prefix COLLATE "C") FILTER (WHERE r.limited),
           (array_agg(r.weight ORDER BY length(r.prefix) DESC) FILTER (WHERE r.weight IS NOT NULL))[1]
    INTO keys,w FROM tammarpg.topic_rule r WHERE r.prefix=ANY(ancestors);
    LOOP
        id:=nextval('tammarpg.topic_lane');
        INSERT INTO tammarpg.lane(lane_id,quota_keys,weight) VALUES(id,coalesce(keys,ARRAY[]::text[]),coalesce(w,1))
            ON CONFLICT (lane_id) DO NOTHING;
        EXIT WHEN FOUND;
    END LOOP;
    INSERT INTO tammarpg.topic(lane_id,path) VALUES(id,p_path);
    WITH ins AS (
        INSERT INTO tammarpg.consumer_group(group_id,lane_id,group_name,filters,ack_timeout,max_retries,retry_delay,
            retry_max,required,capacity,window_seconds,topic_paused,paused)
        SELECT tammarpg._group_slot(s.group_name)|nextval('tammarpg.consumer_group_id'),id,s.group_name,s.filters,s.ack_timeout,s.max_retries,s.retry_delay,s.retry_max,s.required,
            s.capacity,s.window_seconds,h,h FROM tammarpg.subscription s
        CROSS JOIN LATERAL (SELECT EXISTS(SELECT FROM tammarpg.topic_rule r WHERE r.prefix=ANY(ancestors)
            AND (r.paused @> ARRAY['*'] OR r.paused @> ARRAY[s.group_name::text])) AS h) x
        WHERE EXISTS(SELECT FROM unnest(s.prefixes,s.regexes) m(prefix,regex)
            WHERE starts_with(p_path,m.prefix) AND p_path ~ m.regex)
        ORDER BY s.group_name
        RETURNING group_id
    ) INSERT INTO tammarpg.consumer_budget(group_id) SELECT group_id FROM ins;
    RETURN id;
END
$$;

CREATE FUNCTION tammarpg.topic_lanes(p_prefix text DEFAULT '',p_after text DEFAULT NULL,p_limit integer DEFAULT 1000)
RETURNS TABLE(lane_id bigint,path text)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM tammarpg._topic_path(p_prefix,true);
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN RAISE invalid_parameter_value; END IF;
    IF p_prefix='' THEN
        RETURN QUERY SELECT t.lane_id,t.path FROM tammarpg.topic t
            WHERE p_after IS NULL OR t.path>p_after ORDER BY t.path LIMIT p_limit;
    ELSE
        RETURN QUERY SELECT x.lane_id,x.path FROM (
            SELECT t.lane_id,t.path FROM tammarpg.topic t WHERE t.path=p_prefix AND p_after IS NULL
            UNION ALL
            (SELECT t.lane_id,t.path FROM tammarpg.topic t
             WHERE t.path>=p_prefix||':' AND t.path<p_prefix||';' AND (p_after IS NULL OR t.path>p_after)
             ORDER BY t.path LIMIT p_limit)
        ) x ORDER BY x.path LIMIT p_limit;
    END IF;
END
$$;

-- Bulk version of attach_group/detach_group with the same canonical key order.
CREATE FUNCTION tammarpg._topic_attach(p_key text,p_lanes bigint[],p_attach boolean) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE todo bigint[];
BEGIN
    PERFORM tammarpg._group_admin();
    todo:=ARRAY(SELECT l.lane_id FROM tammarpg.lane l WHERE l.lane_id=ANY(p_lanes)
        AND (l.quota_keys @> ARRAY[p_key])<>p_attach ORDER BY l.lane_id FOR UPDATE);
    IF cardinality(todo)=0 THEN RETURN; END IF;
    PERFORM tammarpg._settle_groups(todo);
    UPDATE tammarpg.lane l SET quota_keys=
        ARRAY(SELECT k FROM unnest(l.quota_keys) k WHERE NOT EXISTS(SELECT FROM tammarpg.quota q
              WHERE q.quota_key=k AND q.group_state IS NOT NULL))
        ||ARRAY(SELECT k FROM unnest(CASE WHEN p_attach THEN array_append(l.quota_keys,p_key)
                                     ELSE array_remove(l.quota_keys,p_key) END) k
              WHERE EXISTS(SELECT FROM tammarpg.quota q WHERE q.quota_key=k AND q.group_state IS NOT NULL)
              ORDER BY k COLLATE "C")
    WHERE l.lane_id=ANY(todo);
END
$$;

-- Claims per window, summed over every topic and consumer below the prefix. p_quantum
-- spreads the counter over 16 prepaid shards so a busy prefix does not serialize on one row.
CREATE FUNCTION tammarpg.set_topic_limit(p_prefix text,p_capacity bigint,p_window interval DEFAULT '1 second',
    p_quantum integer DEFAULT NULL) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE key text:=tammarpg._topic_key(p_prefix);
BEGIN
    IF p_capacity IS NULL OR (p_quantum IS NOT NULL AND p_quantum NOT BETWEEN 1 AND 65536) THEN
        RAISE EXCEPTION 'expected a capacity and an optional quantum of 1..65536; clear_topic_limit removes a limit'
            USING ERRCODE='22023';
    END IF;
    PERFORM pg_advisory_xact_lock(1634828657,11);
    IF EXISTS(SELECT FROM tammarpg.quota WHERE quota_key=key AND group_state IS NOT NULL) THEN
        PERFORM tammarpg.set_group_rate(key,p_capacity,p_window);
    ELSE
        PERFORM tammarpg.create_group(key,p_capacity,p_window);
    END IF;
    IF (SELECT quantum FROM tammarpg.topic_rule WHERE prefix=p_prefix AND limited) IS DISTINCT FROM p_quantum THEN
        PERFORM tammarpg.configure_group_scale(key,coalesce(p_quantum,0));
    END IF;
    INSERT INTO tammarpg.topic_rule AS t(prefix,limited,quantum) VALUES(p_prefix,true,p_quantum)
        ON CONFLICT(prefix) DO UPDATE SET limited=true,quantum=excluded.quantum;
    PERFORM tammarpg._topic_attach(key,ARRAY(SELECT x.lane_id FROM tammarpg._topic_tree(p_prefix) x),true);
END
$$;

CREATE FUNCTION tammarpg.clear_topic_limit(p_prefix text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE key text:=tammarpg._topic_key(p_prefix);
BEGIN
    PERFORM pg_advisory_xact_lock(1634828657,11);
    UPDATE tammarpg.topic_rule SET limited=false,quantum=NULL WHERE prefix=p_prefix AND limited;
    IF NOT FOUND THEN RETURN; END IF;
    PERFORM tammarpg._topic_attach(key,ARRAY(SELECT l.lane_id FROM tammarpg.lane l
        WHERE l.quota_keys @> ARRAY[key]),false);
    -- Refunds prepaid shards. The idle group stays registered for reuse.
    PERFORM tammarpg.configure_group_scale(key,0);
    DELETE FROM tammarpg.topic_rule WHERE prefix=p_prefix AND NOT limited AND weight IS NULL
        AND paused=ARRAY[]::text[];
END
$$;

-- Holds a consumer (all when p_name is NULL) on every topic at or below the prefix,
-- including later ones. Publishing continues.
CREATE FUNCTION tammarpg.pause_topic(p_prefix text,p_name text DEFAULT NULL) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM tammarpg._topic_path(p_prefix,true);
    IF p_name IS NOT NULL THEN
        PERFORM tammarpg._check_consumer(p_name,'1 second',0,'0','0',false);
    END IF;
    PERFORM pg_advisory_xact_lock(1634828657,11);
    INSERT INTO tammarpg.topic_rule AS r(prefix,paused) VALUES(p_prefix,ARRAY[coalesce(p_name,'*')])
        ON CONFLICT(prefix) DO UPDATE SET paused=ARRAY(SELECT DISTINCT x FROM unnest(r.paused||excluded.paused) x ORDER BY 1);
    -- Probe each lane's groups by index: stale stats on topic_paused could make a
    -- filtering join scan the whole tree once per group.
    UPDATE tammarpg.consumer_group g SET topic_paused=true,paused=true
    FROM tammarpg._topic_tree(p_prefix) x CROSS JOIN LATERAL (
        SELECT c.group_id FROM tammarpg.consumer_group c
        WHERE c.lane_id=x.lane_id AND (p_name IS NULL OR c.group_name=p_name) AND NOT c.topic_paused OFFSET 0
    ) c
    WHERE g.group_id=c.group_id;
END
$$;

-- With p_name NULL, clears every hold set on this exact prefix. A hold set on
-- an ancestor still applies.
CREATE FUNCTION tammarpg.resume_topic(p_prefix text,p_name text DEFAULT NULL) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM tammarpg._topic_path(p_prefix,true);
    PERFORM pg_advisory_xact_lock(1634828657,11);
    UPDATE tammarpg.topic_rule SET paused=CASE WHEN p_name IS NULL THEN ARRAY[]::text[]
        ELSE array_remove(paused,p_name) END WHERE prefix=p_prefix;
    -- Same walk as pause_topic. Holds that remain are read once per lane.
    UPDATE tammarpg.consumer_group g SET topic_paused=false,paused=g.user_paused OR g.provisional
    FROM tammarpg._topic_tree(p_prefix) x
    CROSS JOIN LATERAL (SELECT coalesce(array_agg(n),'{}') AS held FROM tammarpg.topic_rule r,unnest(r.paused) n
        WHERE r.prefix=ANY(tammarpg._topic_prefixes(x.path))) h
    CROSS JOIN LATERAL (
        SELECT c.group_id FROM tammarpg.consumer_group c
        WHERE c.lane_id=x.lane_id AND c.topic_paused AND (p_name IS NULL OR c.group_name=p_name)
          AND NOT h.held @> ARRAY[c.group_name::text] OFFSET 0
    ) c
    WHERE g.group_id=c.group_id AND NOT h.held @> ARRAY['*'];
    DELETE FROM tammarpg.topic_rule WHERE prefix=p_prefix AND NOT limited AND weight IS NULL
        AND paused=ARRAY[]::text[];
END
$$;

-- The nearest weighted ancestor wins. NULL removes this prefix's weight.
CREATE FUNCTION tammarpg.set_topic_weight(p_prefix text,p_weight integer) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM tammarpg._topic_path(p_prefix,true);
    IF p_weight NOT BETWEEN 1 AND 1000 THEN RAISE EXCEPTION 'expected a weight of 1..1000' USING ERRCODE='22023'; END IF;
    PERFORM pg_advisory_xact_lock(1634828657,11);
    INSERT INTO tammarpg.topic_rule AS r(prefix,weight) VALUES(p_prefix,p_weight)
        ON CONFLICT(prefix) DO UPDATE SET weight=excluded.weight;
    UPDATE tammarpg.lane l SET weight=w.weight FROM (
        SELECT x.lane_id,coalesce((SELECT r.weight FROM tammarpg.topic_rule r
            WHERE r.prefix=ANY(tammarpg._topic_prefixes(x.path)) AND r.weight IS NOT NULL
            ORDER BY length(r.prefix) DESC LIMIT 1),1) AS weight
        FROM tammarpg._topic_tree(p_prefix) x
    ) w WHERE l.lane_id=w.lane_id AND l.weight<>w.weight;
    DELETE FROM tammarpg.topic_rule WHERE prefix=p_prefix AND NOT limited AND weight IS NULL
        AND paused=ARRAY[]::text[];
END
$$;

CREATE FUNCTION tammarpg.set_lane_weight(p_lane bigint,p_weight integer) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_weight IS NULL OR p_weight NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'expected a weight of 1..1000' USING ERRCODE='22023';
    END IF;
    UPDATE tammarpg.lane SET weight=p_weight WHERE lane_id=p_lane AND weight<>p_weight;
    IF NOT FOUND AND NOT EXISTS(SELECT FROM tammarpg.lane WHERE lane_id=p_lane) THEN
        RAISE EXCEPTION 'unknown lane' USING ERRCODE='23503';
    END IF;
END
$$;

-- One consumer name and policy on every topic its patterns match, now or later.
-- Idempotent; returns the number of topics newly subscribed.
CREATE FUNCTION tammarpg.create_subscription(p_name text,p_patterns text[],p_filters text[] DEFAULT ARRAY['*'],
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

-- Existing consumer groups stay. drop_consumer_group removes them per lane.
CREATE FUNCTION tammarpg.drop_subscription(p_name text) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(1634828657,11);
    DELETE FROM tammarpg.subscription WHERE group_name=p_name;
    RETURN FOUND;
END
$$;

REVOKE ALL ON FUNCTION tammarpg._topic_path(text,boolean),tammarpg._topic_key(text),tammarpg._topic_tree(text),
    tammarpg._regex_prefix(text),
    tammarpg._topic_pattern(text),tammarpg.ensure_topic(text),tammarpg.topic_lanes(text,text,integer),
    tammarpg._topic_attach(text,bigint[],boolean),
    tammarpg.set_topic_limit(text,bigint,interval,integer),tammarpg.clear_topic_limit(text),
    tammarpg.pause_topic(text,text),tammarpg.resume_topic(text,text),
    tammarpg.set_topic_weight(text,integer),tammarpg.set_lane_weight(bigint,integer),
    tammarpg.create_subscription(text,text[],text[],interval,integer,interval,interval,boolean,bigint,interval),
    tammarpg.drop_subscription(text) FROM PUBLIC;
