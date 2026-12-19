-- Dropping marks queued work 'discarded'. Maintenance already deletes settled
-- rows and releases payloads, so no second cleanup path exists. Each call
-- changes at most p_limit rows (a pack row stands for up to 1000 events) and
-- returns the number of events it dropped. Call again until it returns 0.

-- Packs, then split items. SKIP LOCKED leaves rows a worker holds right now.
-- p_types holds LIKE patterns from _drop_types.
CREATE FUNCTION tammarpg._drop_group_events(p_group bigint,p_types text[],p_limit integer)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE dropped integer; rows integer; items integer;
BEGIN
    WITH picked AS MATERIALIZED (
        SELECT c.ctid AS pos FROM tammarpg.consumer_pack c
        WHERE c.scheduled=ANY('{f,t}'::boolean[]) AND c.group_id=p_group AND c.state='ready'
          AND (p_types IS NULL OR EXISTS(SELECT FROM tammarpg.shared_event e WHERE e.event_id=c.min_event_id
               AND e.event_type LIKE ANY(p_types)))
        LIMIT p_limit FOR UPDATE OF c SKIP LOCKED
    ), changed AS (
        UPDATE tammarpg.consumer_pack c SET state='discarded' FROM picked p WHERE c.ctid=p.pos
        RETURNING c.item_count
    ) SELECT count(*),coalesce(sum(item_count),0) INTO rows,dropped FROM changed;
    IF rows>=p_limit THEN RETURN dropped; END IF;
    -- Ready items, then dead letters, each through its own partial index.
    WITH picked AS MATERIALIZED (
        SELECT d.ctid AS pos FROM tammarpg.consumer_delivery d
        WHERE d.scheduled=ANY('{f,t}'::boolean[]) AND d.group_id=p_group AND d.state='ready'
          AND (p_types IS NULL OR EXISTS(SELECT FROM tammarpg.shared_event e WHERE e.event_id=d.event_id
               AND e.event_type LIKE ANY(p_types)))
        LIMIT p_limit-rows FOR UPDATE OF d SKIP LOCKED
    ) UPDATE tammarpg.consumer_delivery d SET state='discarded',receipt=NULL
    FROM picked p WHERE d.ctid=p.pos;
    GET DIAGNOSTICS items=ROW_COUNT;
    rows:=rows+items;
    dropped:=dropped+items;
    IF rows>=p_limit THEN RETURN dropped; END IF;
    WITH picked AS MATERIALIZED (
        SELECT d.ctid AS pos FROM tammarpg.consumer_delivery d
        WHERE d.group_id=p_group AND d.state='dead'
          AND (p_types IS NULL OR EXISTS(SELECT FROM tammarpg.shared_event e WHERE e.event_id=d.event_id
               AND e.event_type LIKE ANY(p_types)))
        LIMIT p_limit-rows FOR UPDATE OF d SKIP LOCKED
    ) UPDATE tammarpg.consumer_delivery d SET state='discarded',receipt=NULL
    FROM picked p WHERE d.ctid=p.pos;
    GET DIAGNOSTICS items=ROW_COUNT;
    RETURN dropped+items;
END
$$;

-- Filters as LIKE patterns, or NULL for every type. They route exactly as
-- _consumer_route_keys would: 'a.b' is that type and 'a.b.*' any type that
-- starts with 'a.b.'. A pattern test costs a small fraction of a PL/pgSQL call
-- on every scanned row. '_' is the only LIKE metacharacter filters allow.
CREATE FUNCTION tammarpg._drop_types(p_types text[]) RETURNS text[]
LANGUAGE sql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
    SELECT CASE WHEN p_types IS NULL OR '*'=ANY(f) THEN NULL
                ELSE ARRAY(SELECT replace(CASE WHEN right(k,2)='.*' THEN left(k,-1) ELSE k END,'_','\_')
                                  ||CASE WHEN right(k,2)='.*' THEN '%' ELSE '' END FROM unnest(f) k) END
    FROM (SELECT tammarpg._consumer_filters(p_types) AS f) s
$$;

-- p_types uses consumer filter syntax. A NULL name drops for every group on the lane.
CREATE FUNCTION tammarpg.drop_events(p_lane bigint,p_name text DEFAULT NULL,p_types text[] DEFAULT NULL,
    p_limit integer DEFAULT 5000) RETURNS integer
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE kinds text[]:=tammarpg._drop_types(p_types); gid bigint; n integer:=0;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN RAISE invalid_parameter_value; END IF;
    IF p_name IS NOT NULL AND NOT EXISTS(SELECT FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=p_name) THEN
        RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023';
    END IF;
    FOR gid IN SELECT g.group_id FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane
        AND (p_name IS NULL OR g.group_name=p_name) ORDER BY g.group_id
    LOOP
        -- Events never undercount rows, so the budget also bounds rows changed.
        n:=n+tammarpg._drop_group_events(gid,kinds,p_limit-n);
        EXIT WHEN n>=p_limit;
    END LOOP;
    RETURN n;
END
$$;

-- Every topic at or below p_prefix ('' for all). Resume from next_group, which
-- is NULL once the whole tree was scanned in this call.
CREATE FUNCTION tammarpg.drop_topic_events(p_prefix text,p_name text DEFAULT NULL,p_types text[] DEFAULT NULL,
    p_limit integer DEFAULT 5000,p_after bigint DEFAULT 0) RETURNS TABLE(dropped integer,next_group bigint)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE kinds text[]:=tammarpg._drop_types(p_types); gid bigint;
BEGIN
    IF p_prefix IS NULL OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 OR p_after IS NULL THEN
        RAISE invalid_parameter_value;
    END IF;
    dropped:=0;
    FOR gid IN SELECT g.group_id FROM tammarpg.topic t JOIN tammarpg.consumer_group g ON g.lane_id=t.lane_id
        WHERE (p_prefix='' OR t.path=p_prefix OR (t.path>=p_prefix||':' AND t.path<p_prefix||';'))
          AND (p_name IS NULL OR g.group_name=p_name) AND g.group_id>p_after ORDER BY g.group_id
    LOOP
        dropped:=dropped+tammarpg._drop_group_events(gid,kinds,p_limit-dropped);
        IF dropped>=p_limit THEN
            next_group:=gid-1;
            RETURN NEXT;
            RETURN;
        END IF;
    END LOOP;
    RETURN NEXT;
END
$$;

-- Removes one lane's group and everything still queued for it, in bounded
-- calls. Returns true once the group is gone. The first call stops new routing
-- by filter. A call that finds less than a full batch fences the lane, so
-- neither a publisher naming the group nor a claim can race the delete, waits
-- for rows a worker holds, and discards what is left.
CREATE FUNCTION tammarpg.drop_consumer_group(p_lane bigint,p_name text,p_limit integer DEFAULT 5000)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; n integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN RAISE invalid_parameter_value; END IF;
    SELECT * INTO g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    IF NOT FOUND THEN RETURN true; END IF;
    IF NOT g.user_paused OR g.filters<>ARRAY[]::text[] THEN
        UPDATE tammarpg.consumer_group SET filters=ARRAY[]::text[],user_paused=true,paused=true
        WHERE group_id=g.group_id;
        RETURN false;
    END IF;
    -- Count without locking. A full batch is dropped and the call returns.
    -- Fewer rows are finished here even while publishers still name the group,
    -- and the lane is locked before any row, so two calls cannot deadlock.
    SELECT count(*) INTO n FROM (
        (SELECT 1 FROM tammarpg.consumer_pack c WHERE c.scheduled=ANY('{f,t}'::boolean[])
            AND c.group_id=g.group_id AND c.state='ready' LIMIT p_limit)
        UNION ALL
        (SELECT 1 FROM tammarpg.consumer_delivery d WHERE d.scheduled=ANY('{f,t}'::boolean[])
            AND d.group_id=g.group_id AND d.state='ready' LIMIT p_limit)
        UNION ALL
        (SELECT 1 FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='dead' LIMIT p_limit)
        LIMIT p_limit) s;
    IF n>=p_limit THEN
        PERFORM tammarpg._drop_group_events(g.group_id,NULL,p_limit);
        RETURN false;
    END IF;
    -- Same lock order as a claim: lane, group, then deliveries.
    PERFORM FROM tammarpg.lane WHERE lane_id=p_lane FOR UPDATE;
    PERFORM FROM tammarpg.consumer_group WHERE group_id=g.group_id FOR UPDATE;
    UPDATE tammarpg.consumer_pack SET state='discarded',ack_due_at=NULL
    WHERE group_id=g.group_id AND state IN ('ready','inflight');
    UPDATE tammarpg.consumer_delivery SET state='discarded',receipt=NULL,ack_due_at=NULL
    WHERE group_id=g.group_id AND state IN ('ready','inflight','dead');
    DELETE FROM tammarpg.consumer_budget WHERE group_id=g.group_id;
    DELETE FROM tammarpg.consumer_group WHERE group_id=g.group_id;
    RETURN true;
END
$$;

REVOKE ALL ON FUNCTION tammarpg._drop_group_events(bigint,text[],integer),tammarpg._drop_types(text[]),
    tammarpg.drop_events(bigint,text,text[],integer),
    tammarpg.drop_topic_events(text,text,text[],integer,bigint),
    tammarpg.drop_consumer_group(bigint,text,integer) FROM PUBLIC;
