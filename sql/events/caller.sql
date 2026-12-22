-- For applications that run the event functions on their own connections, without polling or pg_cron.

-- Milliseconds until the same claim has work: an event comes due, a retry delay ends, or a lease that
-- can still be retried runs out and its delay passes. A spent rate limit defers all of them to its next
-- window. NULL means nothing until a publish, redrive, registration, resume or higher limit.
-- Rows another transaction holds locked still count. Capped at the longest signed 32-bit timer.
CREATE FUNCTION tammarpg.event_wait_ms(p_lane bigint,p_name text,p_scheduled boolean DEFAULT false)
RETURNS integer LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE g record; r record; t timestamptz:=clock_timestamp(); due timestamptz; retry timestamptz;
BEGIN
    IF p_scheduled IS NULL THEN RAISE invalid_parameter_value; END IF;
    SELECT c.*,l.quota_keys,c.paused OR EXISTS(SELECT FROM tammarpg.quota q WHERE q.quota_key=ANY(l.quota_keys)
        AND q.group_state IN ('PAUSED','STOPPED','CANCELLED')) AS held INTO STRICT g
    FROM tammarpg.lane l JOIN tammarpg.consumer_group c ON c.lane_id=l.lane_id
    WHERE l.lane_id=p_lane AND c.group_name=p_name;
    IF g.held THEN RETURN NULL; END IF;
    -- A ready event past its TTL is never claimed, so it must not wake anyone.
    due:=least(
        (SELECT d.visible_at FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
           AND d.scheduled=p_scheduled AND (d.expires_at IS NULL OR d.expires_at>t) ORDER BY d.visible_at LIMIT 1),
        (SELECT p.visible_at FROM tammarpg.consumer_pack p WHERE p.group_id=g.group_id AND p.state='ready'
           AND p.scheduled=p_scheduled AND (p.expires_at IS NULL OR p.expires_at>t) ORDER BY p.visible_at LIMIT 1));
    IF g.max_retries>0 THEN
        -- Delays grow from retry_delay, so no later deadline can beat a retry due before deadline+retry_delay.
        FOR r IN SELECT d.attempt,d.ack_due_at,d.expires_at FROM tammarpg.consumer_delivery d
            WHERE d.group_id=g.group_id AND d.state='inflight' AND d.scheduled=p_scheduled ORDER BY d.ack_due_at
        LOOP
            EXIT WHEN r.ack_due_at+g.retry_delay>=due;
            retry:=r.ack_due_at+tammarpg._consumer_retry(g.retry_delay,g.retry_max,r.attempt);
            IF r.attempt<=g.max_retries AND (r.expires_at IS NULL OR r.expires_at>greatest(t,retry)) THEN
                due:=least(due,retry);
            END IF;
        END LOOP;
        -- A pack is always on its first attempt.
        due:=least(due,(SELECT p.ack_due_at+g.retry_delay FROM tammarpg.consumer_pack p
            WHERE p.group_id=g.group_id AND p.state='inflight' AND p.scheduled=p_scheduled
              AND (p.expires_at IS NULL OR p.expires_at>greatest(t,p.ack_due_at+g.retry_delay))
            ORDER BY p.ack_due_at LIMIT 1));
    END IF;
    IF due IS NULL THEN RETURN NULL; END IF;
    IF g.capacity IS NOT NULL THEN
        SELECT greatest(due,b.hold_until,b.window_start+make_interval(secs=>CASE WHEN b.used>=g.capacity
            THEN g.window_seconds ELSE 0 END)) INTO STRICT due
        FROM tammarpg.consumer_budget b WHERE b.group_id=g.group_id;
    END IF;
    -- Prepaid credits outlast the shared window's count, so any this lane can spend leave the claim to
    -- decide. As in _scale_take, group credits serve only a single-key lane without its own credit rows.
    IF cardinality(g.quota_keys)>0
       AND NOT EXISTS(SELECT FROM tammarpg.scale_credit s WHERE s.lane_id=p_lane AND s.remaining>0 AND s.valid_until>t)
       AND (cardinality(g.quota_keys)>1 OR EXISTS(SELECT FROM tammarpg.scale_credit s WHERE s.lane_id=p_lane)
           OR NOT EXISTS(SELECT FROM tammarpg.group_credit s WHERE s.group_key=ANY(g.quota_keys)
               AND s.remaining>0 AND s.valid_until>t)) THEN
        SELECT greatest(due,max(q.group_hold_until) FILTER (WHERE q.capacity<9223372036854775807),
            max(q.window_start+make_interval(secs=>CASE WHEN q.used>=q.capacity THEN q.window_seconds ELSE 0 END)))
        INTO due FROM tammarpg.quota q WHERE q.quota_key=ANY(g.quota_keys);
    END IF;
    RETURN least(2147483647,greatest(0,ceil(extract(epoch FROM due-t)*1000)));
END
$$;

-- One bounded step of everything an events-only install needs: timed-out leases, expiry, finished
-- deliveries and event IDs closed for p_hours (0 keeps them). Repeat while it returns 1000 or more.
CREATE FUNCTION tammarpg.maintain_events(p_hours integer DEFAULT 24,p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._maintain_consumer_events(p_limit,p_hours)
$$;

-- Run as the owner. Grants a trusted role the functions EventQueue calls, on every lane: publishing and
-- consuming, but also creating groups, redriving, discarding and maintenance.
CREATE FUNCTION tammarpg.grant_events(p_role regrole) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    EXECUTE format('GRANT USAGE ON SCHEMA tammarpg TO %s',p_role);
    EXECUTE format('GRANT EXECUTE ON FUNCTION tammarpg.create_consumer_group,tammarpg.publish_encoded_events,
        tammarpg.consume_events_wire,tammarpg.event_wait_ms,tammarpg.ack_events,tammarpg.fail_events,
        tammarpg.consumer_dead_letters_wire,tammarpg.redrive_events,tammarpg.discard_events,
        tammarpg.maintain_events TO %s',p_role);
END
$$;
REVOKE ALL ON FUNCTION tammarpg.event_wait_ms(bigint,text,boolean),tammarpg.maintain_events(integer,integer),
    tammarpg.grant_events(regrole) FROM PUBLIC;
