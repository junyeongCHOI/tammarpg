-- For applications that run the event functions on their own connections, without polling or pg_cron.

-- event_wait_ms for one mode, or for both with p_scheduled NULL. Sorts are off for the reason in _leases_ended.
CREATE OR REPLACE FUNCTION tammarpg._event_wait(p_lane bigint,p_name text,p_scheduled boolean) RETURNS integer
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off SET enable_sort=off AS $$
DECLARE g record; r record; t timestamptz:=clock_timestamp(); due timestamptz; retry timestamptz; resume_at timestamptz;
BEGIN
    SELECT c.*,l.quota_keys INTO STRICT g
    FROM tammarpg.lane l JOIN tammarpg.consumer_group c ON c.lane_id=l.lane_id
    WHERE l.lane_id=p_lane AND c.group_name=p_name;
    IF g.paused THEN RETURN NULL; END IF;
    IF cardinality(g.quota_keys)>0 THEN resume_at:=tammarpg._quota_resume(p_lane,g.quota_keys,t); END IF;
    IF resume_at='infinity' THEN RETURN NULL; END IF;
    -- A ready event past its TTL is never claimed, so it must not wake anyone.
    due:=(SELECT min(least(
        (SELECT d.visible_at FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
           AND d.scheduled=m.late AND (d.expires_at IS NULL OR d.expires_at>t) ORDER BY d.visible_at LIMIT 1),
        (SELECT p.visible_at FROM tammarpg.consumer_pack p WHERE p.group_id=g.group_id AND p.state='ready'
           AND p.scheduled=m.late AND (p.expires_at IS NULL OR p.expires_at>t) ORDER BY p.visible_at LIMIT 1)))
        FROM (VALUES (false),(true)) m(late) WHERE m.late=coalesce(p_scheduled,m.late));
    IF g.max_retries>0 THEN
        -- Delays grow from retry_delay, so no later deadline can beat a retry due before deadline+retry_delay.
        FOR r IN SELECT d.attempt,d.ack_due_at,d.expires_at FROM tammarpg.consumer_delivery d
            WHERE d.group_id BETWEEN g.group_id AND g.group_id AND d.state='inflight'
              AND d.scheduled=coalesce(p_scheduled,d.scheduled) ORDER BY d.group_id,d.ack_due_at
        LOOP
            EXIT WHEN r.ack_due_at+g.retry_delay>=due;
            retry:=r.ack_due_at+tammarpg._consumer_retry(g.retry_delay,g.retry_max,r.attempt);
            IF r.attempt<=g.max_retries AND (r.expires_at IS NULL OR r.expires_at>greatest(t,retry)) THEN
                due:=least(due,retry);
            END IF;
        END LOOP;
        -- A pack is always on its first attempt.
        due:=least(due,(SELECT p.ack_due_at+g.retry_delay FROM tammarpg.consumer_pack p
            WHERE p.group_id BETWEEN g.group_id AND g.group_id AND p.state='inflight'
              AND p.scheduled=coalesce(p_scheduled,p.scheduled)
              AND (p.expires_at IS NULL OR p.expires_at>greatest(t,p.ack_due_at+g.retry_delay))
            ORDER BY p.group_id,p.ack_due_at LIMIT 1));
    END IF;
    IF due IS NULL THEN RETURN NULL; END IF;
    IF g.capacity IS NOT NULL THEN
        SELECT greatest(due,b.hold_until,b.window_start+make_interval(secs=>CASE WHEN b.used>=g.capacity
            THEN g.window_seconds ELSE 0 END)) INTO STRICT due
        FROM tammarpg.consumer_budget b WHERE b.group_id=g.group_id;
    END IF;
    RETURN least(2147483647,greatest(0,ceil(extract(epoch FROM greatest(due,resume_at)-t)*1000)));
END
$$;

-- Milliseconds until the same claim has work: an event comes due, a retry delay ends, or a lease that
-- can still be retried runs out and its delay passes. A spent rate limit defers all of them to its next
-- window. NULL means nothing until a publish, redrive, registration, resume or higher limit.
-- Rows another transaction holds locked still count. Capped at the longest signed 32-bit timer.
CREATE OR REPLACE FUNCTION tammarpg.event_wait_ms(p_lane bigint,p_name text,p_scheduled boolean DEFAULT false)
RETURNS integer LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_scheduled IS NULL THEN RAISE invalid_parameter_value; END IF;
    RETURN tammarpg._event_wait(p_lane,p_name,p_scheduled);
END
$$;

-- One call for a consumer that waits on its own timer. ACKs p_receipts, then claims due events of both
-- modes, oldest due mode first. With a rejected receipt, or receipts on a rate-limited lane or group, it
-- claims nothing. Without an event it returns one row, whose wait_ms is the shorter event_wait_ms.
-- VOLATILE, so every step sees the ones before it.
CREATE OR REPLACE FUNCTION tammarpg.next_events(p_lane bigint,p_name text,p_limit integer DEFAULT 1,p_worker text DEFAULT NULL,
    p_receipts uuid[] DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea,acked integer,wait_ms integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE t timestamptz; g bigint; due timestamptz[]; overdue boolean; late boolean; free boolean:=true;
    n integer; total integer:=0;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'expected a limit of 1..1000' USING ERRCODE='22023';
    END IF;
    acked:=0;
    IF cardinality(p_receipts)>0 THEN
        -- The claim locks the lane, so lock it before the receipts, as drop_consumer_group does. An ACK
        -- never waits: if the lane is busy, or a limit's counter may be, claim on the next call.
        SELECT c.capacity IS NULL AND cardinality(l.quota_keys)=0 INTO free
        FROM tammarpg.lane l JOIN tammarpg.consumer_group c ON c.lane_id=l.lane_id
        WHERE l.lane_id=p_lane AND c.group_name=p_name FOR KEY SHARE OF l SKIP LOCKED FOR SHARE OF c SKIP LOCKED;
        acked:=tammarpg.ack_events(p_lane,p_name,p_receipts);
        free:=coalesce(free,false) AND acked=cardinality(p_receipts);
    END IF;
    IF free THEN
        t:=clock_timestamp();
        SELECT c.group_id INTO STRICT g FROM tammarpg.consumer_group c WHERE c.lane_id=p_lane AND c.group_name=p_name;
        SELECT array_agg(least(
            (SELECT d.visible_at FROM tammarpg.consumer_delivery d WHERE d.group_id=g AND d.state='ready'
               AND d.scheduled=m.late AND d.visible_at<=t AND (d.expires_at IS NULL OR d.expires_at>t)
             ORDER BY d.visible_at LIMIT 1),
            (SELECT p.visible_at FROM tammarpg.consumer_pack p WHERE p.group_id=g AND p.state='ready'
               AND p.scheduled=m.late AND p.visible_at<=t AND (p.expires_at IS NULL OR p.expires_at>t)
             ORDER BY p.visible_at LIMIT 1)) ORDER BY m.late)
        INTO due FROM (VALUES (false),(true)) m(late);
        late:=coalesce(due[2]<coalesce(due[1],'infinity'),false);
        FOR i IN 1..2 LOOP
            -- A claim that finds nothing ready still resolves ended leases, so skip it only without those.
            IF due[1+late::integer] IS NULL AND overdue IS NULL THEN
                overdue:=tammarpg._leases_ended(g,t);
            END IF;
            IF due[1+late::integer] IS NOT NULL OR overdue THEN
                RETURN QUERY SELECT w.*,acked,NULL::integer
                FROM tammarpg.consume_events_wire(p_lane,p_name,p_limit-total,late,p_worker) w;
                GET DIAGNOSTICS n=ROW_COUNT;
                total:=total+n;
                EXIT WHEN total>=p_limit;
            END IF;
            late:=NOT late;
        END LOOP;
        IF total>0 THEN RETURN; END IF;
    END IF;
    wait_ms:=tammarpg._event_wait(p_lane,p_name,NULL);
    RETURN NEXT;
END
$$;

-- One bounded step of everything an events-only install needs: timed-out leases, expiry, finished
-- deliveries and event IDs closed for p_hours (0 keeps them). Repeat while it returns 1000 or more.
CREATE OR REPLACE FUNCTION tammarpg.maintain_events(p_hours integer DEFAULT 24,p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE n integer:=tammarpg._maintain_consumer_events(p_limit,p_hours);
BEGIN
    -- Without pg_cron the last slice checks for leftover packs, because an idle one may never come.
    IF n BETWEEN 1 AND 999 THEN PERFORM tammarpg._sweep_orphan_consumer_packs(p_limit); END IF;
    RETURN n;
END
$$;

-- Run as the owner. Grants a trusted role the functions EventQueue calls, on every lane: publishing and
-- consuming, but also creating groups, redriving, discarding and maintenance.
CREATE OR REPLACE FUNCTION tammarpg.grant_events(p_role regrole) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    EXECUTE format('GRANT USAGE ON SCHEMA tammarpg TO %s',p_role);
    EXECUTE format('GRANT EXECUTE ON FUNCTION tammarpg.create_consumer_group,tammarpg.publish_encoded_events,
        tammarpg.consume_events_wire,tammarpg.next_events,tammarpg.event_wait_ms,tammarpg.ack_events,
        tammarpg.fail_events,tammarpg.consumer_dead_letters_wire,tammarpg.redrive_events,
        tammarpg.discard_events,tammarpg.cancel_event,tammarpg.maintain_events TO %s',p_role);
END
$$;
REVOKE ALL ON FUNCTION tammarpg._event_wait(bigint,text,boolean),tammarpg.event_wait_ms(bigint,text,boolean),
    tammarpg.next_events(bigint,text,integer,text,uuid[]),tammarpg.maintain_events(integer,integer),
    tammarpg.grant_events(regrole) FROM PUBLIC;
