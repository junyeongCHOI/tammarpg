-- The immutable array and small dispatch row commit together. A worker reads
-- that same array directly. No timer inserts into a second queue.
-- All-shard and shard-specific scans use the exact same due ordering. A block
-- stays on its original shard even after a partial grant or a server upgrade.
CREATE INDEX scheduled_due ON tammarpg.once_block
    (lane_id,buffered,scheduled_at,block_id)
    WHERE scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed AND next_offset<item_count AND NOT hibernated;
CREATE INDEX scheduled_shard_due ON tammarpg.once_block
    (lane_id,buffered,schedule_shard,scheduled_at,block_id)
    WHERE scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed AND next_offset<item_count AND NOT hibernated;
CREATE INDEX scheduled_expiry ON tammarpg.once_block(expires_at)
    WHERE scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed
      AND next_offset<item_count AND expires_at IS NOT NULL;
-- Two bounded lookups for retention. Even a fully expired hour with millions
-- of records must not require an index walk under the parent's DDL lock.
CREATE INDEX scheduled_outstanding ON tammarpg.once_block (scheduled_at)
    WHERE scheduled_at IS NOT NULL AND NOT trimmed AND ack_count<next_offset;
CREATE INDEX scheduled_keep_until ON tammarpg.once_block
    (date_bin(interval '1 hour',scheduled_at,timestamptz 'epoch'),coalesce(expires_at,'infinity'::timestamptz))
    WHERE scheduled_at IS NOT NULL AND NOT trimmed AND next_offset<item_count;

-- Hot hours are prepared ahead of time. A sparse far-future reservation
-- only needs its own hour. Never create thousands of intervening partitions.
CREATE FUNCTION tammarpg._ensure_schedule_hour(p_at timestamptz)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_at IS NULL OR NOT isfinite(p_at) THEN
        RAISE EXCEPTION 'a finite scheduled time is required' USING ERRCODE='22023';
    END IF;
    -- Take the INSERT relation lock before checking membership. Retirement
    -- cannot drop an old hour between the lookup and a backdated insert.
    LOCK TABLE ONLY tammarpg.schedule_payload IN ROW EXCLUSIVE MODE;
    IF NOT EXISTS (SELECT FROM tammarpg.schedule_hour h WHERE h.starts_at=date_trunc('hour',p_at,'UTC')) THEN
        PERFORM tammarpg.prepare_schedule_hours(p_at,1);
    END IF;
END
$$;

-- Stable block ID and position, or UUID ledger for a buffered group.
CREATE FUNCTION tammarpg._store_schedule(cold boolean,p_lane bigint,p_id uuid,p_bodies bytea[],
    p_at timestamptz,p_expiry timestamptz,p_buffered boolean)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    fingerprint bytea;
    shard_number smallint := get_byte(sha256(uuid_send(p_id)),0) & 15;
BEGIN
    IF NOT p_buffered THEN
        fingerprint := sha256(array_send(p_bodies));
    END IF;
    INSERT INTO tammarpg.once_block(hibernated,block_id,lane_id,item_count,buffered,payload_hash,
                              expires_at,scheduled_at,schedule_shard)
    VALUES (cold,p_id,p_lane,cardinality(p_bodies),p_buffered,fingerprint,p_expiry,p_at,shard_number)
    ON CONFLICT (block_id) DO NOTHING;
    IF NOT FOUND THEN
        IF p_buffered OR NOT EXISTS (
            SELECT FROM tammarpg.once_block b WHERE b.block_id=p_id AND b.lane_id=p_lane
            AND b.scheduled_at=p_at AND NOT b.buffered AND b.payload_hash=fingerprint
        ) THEN
            RAISE EXCEPTION 'block ID reused for another schedule, lane or payload' USING ERRCODE='22023';
        END IF;
        RETURN false;
    END IF;
    -- Only new registrations may create an hour. Replays after retention
    -- must not recreate old partitions.
    PERFORM tammarpg._ensure_schedule_hour(p_at);
    INSERT INTO tammarpg.schedule_payload(scheduled_at,block_id,bodies) VALUES(p_at,p_id,p_bodies);
    RETURN true;
END
$$;

CREATE FUNCTION tammarpg.send_at_block(
    p_lane bigint,p_block_id uuid,p_bodies bytea[],p_at timestamptz,p_ttl interval DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    cold boolean := tammarpg._publish_cold(p_lane);
    expiry timestamptz := tammarpg._deadline(p_at,p_ttl);
BEGIN
    IF p_lane IS NULL OR p_block_id IS NULL OR p_bodies IS NULL OR cardinality(p_bodies) NOT BETWEEN 1 AND 1000
       OR array_ndims(p_bodies)<>1 OR array_lower(p_bodies,1)<>1 THEN
        RAISE EXCEPTION 'expected lane, block UUID and 1..1000 bodies' USING ERRCODE='22023';
    END IF;
    IF array_position(p_bodies,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'null block body' USING ERRCODE='22023';
    END IF;
    IF p_at IS NULL OR NOT isfinite(p_at) THEN
        RAISE EXCEPTION 'a finite scheduled time is required' USING ERRCODE='22023';
    END IF;
    RETURN tammarpg._store_schedule(cold,p_lane,p_block_id,p_bodies,p_at,expiry,false);
END
$$;

CREATE FUNCTION tammarpg.send_at(
    p_lane bigint,p_id uuid,p_body bytea,p_at timestamptz,p_ttl interval DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    cold boolean := tammarpg._publish_cold(p_lane);
    expiry timestamptz := tammarpg._deadline(p_at,p_ttl);
    batch_id uuid := tammarpg._uuid7();
    fingerprint bytea := sha256(p_body);
BEGIN
    IF p_lane IS NULL OR p_id IS NULL OR p_body IS NULL THEN
        RAISE EXCEPTION 'expected lane, event UUID and body' USING ERRCODE='22023';
    END IF;
    IF p_at IS NULL OR NOT isfinite(p_at) THEN
        RAISE EXCEPTION 'a finite scheduled time is required' USING ERRCODE='22023';
    END IF;
    INSERT INTO tammarpg.buffered_event(event_id,lane_id,payload_hash,block_id,request_pos,scheduled_at)
    VALUES(p_id,p_lane,fingerprint,batch_id,1,p_at) ON CONFLICT(event_id) DO NOTHING;
    IF NOT FOUND THEN
        IF NOT EXISTS (SELECT FROM tammarpg.buffered_event e WHERE e.event_id=p_id AND e.lane_id=p_lane
                       AND e.scheduled_at=p_at AND e.payload_hash=fingerprint) THEN
            RAISE EXCEPTION 'event UUID reused for another schedule, lane or payload' USING ERRCODE='22023';
        END IF;
        RETURN false;
    END IF;
    RETURN tammarpg._store_schedule(cold,p_lane,batch_id,ARRAY[uuid_send(p_id)||p_body],p_at,expiry,true);
END
$$;

-- One helper validates both overloads before registering IDs in a common
-- order. Matching retries preserve the original TTL and never reissue work.
CREATE FUNCTION tammarpg._schedule_input(p_lane bigint,p_ids uuid[],p_bodies bytea[])
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_lane IS NULL OR p_ids IS NULL OR p_bodies IS NULL OR cardinality(p_ids) NOT BETWEEN 1 AND 1000
       OR cardinality(p_ids)<>cardinality(p_bodies) OR array_ndims(p_ids)<>1 OR array_ndims(p_bodies)<>1
       OR array_lower(p_ids,1)<>1 OR array_lower(p_bodies,1)<>1 THEN
        RAISE EXCEPTION 'expected 1..1000 paired UUIDs and bodies' USING ERRCODE='22023';
    END IF;
    IF array_position(p_ids,NULL) IS NOT NULL OR array_position(p_bodies,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'null event ID or body' USING ERRCODE='22023';
    END IF;
END
$$;

CREATE FUNCTION tammarpg.send_at_batch(
    p_lane bigint,p_ids uuid[],p_bodies bytea[],p_at timestamptz,p_ttl interval DEFAULT NULL
) RETURNS integer[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    cold boolean := tammarpg._publish_cold(p_lane);
    expiry timestamptz := tammarpg._deadline(p_at,p_ttl);
    batch_id uuid := tammarpg._uuid7();
    positions integer[];
    fresh bytea[];
BEGIN
    PERFORM tammarpg._schedule_input(p_lane,p_ids,p_bodies);
    IF p_at IS NULL OR NOT isfinite(p_at) THEN
        RAISE EXCEPTION 'a finite scheduled time is required' USING ERRCODE='22023';
    END IF;
    WITH added AS (
        INSERT INTO tammarpg.buffered_event(event_id,lane_id,payload_hash,block_id,request_pos,scheduled_at)
        SELECT i.id,p_lane,sha256(i.body),batch_id,i.ord,p_at
        FROM unnest(p_ids,p_bodies) WITH ORDINALITY i(id,body,ord)
        ORDER BY i.id,i.ord ON CONFLICT(event_id) DO NOTHING RETURNING request_pos
    )
    SELECT ARRAY(SELECT request_pos FROM added ORDER BY request_pos) INTO positions;
    IF cardinality(positions)=cardinality(p_ids) THEN
        fresh := ARRAY(SELECT uuid_send(i.id)||i.body FROM unnest(p_ids,p_bodies) i(id,body));
    ELSE
        IF EXISTS (
            SELECT FROM unnest(p_ids,p_bodies) i(id,body)
            LEFT JOIN LATERAL (SELECT x.* FROM tammarpg.buffered_event x WHERE x.event_id=i.id LIMIT 1) e ON true
            WHERE e.scheduled_at IS DISTINCT FROM p_at OR e.lane_id IS DISTINCT FROM p_lane
               OR e.payload_hash IS DISTINCT FROM sha256(i.body)
        ) THEN
            RAISE EXCEPTION 'event UUID reused for another schedule, lane or payload' USING ERRCODE='22023';
        END IF;
        fresh := ARRAY(SELECT uuid_send(i.id)||i.body FROM unnest(p_ids,p_bodies) WITH ORDINALITY i(id,body,ord)
                       JOIN unnest(positions) a(pos) ON a.pos=i.ord ORDER BY i.ord);
    END IF;
    IF cardinality(positions)>0 THEN
        PERFORM tammarpg._store_schedule(cold,p_lane,batch_id,fresh,p_at,expiry,true);
    END IF;
    RETURN positions;
END
$$;

-- Different timestamps in one SQL call. Deduplicate globally in UUID order
-- BEFORE grouping. One block per distinct instant, never round to a minute.
CREATE FUNCTION tammarpg.send_at_batch(
    p_lane bigint,p_ids uuid[],p_bodies bytea[],p_times timestamptz[],p_ttl interval DEFAULT NULL
) RETURNS integer[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    cold boolean := tammarpg._publish_cold(p_lane);
    n integer;
    positions integer[];
    batch_ids uuid[];
    bucket timestamptz;
BEGIN
    PERFORM tammarpg._schedule_input(p_lane,p_ids,p_bodies);
    IF p_times IS NULL OR array_ndims(p_times)<>1 OR array_lower(p_times,1)<>1
       OR cardinality(p_times)<>cardinality(p_ids)
       OR EXISTS (SELECT FROM unnest(p_times) v WHERE v IS NULL OR NOT isfinite(v)) THEN
        RAISE EXCEPTION 'one finite timestamp per event required' USING ERRCODE='22023';
    END IF;
    IF p_times[1]=ALL(p_times) THEN
        RETURN tammarpg.send_at_batch(p_lane,p_ids,p_bodies,p_times[1],p_ttl);
    END IF;
    PERFORM tammarpg._deadline(p_times[1],p_ttl);
    WITH groups AS MATERIALIZED (
        SELECT v AS due,tammarpg._uuid7() AS batch_id FROM (SELECT DISTINCT unnest(p_times) AS v) z
    ), added AS (
        INSERT INTO tammarpg.buffered_event(event_id,lane_id,payload_hash,block_id,request_pos,scheduled_at)
        SELECT i.id,p_lane,sha256(i.body),g.batch_id,i.ord,i.due
        FROM unnest(p_ids,p_bodies,p_times) WITH ORDINALITY i(id,body,due,ord)
        JOIN groups g USING(due) ORDER BY i.id,i.ord ON CONFLICT(event_id) DO NOTHING
        RETURNING request_pos,block_id
    )
    SELECT coalesce(array_agg(request_pos ORDER BY request_pos),'{}'::integer[]),
           array_agg(block_id ORDER BY request_pos)
    INTO positions,batch_ids FROM added;
    n := cardinality(positions);
    IF n<cardinality(p_ids) AND EXISTS (
        SELECT FROM unnest(p_ids,p_bodies,p_times) i(id,body,due)
        LEFT JOIN LATERAL (SELECT x.* FROM tammarpg.buffered_event x WHERE x.event_id=i.id LIMIT 1) e ON true
        WHERE e.scheduled_at IS DISTINCT FROM i.due OR e.lane_id IS DISTINCT FROM p_lane
           OR e.payload_hash IS DISTINCT FROM sha256(i.body)
    ) THEN
        RAISE EXCEPTION 'event UUID reused for another schedule, lane or payload' USING ERRCODE='22023';
    END IF;
    IF n=0 THEN RETURN positions; END IF;
    -- Touch the catalog once per distinct hour, not once per event. Carry
    -- fresh block IDs from RETURNING instead of reading the UUID ledger back.
    FOR bucket IN
        SELECT DISTINCT date_trunc('hour',p_times[v]) FROM unnest(positions) v ORDER BY 1
    LOOP
        PERFORM tammarpg._ensure_schedule_hour(bucket);
    END LOOP;
    WITH batches AS MATERIALIZED (
        SELECT i.due,a.id AS batch_id,array_agg(uuid_send(i.id)||i.body ORDER BY i.ord) AS bodies
        FROM unnest(p_ids,p_bodies,p_times) WITH ORDINALITY i(id,body,due,ord)
        JOIN unnest(positions,batch_ids) a(pos,id) ON a.pos=i.ord
        GROUP BY i.due,a.id
    ), states AS (
        INSERT INTO tammarpg.once_block(hibernated,block_id,lane_id,item_count,buffered,expires_at,scheduled_at,schedule_shard)
        SELECT cold,batch_id,p_lane,cardinality(bodies),true,tammarpg._deadline(due,p_ttl),due,
               get_byte(sha256(uuid_send(batch_id)),0) & 15 FROM batches
    )
    INSERT INTO tammarpg.schedule_payload(scheduled_at,block_id,bodies)
    SELECT due,batch_id,bodies FROM batches;
    RETURN positions;
END
$$;

CREATE FUNCTION tammarpg.consume_scheduled(
    p_lane bigint,p_limit integer DEFAULT 1000,p_timeout interval DEFAULT interval '15 minutes',
    p_buffered boolean DEFAULT true,p_shard integer DEFAULT NULL
) RETURNS TABLE(block_id uuid,first_offset integer,receipt uuid,item_count integer,data bytea,
                expires_at timestamptz,ack_due_at timestamptz,scheduled_at timestamptz,shard integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    b tammarpg.once_block%ROWTYPE;
    t timestamptz := statement_timestamp();
    keys text[];
    wanted integer;
    end_offset integer;
BEGIN
    IF p_lane IS NULL OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000
       OR p_timeout IS NULL OR p_buffered IS NULL OR p_shard NOT BETWEEN 0 AND 15 THEN
        RAISE EXCEPTION 'expected lane, limit 1..1000, timeout, mode and optional shard 0..15' USING ERRCODE='22023';
    END IF;
    PERFORM tammarpg._deadline(t,p_timeout);
    -- The visible tuple must pass BOTH normal MVCC visibility and our
    -- upper bound. A session never advances a global time watermark.
    IF p_shard IS NULL THEN
        SELECT s.* INTO b FROM tammarpg.once_block s
        WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered=p_buffered AND NOT s.schedule_expired AND NOT s.trimmed
          AND s.next_offset<s.item_count AND s.scheduled_at<=t AND (s.expires_at IS NULL OR s.expires_at>t)
        ORDER BY s.scheduled_at,s.block_id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    ELSE
        SELECT s.* INTO b FROM tammarpg.once_block s
        WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered=p_buffered AND NOT s.schedule_expired AND NOT s.trimmed AND s.schedule_shard=p_shard
          AND s.next_offset<s.item_count AND s.scheduled_at<=t AND (s.expires_at IS NULL OR s.expires_at>t)
        ORDER BY s.scheduled_at,s.block_id LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    END IF;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT l.quota_keys INTO STRICT keys FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE OF l;
    IF cardinality(keys)>0 THEN PERFORM tammarpg.lock_quota_keys(keys); END IF;
    t := clock_timestamp();
    IF b.scheduled_at>t OR b.expires_at<=t THEN RETURN; END IF;
    wanted := least(p_limit,b.item_count-b.next_offset);
    SELECT q.granted INTO STRICT item_count FROM tammarpg._take_locked_quota_at(keys,wanted,t) q;
    IF item_count=0 THEN RETURN; END IF;
    block_id := b.block_id;
    first_offset := b.next_offset;
    receipt := tammarpg._uuid7();
    expires_at := b.expires_at;
    ack_due_at := tammarpg._deadline(t,p_timeout);
    scheduled_at := b.scheduled_at;
    shard := b.schedule_shard;
    end_offset := b.next_offset+item_count;
    UPDATE tammarpg.once_block s SET next_offset=end_offset
        WHERE s.block_id=b.block_id;
    INSERT INTO tammarpg.block_issue(block_id,first_offset,item_count,receipt,issued_at,ack_due_at,acked)
    VALUES (block_id,first_offset,item_count,receipt,t,ack_due_at,repeat('0',item_count)::varbit);
    SELECT array_send(CASE WHEN item_count=b.item_count THEN d.bodies
                           ELSE d.bodies[first_offset+1:first_offset+item_count] END)
    INTO STRICT data FROM tammarpg.schedule_payload d
    WHERE d.scheduled_at=b.scheduled_at AND d.block_id=b.block_id;
    RETURN NEXT;
END
$$;

-- Combine completion and the next claim. A replay of a completed ticket
-- cannot advance the cursor a second time. Plain ack_block stays idempotent.
CREATE FUNCTION tammarpg.ack_and_consume_scheduled(
    p_lane bigint,p_previous uuid,p_first integer,p_receipt uuid,
    p_limit integer DEFAULT 1000,p_timeout interval DEFAULT interval '15 minutes',
    p_buffered boolean DEFAULT true,p_shard integer DEFAULT NULL
) RETURNS TABLE(acknowledged boolean,block_id uuid,first_offset integer,receipt uuid,item_count integer,
                data bytea,expires_at timestamptz,ack_due_at timestamptz,scheduled_at timestamptz,shard integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    added integer;
    remove_archive boolean;
BEGIN
    acknowledged := false;
    IF num_nonnulls(p_previous,p_first,p_receipt)>0 THEN
        IF num_nonnulls(p_previous,p_first,p_receipt)<>3 THEN
            RAISE EXCEPTION 'expected a complete scheduled ticket or all NULLs' USING ERRCODE='22023';
        END IF;
        SELECT i.item_count-bit_count(i.acked) INTO added
        FROM tammarpg.block_issue i JOIN tammarpg.once_block b ON b.block_id=i.block_id
        WHERE i.block_id=p_previous AND i.first_offset=p_first AND i.receipt=p_receipt
          AND NOT i.closed AND i.failures=0 AND b.scheduled_at IS NOT NULL
          AND b.lane_id=p_lane AND b.buffered=p_buffered
        FOR NO KEY UPDATE OF i;
        IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
        UPDATE tammarpg.block_issue i SET closed=true,acked=repeat('1',i.item_count)::varbit
        WHERE i.block_id=p_previous AND i.first_offset=p_first;
        UPDATE tammarpg.once_block b SET ack_count=b.ack_count+added WHERE b.block_id=p_previous
        RETURNING b.trimmed AND b.ack_count=b.next_offset INTO STRICT remove_archive;
        IF remove_archive THEN DELETE FROM tammarpg.block_body a WHERE a.block_id=p_previous; END IF;
        acknowledged := true;
    END IF;
    SELECT s.* INTO block_id,first_offset,receipt,item_count,data,expires_at,ack_due_at,scheduled_at,shard
    FROM tammarpg.consume_scheduled(p_lane,p_limit,p_timeout,p_buffered,p_shard) s;
    RETURN NEXT;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.ack_and_consume_scheduled(bigint,uuid,integer,uuid,integer,interval,boolean,integer) FROM PUBLIC;

-- On an empty poll the SDK sleeps outside the transaction and connection
-- pool. A bounded delay also discovers earlier or late-committing arrivals.
CREATE FUNCTION tammarpg.schedule_wait_ms(
    p_lane bigint,p_buffered boolean DEFAULT true,p_shard integer DEFAULT NULL,p_cap_ms integer DEFAULT 200
) RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    t timestamptz := clock_timestamp();
    due timestamptz;
    reset_at timestamptz;
BEGIN
    IF p_lane IS NULL OR p_buffered IS NULL OR p_shard NOT BETWEEN 0 AND 15
       OR p_cap_ms IS NULL OR p_cap_ms NOT BETWEEN 1 AND 1000 THEN
        RAISE EXCEPTION 'invalid lane, mode, shard or wait cap' USING ERRCODE='22023';
    END IF;
    IF p_shard IS NULL THEN
        SELECT s.scheduled_at INTO due FROM tammarpg.once_block s
        WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered=p_buffered AND NOT s.schedule_expired AND NOT s.trimmed
          AND s.next_offset<s.item_count AND s.scheduled_at IS NOT NULL
          AND (s.expires_at IS NULL OR s.expires_at>t)
        ORDER BY s.scheduled_at,s.block_id LIMIT 1;
    ELSE
        SELECT s.scheduled_at INTO due FROM tammarpg.once_block s
        WHERE NOT s.hibernated AND s.lane_id=p_lane AND s.buffered=p_buffered AND NOT s.schedule_expired AND NOT s.trimmed
          AND s.schedule_shard=p_shard
          AND s.next_offset<s.item_count AND s.scheduled_at IS NOT NULL
          AND (s.expires_at IS NULL OR s.expires_at>t)
        ORDER BY s.scheduled_at,s.block_id LIMIT 1;
    END IF;
    IF NOT FOUND THEN RETURN p_cap_ms; END IF;
    SELECT max(CASE WHEN q.group_state NOT IN ('ACTIVE','DRAINING') THEN 'infinity'::timestamptz
               ELSE greatest(CASE WHEN q.capacity<9223372036854775807 THEN q.group_hold_until END,q.window_start +
                  CASE WHEN q.used>=q.capacity THEN make_interval(secs=>q.window_seconds)
                       ELSE interval '0' END) END)
    INTO reset_at FROM tammarpg.lane l JOIN tammarpg.quota q ON q.quota_key=ANY(l.quota_keys)
    WHERE l.lane_id=p_lane;
    IF reset_at='infinity'::timestamptz THEN RETURN p_cap_ms; END IF;
    RETURN least(p_cap_ms,greatest(0,ceil(extract(epoch FROM (greatest(due,reset_at)-clock_timestamp()))*1000)))::integer;
END
$$;

-- A logical bucket does not round actual due times and needs no mutable
-- counter shared by all publishers. Filter by lane and time for monitoring.
CREATE VIEW tammarpg.schedule_minutes AS
SELECT lane_id, buffered, schedule_shard AS shard,
       date_bin(interval '1 minute',scheduled_at,timestamptz 'epoch') AS minute_start,
       min(scheduled_at) AS first_due, max(scheduled_at) AS last_due,
       count(*) AS blocks, sum(item_count-next_offset) AS pending
FROM tammarpg.once_block
WHERE scheduled_at IS NOT NULL AND NOT schedule_expired AND NOT trimmed AND next_offset<item_count
  AND (expires_at IS NULL OR expires_at>statement_timestamp())
GROUP BY lane_id,buffered,schedule_shard,date_bin(interval '1 minute',scheduled_at,timestamptz 'epoch');

REVOKE ALL ON TABLE tammarpg.schedule_minutes FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg._ensure_schedule_hour(timestamptz),
    tammarpg._store_schedule(boolean,bigint,uuid,bytea[],timestamptz,timestamptz,boolean),
    tammarpg._schedule_input(bigint,uuid[],bytea[]),
    tammarpg.send_at(bigint,uuid,bytea,timestamptz,interval),
    tammarpg.send_at_batch(bigint,uuid[],bytea[],timestamptz,interval),
    tammarpg.send_at_batch(bigint,uuid[],bytea[],timestamptz[],interval),
    tammarpg.send_at_block(bigint,uuid,bytea[],timestamptz,interval),
    tammarpg.consume_scheduled(bigint,integer,interval,boolean,integer),
    tammarpg.schedule_wait_ms(bigint,boolean,integer,integer) FROM PUBLIC;
