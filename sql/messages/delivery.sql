-- Leading 48-bit milliseconds of a v7 ID, else -1. STRICT would keep callers from inlining it.
CREATE OR REPLACE FUNCTION tammarpg._s1_id_ms(p_id uuid)
RETURNS bigint LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN p_id IS NULL THEN NULL
        WHEN pg_catalog.get_byte(pg_catalog.uuid_send(p_id),6) >> 4 = 7
         AND pg_catalog.get_byte(pg_catalog.uuid_send(p_id),8) >> 6 = 2
        THEN (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),0)::bigint << 40)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),1)::bigint << 32)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),2)::bigint << 24)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),3)::bigint << 16)
           | (pg_catalog.get_byte(pg_catalog.uuid_send(p_id),4)::bigint << 8)
           | pg_catalog.get_byte(pg_catalog.uuid_send(p_id),5)::bigint
        ELSE -1::bigint END
$$;
REVOKE ALL ON FUNCTION tammarpg._s1_id_ms(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION tammarpg.s1_put(
    p_lane bigint,p_id uuid,p_payload bytea,p_at timestamptz DEFAULT NULL,p_ttl interval DEFAULT NULL
) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    start_at timestamptz := coalesce(p_at,statement_timestamp());
    expiry timestamptz := ((start_at AT TIME ZONE 'UTC')+p_ttl) AT TIME ZONE 'UTC';
    bucket timestamptz := 'infinity';
    id_bytes bytea := uuid_send(p_id);
    n integer := get_byte(sha256(id_bytes),0) & 15;
    sig bytea := sha256(p_payload);
    id_ms bigint := tammarpg._s1_id_ms(p_id);
    ahead_ms bigint := floor(extract(epoch FROM statement_timestamp()+interval '5 minutes')*1000);
    unordered boolean := id_ms>ahead_ms;
    id_hour timestamptz;
    old record;
    lower_ms bigint;
    won boolean;
BEGIN
    IF p_lane IS NULL OR p_id IS NULL OR p_payload IS NULL OR NOT isfinite(p_at)
       OR NOT isfinite(p_ttl) OR NOT isfinite(expiry) OR expiry<=start_at THEN
        RAISE EXCEPTION 'expected lane, ID, bytes, optional finite time and positive TTL' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 's1_put requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    IF expiry<statement_timestamp() THEN
        LOCK TABLE ONLY tammarpg.s1_body IN ROW EXCLUSIVE MODE;
    END IF;
    -- One statement picks the expiry partition and serializes publishers on the UUID.
    -- Only sparse schedules need DDL.
    INSERT INTO tammarpg.s1_job(shard,lane_id,event_id,scheduled_at,expires_at,slot,signature,hibernated,unordered_v7)
    SELECT n,p_lane,p_id,p_at,expiry,coalesce(
        (SELECT expiry FROM tammarpg.s1_hour h WHERE h.starts_at=date_trunc('hour',expiry,'UTC')),
        'infinity'::timestamptz),sig,CASE WHEN l.hibernate THEN tammarpg._still_cold(l.quota_keys) ELSE false END,unordered
    FROM tammarpg.lane l WHERE l.lane_id=p_lane AND l.accepting FOR KEY SHARE OF l
    ON CONFLICT(event_id) DO NOTHING RETURNING slot INTO bucket;
    won:=FOUND;
    IF won THEN
        IF bucket='infinity' AND p_at IS NOT NULL AND expiry>=statement_timestamp() THEN
            PERFORM tammarpg.prepare_s1_hours(expiry,1);
            bucket:=expiry;
            UPDATE tammarpg.s1_job SET slot=bucket WHERE event_id=p_id;
        END IF;
        -- The lane was locked before choosing the index. This statement MUST see a
        -- fresh snapshot taken after the UUID lock; the bounds and insert share it.
        IF id_ms>=0 AND NOT unordered THEN
            INSERT INTO tammarpg.s1_body(slot,event_id,payload)
            SELECT bucket,p_id,p_payload FROM tammarpg.s1_floor f
            WHERE f.singleton AND f.first_v7_ms<=id_ms AND (f.max_v7 IS NULL OR p_id>f.max_v7);
            IF FOUND THEN RETURN true; END IF;
        END IF;
    END IF;
    IF NOT won THEN
        PERFORM tammarpg._check_group_publish(p_lane);
        IF NOT EXISTS (SELECT FROM tammarpg.lane WHERE lane_id=p_lane) THEN
            RAISE foreign_key_violation USING MESSAGE='missing queue lane';
        END IF;
    END IF;
    -- Random UUIDs, older v7 keys and actual conflicts take the exact path.
    -- Both sources must be read in the same snapshot during compaction.
    id_hour:=CASE WHEN id_ms<0 THEN '-infinity'::timestamptz
                  ELSE to_timestamp((id_ms/3600000)*3600) END;
    SELECT j.event_id,j.scheduled_at,j.lane_id,j.signature
    INTO old FROM tammarpg.s1_job j WHERE NOT won AND j.event_id=p_id
    UNION ALL
    SELECT r.event_id,r.scheduled_at,r.lane_id,r.signature
    FROM tammarpg.s1_recent r WHERE r.event_id=p_id AND r.closed_hour>=id_hour
    LIMIT 1;
    IF won AND old.event_id IS NOT NULL THEN
        DELETE FROM tammarpg.s1_job j WHERE j.event_id=p_id;
    ELSIF won AND id_ms>=0 AND NOT unordered THEN
        -- DROP may have advanced the floor while this session was blocked.
        SELECT first_v7_ms INTO STRICT lower_ms FROM tammarpg.s1_floor WHERE singleton;
        IF id_ms<lower_ms THEN
            RAISE EXCEPTION 'UUIDv7 precedes retired history' USING ERRCODE='22023';
        END IF;
    END IF;
    IF NOT won OR old.event_id IS NOT NULL THEN
        IF old.event_id IS NULL OR old.lane_id<>p_lane OR old.signature<>sig
           OR old.scheduled_at IS DISTINCT FROM p_at THEN
            RAISE EXCEPTION 'event ID reused with different lane, payload or schedule' USING ERRCODE='22023';
        END IF;
        RETURN false;
    END IF;
    INSERT INTO tammarpg.s1_body(slot,event_id,payload) VALUES(bucket,p_id,p_payload);
    RETURN true;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.s1_ack(p_id uuid,p_receipt uuid) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
BEGIN
    UPDATE tammarpg.s1_job j SET acked_at=clock_timestamp(),archived=NULL
    WHERE j.event_id=p_id AND j.receipt=p_receipt AND j.acked_at IS NULL AND j.failed_at IS NULL;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS(SELECT FROM tammarpg.s1_job j WHERE j.event_id=p_id
        AND j.receipt=p_receipt AND j.acked_at IS NOT NULL
        UNION ALL SELECT FROM tammarpg.s1_recent r WHERE r.event_id=p_id AND r.receipt=p_receipt);
END
$$;
CREATE OR REPLACE FUNCTION tammarpg.s1_fail(p_id uuid,p_receipt uuid,p_error text) RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
BEGIN
    IF p_error IS NULL OR btrim(p_error)='' THEN
        RAISE EXCEPTION 'expected failure reason' USING ERRCODE='22023';
    END IF;
    UPDATE tammarpg.s1_job j SET failed_at=clock_timestamp(),error_text=p_error
    WHERE j.event_id=p_id AND j.receipt=p_receipt AND j.acked_at IS NULL AND j.failed_at IS NULL;
    IF FOUND THEN RETURN true; END IF;
    RETURN EXISTS(SELECT FROM tammarpg.s1_job j WHERE j.event_id=p_id
        AND j.receipt=p_receipt AND j.failed_at IS NOT NULL AND j.error_text=p_error);
END
$$;
CREATE OR REPLACE FUNCTION tammarpg.s1_turn(
    p_lane bigint,p_shard integer,p_scheduled boolean,p_previous uuid DEFAULT NULL,p_receipt uuid DEFAULT NULL,
    p_timeout interval DEFAULT interval '15 minutes',p_hint tid DEFAULT NULL
) RETURNS TABLE(acknowledged boolean,event_id uuid,receipt uuid,payload bytea,scheduled_at timestamptz,
    expires_at timestamptz,ack_due_at timestamptz,hint tid)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    lo timestamptz;
    hi timestamptz;
    pos tid;
    selected_id uuid;
    due timestamptz;
    until_at timestamptz;
    admitted timestamptz;
    granted integer;
    bucket timestamptz;
BEGIN
    IF p_lane IS NULL OR p_shard IS NULL OR p_shard NOT BETWEEN 0 AND 15 OR p_scheduled IS NULL
       OR (p_previous IS NULL)<>(p_receipt IS NULL) OR p_timeout IS NULL OR NOT isfinite(p_timeout)
       OR statement_timestamp()+p_timeout<=statement_timestamp() THEN
        RAISE EXCEPTION 'invalid lane, shard, mode, ticket or timeout' USING ERRCODE='22023';
    END IF;
    acknowledged:=false;
    IF p_previous IS NOT NULL THEN
        IF p_hint IS NOT NULL THEN
            UPDATE tammarpg.s1_job j SET acked_at=clock_timestamp(),archived=NULL
            WHERE j.ctid=p_hint AND j.event_id=p_previous AND j.receipt=p_receipt
              AND j.lane_id=p_lane AND (j.scheduled_at IS NOT NULL)=p_scheduled
              AND j.acked_at IS NULL AND j.failed_at IS NULL;
            acknowledged:=FOUND;
        END IF;
        IF NOT acknowledged THEN
            UPDATE tammarpg.s1_job j SET acked_at=clock_timestamp(),archived=NULL
            WHERE j.event_id=p_previous AND j.receipt=p_receipt
              AND j.lane_id=p_lane AND (j.scheduled_at IS NOT NULL)=p_scheduled
              AND j.acked_at IS NULL AND j.failed_at IS NULL;
            IF NOT FOUND THEN
                acknowledged:=EXISTS(SELECT FROM tammarpg.s1_job j WHERE j.event_id=p_previous AND j.receipt=p_receipt AND j.lane_id=p_lane
                    AND (j.scheduled_at IS NOT NULL)=p_scheduled AND j.acked_at IS NOT NULL
                    UNION ALL SELECT FROM tammarpg.s1_recent r WHERE r.event_id=p_previous AND r.receipt=p_receipt
                    AND r.lane_id=p_lane AND (r.scheduled_at IS NOT NULL)=p_scheduled);
                RETURN NEXT; RETURN;
            END IF;
            acknowledged:=true;
        END IF;
    END IF;
    IF p_scheduled THEN
        SELECT j.ctid,j.scheduled_at,j.expires_at,j.event_id,j.slot
        INTO pos,due,until_at,selected_id,bucket FROM ONLY tammarpg.s1_job j
        WHERE NOT j.hibernated AND j.shard=p_shard AND j.lane_id=p_lane AND j.scheduled_at IS NOT NULL
          AND j.receipt IS NULL AND NOT j.trimmed AND NOT j.expired
          AND j.scheduled_at<=statement_timestamp()
          AND (j.expires_at IS NULL OR j.expires_at>statement_timestamp())
        ORDER BY j.scheduled_at LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    ELSE
        SELECT j.ctid,j.created_at,j.expires_at,j.event_id,j.slot
        INTO pos,due,until_at,selected_id,bucket FROM ONLY tammarpg.s1_job j
        WHERE NOT j.hibernated AND j.shard=p_shard AND j.lane_id=p_lane AND j.scheduled_at IS NULL
          AND j.receipt IS NULL AND NOT j.trimmed AND NOT j.expired
          AND j.created_at<=statement_timestamp()
          AND coalesce(j.expires_at,'infinity'::timestamptz)>statement_timestamp()
        ORDER BY coalesce(j.expires_at,'infinity'::timestamptz),j.created_at
        LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    END IF;
    IF NOT FOUND THEN RETURN NEXT; RETURN; END IF;
    -- The row lock can outlast the window or TTL, so sample the clock after the
    -- update and reverse the debit if stale.
    UPDATE ONLY tammarpg.scale_credit c SET remaining=c.remaining-1
    WHERE c.lane_id=p_lane AND c.shard=p_shard AND c.remaining>0
      AND c.valid_from<=statement_timestamp() AND c.valid_until>statement_timestamp()
    RETURNING c.valid_from,c.valid_until,clock_timestamp() INTO lo,hi,admitted;
    IF FOUND AND (admitted<lo OR admitted>=hi OR admitted<due OR admitted>=until_at) THEN
        UPDATE ONLY tammarpg.scale_credit c SET remaining=c.remaining+1
        WHERE c.lane_id=p_lane AND c.shard=p_shard;
        IF admitted<due OR admitted>=until_at THEN RETURN NEXT; RETURN; END IF;
        admitted:=NULL;
    END IF;
    IF admitted IS NULL THEN
        SELECT a.granted,a.admitted_at INTO STRICT granted,admitted
        FROM tammarpg._scale_take(p_lane,p_shard,1,due,until_at) a;
        IF granted=0 THEN RETURN NEXT; RETURN; END IF;
    END IF;
    receipt:=tammarpg._uuid7();
    ack_due_at:=admitted+p_timeout;
    IF ack_due_at<=admitted THEN RAISE invalid_parameter_value; END IF;
    UPDATE tammarpg.s1_job j SET issued_at=admitted,receipt=s1_turn.receipt,ack_due_at=s1_turn.ack_due_at
    FROM tammarpg.s1_body b
    WHERE j.shard=p_shard AND j.ctid=pos AND j.receipt IS NULL
      AND b.slot=bucket AND b.event_id=selected_id
    RETURNING j.event_id,b.payload,j.scheduled_at,j.expires_at,j.ctid
    INTO STRICT event_id,payload,scheduled_at,expires_at,hint;
    RETURN NEXT;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.s1_put(bigint,uuid,bytea,timestamptz,interval),tammarpg.s1_ack(uuid,uuid),
 tammarpg.s1_fail(uuid,uuid,text),tammarpg.s1_turn(bigint,integer,boolean,uuid,uuid,interval,tid) FROM PUBLIC;

-- Shares s1_put's ID ledger, shards and worker API; returns one result per input.
CREATE OR REPLACE FUNCTION tammarpg.s1_put_batch(
    p_lane bigint,p_ids uuid[],p_payloads bytea[],p_at timestamptz[] DEFAULT NULL,p_ttl interval DEFAULT NULL
) RETURNS boolean[] LANGUAGE plpgsql SECURITY DEFINER
SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    n integer:=cardinality(p_ids);
    t timestamptz:=statement_timestamp();
    ahead_ms bigint:=floor(extract(epoch FROM t+interval '5 minutes')*1000);
    cold boolean;
    signatures bytea[];
    fresh uuid[];
    slots timestamptz[];
    historical uuid[];
    ok boolean;
    expired_key boolean;
    missing timestamptz[];
    h timestamptz;
    mask boolean[];
BEGIN
    IF p_lane IS NULL OR n IS NULL OR n NOT BETWEEN 1 AND 1000
       OR cardinality(p_payloads) IS DISTINCT FROM n OR (p_at IS NOT NULL AND cardinality(p_at)<>n)
       OR array_ndims(p_ids)<>1 OR array_ndims(p_payloads)<>1 OR array_ndims(p_at)<>1
       OR array_position(p_payloads,NULL) IS NOT NULL
       OR (SELECT count(DISTINCT id) FROM unnest(p_ids) id)<>n
       OR NOT isfinite(p_ttl) OR p_ttl<=interval '0' OR extract(year FROM p_ttl)<>0 OR extract(month FROM p_ttl)<>0
       OR EXISTS(SELECT FROM unnest(p_at) v WHERE NOT isfinite(v) OR NOT isfinite(v+p_ttl)) THEN
        RAISE EXCEPTION 'expected 1..1000 distinct IDs, bodies and optional UTC schedules' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 's1_put_batch requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    SELECT CASE WHEN l.hibernate THEN tammarpg._still_cold(l.quota_keys) ELSE false END INTO cold
        FROM tammarpg.lane l WHERE l.lane_id=p_lane AND l.accepting FOR KEY SHARE;
    IF NOT FOUND THEN
        PERFORM tammarpg._check_group_publish(p_lane);
        RAISE foreign_key_violation USING MESSAGE='missing queue lane';
    END IF;
    IF p_ttl IS NOT NULL AND EXISTS (SELECT FROM unnest(p_at) v WHERE v+p_ttl<t) THEN
        LOCK TABLE ONLY tammarpg.s1_body IN ROW EXCLUSIVE MODE;
    END IF;
    -- Hash once so payloads stay out of the ordered insert and retries don't index the array.
    signatures:=ARRAY(SELECT sha256(unnest(p_payloads)));
    -- Acquire overlapping unique keys in a common order. Do not write a
    -- payload until the active and compacted versions have been reconciled.
    WITH added AS (
        INSERT INTO tammarpg.s1_job(shard,lane_id,event_id,scheduled_at,expires_at,slot,signature,hibernated,unordered_v7)
        SELECT get_byte(sha256(uuid_send(i.id)),0)&15,p_lane,i.id,i.due,coalesce(i.due,t)+p_ttl,
               CASE WHEN b.starts_at IS NULL THEN 'infinity'::timestamptz ELSE coalesce(i.due,t)+p_ttl END,
               i.sig,cold,tammarpg._s1_id_ms(i.id)>ahead_ms
        FROM unnest(p_ids,signatures,p_at) i(id,sig,due)
        LEFT JOIN tammarpg.s1_hour b ON b.starts_at=date_trunc('hour',coalesce(i.due,t)+p_ttl)
        ORDER BY i.id ON CONFLICT(event_id) DO NOTHING
        RETURNING event_id,slot
    ) SELECT coalesce(array_agg(event_id),'{}'),array_agg(slot) INTO fresh,slots FROM added;

    -- Read the fence in a fresh snapshot after waiting for other writers
    -- or the history compactor. Only wholly new UUIDv7s can skip reconciliation.
    IF cardinality(fresh)=n AND EXISTS (
        SELECT FROM tammarpg.s1_floor f WHERE f.singleton AND NOT EXISTS (
            SELECT FROM unnest(p_ids) id WHERE tammarpg._s1_id_ms(id) NOT BETWEEN greatest(0,f.first_v7_ms) AND ahead_ms OR id<=f.max_v7
        )
    ) THEN
        mask:=array_fill(true,ARRAY[n]);
    ELSE
        WITH checks AS MATERIALIZED (
            SELECT i.id,i.due,i.sig,i.ord,a.id IS NOT NULL AS won,tammarpg._s1_id_ms(i.id) AS ms,
                   f.max_v7,f.first_v7_ms
            FROM unnest(p_ids,p_at,signatures) WITH ORDINALITY i(id,due,sig,ord)
            LEFT JOIN unnest(fresh) a(id) USING(id) CROSS JOIN tammarpg.s1_floor f WHERE f.singleton
        ), matched AS (
            SELECT i.*,o.event_id AS prev,o.lane_id AS old_lane,o.scheduled_at AS old_due,o.signature AS old_sig
            FROM checks i LEFT JOIN LATERAL (
                SELECT j.event_id,j.lane_id,j.scheduled_at,j.signature FROM tammarpg.s1_job j WHERE NOT i.won AND j.event_id=i.id
                UNION ALL
                SELECT r.event_id,r.lane_id,r.scheduled_at,r.signature FROM tammarpg.s1_recent r
                  WHERE (i.ms<0 OR i.id<=i.max_v7) AND r.event_id=i.id
                    AND r.closed_hour>=CASE WHEN i.ms<0 THEN '-infinity'::timestamptz
                                          ELSE to_timestamp((i.ms/3600000)*3600) END
                LIMIT 1
            ) o ON true
        )
        SELECT array_agg(won AND prev IS NULL ORDER BY ord),
            array_agg(id) FILTER (WHERE won AND prev IS NOT NULL),
            bool_and(CASE WHEN prev IS NULL THEN won ELSE old_lane=p_lane AND old_due IS NOT DISTINCT FROM due
                                                   AND old_sig=sig END),
            bool_or(prev IS NULL AND ms BETWEEN 0 AND ahead_ms AND ms<first_v7_ms)
          INTO mask,historical,ok,expired_key FROM matched;
        IF ok IS DISTINCT FROM true OR expired_key OR cardinality(mask)<>n THEN
            RAISE EXCEPTION 'event ID conflict or retired UUIDv7 in batch' USING ERRCODE='22023';
        END IF;
        IF historical IS NOT NULL THEN
            DELETE FROM tammarpg.s1_job WHERE event_id=ANY(historical);
        END IF;
        IF cardinality(fresh)=coalesce(cardinality(historical),0) THEN RETURN mask; END IF;
    END IF;
    -- Bound partition DDL per call; remaining schedules use cold storage like unprepared hours.
    IF p_at IS NOT NULL AND p_ttl IS NOT NULL AND array_position(slots,'infinity'::timestamptz) IS NOT NULL THEN
        SELECT array_agg(DISTINCT date_trunc('hour',j.expires_at)) INTO missing
        FROM tammarpg.s1_job j WHERE j.event_id=ANY(fresh) AND j.slot='infinity'
            AND j.scheduled_at IS NOT NULL AND j.expires_at>=t;
        IF missing IS NOT NULL THEN
            FOREACH h IN ARRAY missing[1:8] LOOP PERFORM tammarpg.prepare_s1_hours(h,1); END LOOP;
            UPDATE tammarpg.s1_job SET slot=expires_at WHERE event_id=ANY(fresh) AND slot='infinity'
                AND scheduled_at IS NOT NULL AND expires_at>=t
                AND date_trunc('hour',expires_at)=ANY(missing[1:8]);
            -- Keep slots aligned with fresh, including deleted replays.
            SELECT array_agg(j.slot ORDER BY a.ord) INTO slots
            FROM unnest(fresh) WITH ORDINALITY a(id,ord)
            LEFT JOIN tammarpg.s1_job j ON j.event_id=a.id;
        END IF;
    END IF;
    INSERT INTO tammarpg.s1_body(slot,event_id,payload)
    SELECT a.slot,i.id,i.body
    FROM (SELECT unnest(p_ids) AS id,unnest(p_payloads) AS body,unnest(mask) AS won) i
    JOIN unnest(fresh,slots) a(id,slot) USING(id)
    WHERE i.won;
    RETURN mask;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.s1_put_batch(bigint,uuid[],bytea[],timestamptz[],interval) FROM PUBLIC;
