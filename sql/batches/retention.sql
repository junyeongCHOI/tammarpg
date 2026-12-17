-- All administrative calls run as the owner, in separate READ COMMITTED
-- transactions. Copy only issued and unresolved items, never the ACK history.
CREATE FUNCTION tammarpg.retire_ttl_hour(p_keep_hours integer, p_limit integer DEFAULT 500)
RETURNS TABLE(starts_at timestamptz, preserved integer, dropped boolean, bytes_released bigint)
LANGUAGE plpgsql SET search_path = pg_catalog,pg_temp SET TimeZone = 'UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h tammarpg.ttl_hour%ROWTYPE;
    hi timestamptz;
    n integer;
    tab text;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600 OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,101) THEN RETURN; END IF;
    SELECT t.* INTO h FROM tammarpg.ttl_hour AS t
    WHERE t.starts_at + make_interval(hours => 1+p_keep_hours) <= clock_timestamp()
    ORDER BY t.starts_at LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN RETURN; END IF;
    starts_at := h.starts_at;
    hi := starts_at + interval '1 hour';
    dropped := false;
    bytes_released := 0;
    -- In-flight and failed messages retain their original receipts. Under
    -- concurrent ACK the locked row either disappears from this predicate
    -- or ACK runs after the archive operation and clears the inline body.
    WITH todo AS MATERIALIZED (
        SELECT j.event_id,j.expires_at FROM tammarpg.once_job j WHERE j.hourly
        AND j.receipt IS NOT NULL AND j.acked_at IS NULL
        AND j.expires_at>=h.starts_at AND j.expires_at<hi
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE tammarpg.once_job j SET hourly=false,payload=d.payload
    FROM todo t JOIN tammarpg.ttl_payload d ON d.expires_at>=h.starts_at AND d.expires_at<hi AND d.expires_at=t.expires_at AND d.id=t.event_id AND NOT d.is_block
    WHERE j.event_id=t.event_id;
    GET DIAGNOSTICS preserved = ROW_COUNT;
    IF preserved < p_limit THEN
        WITH todo AS MATERIALIZED (
            SELECT b.block_id,b.expires_at,b.next_offset FROM tammarpg.once_block b WHERE b.hourly
            AND b.ack_count<b.next_offset AND b.expires_at>=h.starts_at AND b.expires_at<hi
            LIMIT (p_limit-preserved) FOR NO KEY UPDATE SKIP LOCKED
        ), kept AS (
            INSERT INTO tammarpg.block_body(block_id,bodies)
            SELECT t.block_id,d.bodies[1:t.next_offset]
            FROM todo t JOIN tammarpg.ttl_payload d ON d.expires_at>=h.starts_at AND d.expires_at<hi AND d.expires_at=t.expires_at AND d.id=t.block_id AND d.is_block
            RETURNING block_id
        )
        UPDATE tammarpg.once_block b SET hourly=false,trimmed=true FROM kept k WHERE b.block_id=k.block_id;
        GET DIAGNOSTICS n = ROW_COUNT;
        preserved := preserved + n;
    END IF;
    -- Commit the copies before attempting DDL. Queue for at most 15ms on
    -- the parent, so continuous short queries cannot starve maintenance.
    IF preserved > 0 THEN RETURN NEXT; RETURN; END IF;
    tab := 'payload_h' || (extract(epoch FROM h.starts_at)::bigint / 3600)::text;
    IF to_regclass(format('tammarpg.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
        SELECT FROM pg_inherits WHERE inhparent='tammarpg.ttl_payload'::regclass AND inhrelid=h.part
    ) THEN RAISE EXCEPTION 'unrecognized TTL partition'; END IF;
    BEGIN
        LOCK TABLE ONLY tammarpg.ttl_payload IN ACCESS EXCLUSIVE MODE;
        EXECUTE format('LOCK TABLE tammarpg.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF EXISTS (SELECT FROM tammarpg.once_job j WHERE j.hourly AND j.receipt IS NOT NULL AND j.acked_at IS NULL
                   AND j.expires_at>=h.starts_at AND j.expires_at<hi)
           OR EXISTS (SELECT FROM tammarpg.once_block b WHERE b.hourly AND b.ack_count<b.next_offset
                      AND b.expires_at>=h.starts_at AND b.expires_at<hi) THEN
            RAISE lock_not_available;
        END IF;
        bytes_released := pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE tammarpg.%I',tab);
        DELETE FROM tammarpg.ttl_hour t WHERE t.starts_at=h.starts_at;
        dropped := true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released := 0;
    END;
    RETURN NEXT;
END
$$;
-- Out-of-coverage TTLs have inline bodies. Touch
-- only those rows, never all the historical ownership or hourly records.
CREATE FUNCTION tammarpg.prune_inline_ttl(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog,pg_temp AS $$
DECLARE
    cutoff timestamptz;
    singles integer;
    blocks integer;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600 OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    cutoff := date_trunc('hour',clock_timestamp(),'UTC') - make_interval(hours=>p_keep_hours);
    WITH old AS MATERIALIZED (
        SELECT event_id FROM tammarpg.once_job WHERE NOT hourly AND NOT trimmed
        AND receipt IS NULL AND expires_at<cutoff ORDER BY expires_at
        LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE tammarpg.once_job a SET trimmed=true,payload=NULL FROM old WHERE a.event_id=old.event_id;
    GET DIAGNOSTICS singles = ROW_COUNT;
    WITH old AS MATERIALIZED (
        SELECT block_id,next_offset,ack_count FROM tammarpg.once_block WHERE scheduled_at IS NULL AND NOT hourly AND NOT trimmed
        AND next_offset<item_count AND expires_at<cutoff ORDER BY expires_at
        LIMIT (p_limit-singles) FOR NO KEY UPDATE SKIP LOCKED
    ), removed AS (
        DELETE FROM tammarpg.block_body d USING old WHERE d.block_id=old.block_id
        AND old.next_offset=old.ack_count
    ), kept AS (
        UPDATE tammarpg.block_body d SET bodies=d.bodies[1:old.next_offset]
        FROM old WHERE d.block_id=old.block_id AND old.next_offset>old.ack_count
    )
    UPDATE tammarpg.once_block b SET trimmed=true FROM old WHERE b.block_id=old.block_id;
    GET DIAGNOSTICS blocks = ROW_COUNT;
    RETURN singles+blocks;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.retire_ttl_hour(integer,integer),tammarpg.prune_inline_ttl(integer,integer) FROM PUBLIC;

-- Payload cleanup never makes work eligible. Run in short, autocommitted
-- READ COMMITTED calls on the writer. Lifetime of ownership is independent.

-- Only expired, undelivered state rows need this change. It removes an old
-- prefix from the two due indexes without deleting any payload or receipt.
CREATE FUNCTION tammarpg.expire_schedule_index(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    touched integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN
        RAISE EXCEPTION 'expected 1..50000 rows' USING ERRCODE='22023';
    END IF;
    WITH stale AS MATERIALIZED (
        SELECT b.ctid AS pos FROM ONLY tammarpg.once_block b WHERE b.scheduled_at IS NOT NULL
          AND NOT b.schedule_expired AND NOT b.trimmed AND b.next_offset<b.item_count
          AND b.expires_at<=statement_timestamp()
        ORDER BY b.expires_at LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE ONLY tammarpg.once_block b SET schedule_expired=true FROM stale s WHERE s.pos=b.ctid;
    GET DIAGNOSTICS touched=ROW_COUNT;
    RETURN touched;
END
$$;

-- Skip a bucket with live undelivered jobs, even if only one slot remains.
-- A TTL-free backlog holds its own hour open, never subsequent hours.
CREATE FUNCTION tammarpg.retire_schedule_hour(p_keep_hours integer,p_limit integer DEFAULT 500)
RETURNS TABLE(starts_at timestamptz,preserved integer,dropped boolean,bytes_released bigint)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET lock_timeout='15ms' AS $$
DECLARE
    h tammarpg.schedule_hour%ROWTYPE;
    hi timestamptz;
    cutoff timestamptz;
    tab text;
BEGIN
    IF p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600 OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE EXCEPTION 'expected 0..87600 retention hours, 1..10000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF NOT pg_try_advisory_xact_lock(170525,102) THEN RETURN; END IF;
    cutoff := date_trunc('hour',clock_timestamp())-make_interval(hours=>p_keep_hours);
    SELECT t.* INTO h FROM tammarpg.schedule_hour t WHERE t.starts_at<cutoff
    AND NOT EXISTS (
        SELECT FROM tammarpg.once_block b WHERE b.scheduled_at IS NOT NULL
        AND date_bin(interval '1 hour',b.scheduled_at,timestamptz 'epoch')=t.starts_at
        AND NOT b.trimmed AND b.next_offset<b.item_count
        AND coalesce(b.expires_at,'infinity'::timestamptz)>=cutoff
    ) ORDER BY t.starts_at LIMIT 1 FOR UPDATE OF t SKIP LOCKED;
    IF NOT FOUND THEN RETURN; END IF;
    starts_at := h.starts_at;
    hi := starts_at+interval '1 hour';
    dropped := false;
    bytes_released := 0;

    -- A concurrent registration can target this same past hour. Check the
    -- suffix on the locked row as well as in the final exclusive section.
    BEGIN
        WITH todo AS MATERIALIZED (
            SELECT b.block_id,b.scheduled_at,b.next_offset FROM tammarpg.once_block b
            WHERE b.scheduled_at>=h.starts_at AND b.scheduled_at<hi
              AND NOT b.trimmed AND b.ack_count<b.item_count AND b.ack_count<b.next_offset
              AND (b.next_offset=b.item_count OR b.expires_at<cutoff)
            LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
        ), kept AS (
            INSERT INTO tammarpg.block_body(block_id,bodies)
            SELECT t.block_id,d.bodies[1:t.next_offset]
            FROM todo t JOIN tammarpg.schedule_payload d
            ON d.scheduled_at>=h.starts_at AND d.scheduled_at<hi
            AND d.scheduled_at=t.scheduled_at AND d.block_id=t.block_id
            RETURNING block_id
        )
        UPDATE tammarpg.once_block b SET trimmed=true FROM kept k WHERE b.block_id=k.block_id;
        GET DIAGNOSTICS preserved=ROW_COUNT;
    EXCEPTION WHEN lock_not_available THEN
        preserved := 0;
        RETURN NEXT; RETURN;
    END;
    IF preserved>0 THEN RETURN NEXT; RETURN; END IF;

    tab := 'scheduled_h' || (extract(epoch FROM h.starts_at)::bigint / 3600)::text;
    IF to_regclass(format('tammarpg.%I',tab)) IS DISTINCT FROM h.part OR NOT EXISTS (
        SELECT FROM pg_inherits WHERE inhparent='tammarpg.schedule_payload'::regclass AND inhrelid=h.part
    ) THEN RAISE EXCEPTION 'unrecognized schedule partition'; END IF;
    BEGIN
        LOCK TABLE ONLY tammarpg.schedule_payload IN ACCESS EXCLUSIVE MODE;
        EXECUTE format('LOCK TABLE tammarpg.%I IN ACCESS EXCLUSIVE MODE NOWAIT',tab);
        IF EXISTS (
            SELECT FROM tammarpg.once_block b WHERE b.scheduled_at>=h.starts_at AND b.scheduled_at<hi
            AND NOT b.trimmed AND b.ack_count<b.next_offset
        ) OR EXISTS (
            SELECT FROM tammarpg.once_block b WHERE b.scheduled_at IS NOT NULL
            AND date_bin(interval '1 hour',b.scheduled_at,timestamptz 'epoch')=h.starts_at
            AND NOT b.trimmed AND b.next_offset<b.item_count
            AND coalesce(b.expires_at,'infinity'::timestamptz)>=cutoff
        ) THEN
            RAISE lock_not_available;
        END IF;
        bytes_released := pg_total_relation_size(h.part);
        EXECUTE format('DROP TABLE tammarpg.%I',tab);
        DELETE FROM tammarpg.schedule_hour t WHERE t.starts_at=h.starts_at;
        dropped := true;
    EXCEPTION WHEN lock_not_available THEN
        bytes_released := 0;
    END;
    RETURN NEXT;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.expire_schedule_index(integer),tammarpg.retire_schedule_hour(integer,integer) FROM PUBLIC;

-- Optional full-schema history maintenance. No trigger on enqueue, claim or ACK.
-- Every successful once_job ACK has its own time. A block allows late ACKs and
-- has no such timestamp, so start its protection at the first *observation* of
-- a complete block, never at the issue time or the (possibly earlier) timeout.

CREATE INDEX once_ack_history ON tammarpg.once_job(acked_at) WHERE acked_at IS NOT NULL;
-- The original once_expiry index already covers never-issued singles.
CREATE INDEX block_history_pending ON tammarpg.once_block
    ((CASE WHEN next_offset=item_count THEN '-infinity'::timestamptz ELSE expires_at END))
    WHERE history_at IS NULL AND next_offset>0 AND next_offset=ack_count AND (next_offset=item_count OR expires_at IS NOT NULL);
-- A never-issued expiration has a known finish time. Directly index it
-- alongside observed completions to avoid rewriting an expiring row.
CREATE INDEX block_history_closed ON tammarpg.once_block
    (coalesce(history_at,greatest(created_at,expires_at)))
    WHERE history_at IS NOT NULL OR (next_offset=0 AND expires_at IS NOT NULL);
-- All UUIDs in an automatic batch are retired in the same transaction.
CREATE INDEX buffered_event_owner ON tammarpg.buffered_event(block_id);

-- Use only small, separately committed calls by the maintenance role. Never
-- treat failed or unconfirmed deliveries as complete, including late ACKs.
CREATE FUNCTION tammarpg.prune_batch_history(
    p_history_hours integer DEFAULT 24, p_keep_hours integer DEFAULT 1, p_limit integer DEFAULT 5000
) RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE
    t timestamptz := clock_timestamp();
    history_cutoff timestamptz;
    body_cutoff timestamptz;
    n integer := 0;
    m integer;
    ids uuid[];
    hr_ids uuid[];
    hr_times timestamptz[];
    buffered_ids uuid[];
    scheduled_ids uuid[];
    scheduled_times timestamptz[];
    normal_ids uuid[];
    r record;
    items integer := 0;
BEGIN
    IF p_history_hours IS NULL OR (p_history_hours<>0 AND p_history_hours NOT BETWEEN 24 AND 876000)
        OR p_keep_hours IS NULL OR p_keep_hours NOT BETWEEN 0 AND 87600
        OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000
        OR current_setting('transaction_isolation')<>'read committed' THEN
        RAISE invalid_parameter_value;
    END IF;
    IF p_history_hours=0 OR NOT pg_try_advisory_xact_lock(170525,112) THEN RETURN 0; END IF;
    history_cutoff:=t-make_interval(hours=>p_history_hours);
    body_cutoff:=date_trunc('hour',t)-make_interval(hours=>p_keep_hours);

    -- Protect both the retention grace and the dedup interval. Never-issued
    -- messages expire according to their original TTL, even if still sleeping.
    WITH done AS MATERIALIZED (
        SELECT j.ctid AS pos FROM tammarpg.once_job j
        WHERE j.acked_at<=history_cutoff AND (NOT j.hourly OR j.expires_at<body_cutoff)
        ORDER BY j.acked_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), expired AS MATERIALIZED (
        SELECT j.ctid AS pos FROM tammarpg.once_job j
        WHERE j.receipt IS NULL AND j.expires_at IS NOT NULL AND j.created_at<=history_cutoff
          AND j.expires_at<=history_cutoff AND j.expires_at<body_cutoff
        ORDER BY j.expires_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), gone AS (
        DELETE FROM tammarpg.once_job j USING (SELECT pos FROM done UNION ALL SELECT pos FROM expired) s
        WHERE j.ctid=s.pos RETURNING j.event_id,j.hourly,j.expires_at
    )
    SELECT count(*),array_agg(event_id) FILTER (WHERE hourly),array_agg(expires_at) FILTER (WHERE hourly)
    INTO n,hr_ids,hr_times FROM gone;
    -- Ordinarily the whole payload hour was already dropped. Only visit the
    -- payload parent when a due hour still exists, e.g. after a cron outage.
    IF hr_ids IS NOT NULL AND EXISTS (
        SELECT FROM tammarpg.ttl_hour h WHERE h.starts_at<body_cutoff
        AND h.starts_at IN (SELECT date_trunc('hour',x) FROM unnest(hr_times) x)
    ) THEN
        DELETE FROM tammarpg.ttl_payload p USING unnest(hr_ids,hr_times) v(id,expiry)
        WHERE p.expires_at=v.expiry AND p.id=v.id AND NOT p.is_block;
    END IF;

    -- Stage only complete blocks or blocks whose unissued suffix has expired.
    -- The lock ensures that an in-progress claim or ACK wins or is skipped.
    WITH eligible AS MATERIALIZED (
        SELECT b.ctid AS pos FROM tammarpg.once_block b
        WHERE b.history_at IS NULL AND b.next_offset>0 AND b.next_offset=b.ack_count
          AND (b.next_offset=b.item_count OR b.expires_at IS NOT NULL)
          AND (CASE WHEN b.next_offset=b.item_count THEN '-infinity'::timestamptz ELSE b.expires_at END)<=t
        ORDER BY CASE WHEN b.next_offset=b.item_count THEN '-infinity'::timestamptz ELSE b.expires_at END
        LIMIT p_limit FOR UPDATE SKIP LOCKED
    )
    UPDATE tammarpg.once_block b SET history_at=t
    FROM eligible e WHERE b.ctid=e.pos;
    GET DIAGNOSTICS m=ROW_COUNT;
    n:=n+m;

    -- Bound the work by individual messages, not just blocks. Keep all the
    -- receipts for a range together even when it exceeds the remaining slice.
    hr_ids:=NULL;
    hr_times:=NULL;
    FOR r IN SELECT b.block_id,b.item_count,b.buffered,b.hourly,b.scheduled_at,b.expires_at,b.trimmed
        FROM tammarpg.once_block b
        WHERE (b.history_at IS NOT NULL OR (b.next_offset=0 AND b.expires_at IS NOT NULL))
           AND coalesce(b.history_at,greatest(b.created_at,b.expires_at))<=history_cutoff
           AND b.next_offset=b.ack_count
           AND (b.next_offset=b.item_count OR (b.expires_at<=history_cutoff AND b.expires_at<body_cutoff))
           AND (b.scheduled_at IS NULL OR b.scheduled_at<body_cutoff)
           AND (NOT b.hourly OR b.expires_at<body_cutoff)
        ORDER BY coalesce(b.history_at,greatest(b.created_at,b.expires_at)) LIMIT p_limit FOR UPDATE SKIP LOCKED
    LOOP
        ids:=array_append(ids,r.block_id);
        IF r.buffered THEN buffered_ids:=array_append(buffered_ids,r.block_id); END IF;
        IF r.scheduled_at IS NOT NULL THEN
            scheduled_ids:=array_append(scheduled_ids,r.block_id);
            scheduled_times:=array_append(scheduled_times,r.scheduled_at);
        ELSIF r.hourly THEN
            hr_ids:=array_append(hr_ids,r.block_id);
            hr_times:=array_append(hr_times,r.expires_at);
        END IF;
        IF r.trimmed OR (r.scheduled_at IS NULL AND NOT r.hourly) THEN
            normal_ids:=array_append(normal_ids,r.block_id);
        END IF;
        items:=items+r.item_count;
        EXIT WHEN items>=p_limit;
    END LOOP;
    IF ids IS NULL THEN RETURN n; END IF;
    -- A different non-expiring message can pin a scheduled hour indefinitely.
    -- Remove only these completed bodies, before allowing the same IDs again.
    IF scheduled_ids IS NOT NULL AND EXISTS (
        SELECT FROM tammarpg.schedule_hour h WHERE h.starts_at<body_cutoff
        AND h.starts_at IN (SELECT date_trunc('hour',x) FROM unnest(scheduled_times) x)
    ) THEN
        DELETE FROM tammarpg.schedule_payload d USING unnest(scheduled_ids,scheduled_times) v(id,at_time)
        WHERE d.scheduled_at=v.at_time AND d.block_id=v.id;
    END IF;
    IF hr_ids IS NOT NULL AND EXISTS (
        SELECT FROM tammarpg.ttl_hour h WHERE h.starts_at<body_cutoff
        AND h.starts_at IN (SELECT date_trunc('hour',x) FROM unnest(hr_times) x)
    ) THEN
        DELETE FROM tammarpg.ttl_payload p USING unnest(hr_ids,hr_times) v(id,expiry)
        WHERE p.expires_at=v.expiry AND p.id=v.id AND p.is_block;
    END IF;
    IF buffered_ids IS NOT NULL THEN
        DELETE FROM tammarpg.buffered_event WHERE block_id=ANY(buffered_ids);
    END IF;
    IF normal_ids IS NOT NULL THEN
        DELETE FROM tammarpg.block_body WHERE block_id=ANY(normal_ids);
    END IF;
    DELETE FROM tammarpg.block_issue WHERE block_id=ANY(ids);
    DELETE FROM tammarpg.once_block WHERE block_id=ANY(ids);
    RETURN n+items;
END
$$;

CREATE PROCEDURE tammarpg.clean_batch_history(
    p_history_hours integer DEFAULT 24,p_keep_hours integer DEFAULT 1
) LANGUAGE plpgsql AS $$
DECLARE stop_at timestamptz:=clock_timestamp()+interval '10 seconds'; n integer;
BEGIN
    LOOP
        n:=tammarpg.prune_batch_history(p_history_hours,p_keep_hours,5000);
        COMMIT;
        EXIT WHEN n<5000 OR clock_timestamp()>=stop_at;
        PERFORM pg_catalog.pg_sleep(0.002);
    END LOOP;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.prune_batch_history(integer,integer,integer) FROM PUBLIC;
REVOKE ALL ON PROCEDURE tammarpg.clean_batch_history(integer,integer) FROM PUBLIC;
