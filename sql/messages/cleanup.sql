-- Claims check expiry independently of index cleanup.
CREATE FUNCTION tammarpg.expire_s1_index(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE n integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN
        RAISE EXCEPTION 'expected 1..50000 rows' USING ERRCODE='22023';
    END IF;
    WITH todo AS MATERIALIZED (
        SELECT j.shard,j.event_id FROM tammarpg.s1_job j
        WHERE j.receipt IS NULL AND NOT j.expired AND NOT j.trimmed
          AND j.expires_at<=statement_timestamp()
        ORDER BY j.expires_at LIMIT p_limit FOR NO KEY UPDATE SKIP LOCKED
    )
    UPDATE tammarpg.s1_job j SET expired=true FROM todo t
    WHERE j.shard=t.shard AND j.event_id=t.event_id;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

-- Compact only terminal IDs whose bodies have retired. Delete and append history atomically.
-- Treat p_after as a scan hint and recheck locks and eligibility each time.
CREATE FUNCTION tammarpg._compact_s1_chunk(
    p_limit integer, p_after tid, OUT moved integer, OUT next_pos tid
)
RETURNS record LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
SET plan_cache_mode=force_custom_plan SET enable_seqscan=off SET enable_bitmapscan=on AS $$
DECLARE
    batch tammarpg.s1_recent[];
    hours timestamptz[];
    lo timestamptz;
    hi timestamptz;
    newest uuid;
    tab text;
    cutoff timestamptz;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN
        RAISE EXCEPTION 'expected 1..50000 rows' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    moved:=0;
    IF NOT pg_try_advisory_xact_lock(170525,104) THEN RETURN; END IF;
    -- Continue a TID range scan without rebuilding a BRIN bitmap.
    IF p_after IS NOT NULL THEN
        PERFORM set_config('enable_bitmapscan','off',true);
    END IF;
    -- Use a fixed cutoff for planning and recheck it against newly prepared hours.
    cutoff:=date_trunc('hour',statement_timestamp());
    WITH todo AS MATERIALIZED (
        SELECT j.ctid AS pos
        FROM tammarpg.s1_job j
        WHERE (p_after IS NULL OR j.ctid>p_after)
          AND (j.acked_at IS NOT NULL OR (j.receipt IS NULL AND j.expired AND j.expires_at<=statement_timestamp()))
          AND NOT j.unordered_v7 AND (j.slot<cutoff OR j.trimmed)
          AND (j.trimmed OR NOT EXISTS (
              SELECT FROM tammarpg.s1_hour h WHERE h.starts_at=date_trunc('hour',j.slot)
          ))
        LIMIT p_limit FOR UPDATE OF j SKIP LOCKED
    ), closed AS (
        DELETE FROM tammarpg.s1_job j USING todo t WHERE j.ctid=t.pos
        RETURNING j.event_id,j.receipt,j.scheduled_at,j.lane_id,
            greatest(j.created_at,coalesce(j.acked_at,j.expires_at)) AS finished,
            j.signature,tammarpg._s1_id_ms(j.event_id) AS id_ms
    ), entries AS (
        SELECT c.*,date_trunc('hour',greatest(c.finished,
               to_timestamp(nullif(c.id_ms,-1)/1000))) AS bucket FROM closed c
    )
    SELECT array_agg(ROW(e.event_id,e.receipt,e.scheduled_at,e.lane_id,e.bucket,e.signature)::tammarpg.s1_recent),
           array_agg(DISTINCT e.bucket),
           (max(e.event_id::text COLLATE "C") FILTER (WHERE e.id_ms>=0))::uuid,
           (SELECT t.pos FROM todo t ORDER BY t.pos DESC LIMIT 1)
      INTO batch,hours,newest,next_pos FROM entries e;
    IF batch IS NULL THEN RETURN; END IF;
    FOREACH lo IN ARRAY hours LOOP
        IF NOT EXISTS (SELECT FROM tammarpg.s1_history_hour WHERE closed_hour=lo) THEN
            hi:=lo+interval '1 hour';
            tab:='s1_r' || (extract(epoch FROM lo)::bigint/3600)::text;
            EXECUTE format('CREATE TABLE tammarpg.%I (LIKE tammarpg.s1_recent INCLUDING ALL,
                PRIMARY KEY(event_id), CHECK (closed_hour >= %L AND closed_hour < %L))',tab,lo,hi);
            EXECUTE format('ALTER TABLE tammarpg.s1_recent ATTACH PARTITION tammarpg.%I
                FOR VALUES FROM (%L) TO (%L)',tab,lo,hi);
            EXECUTE format('REVOKE ALL ON TABLE tammarpg.%I FROM PUBLIC',tab);
            INSERT INTO tammarpg.s1_history_hour VALUES (lo,format('tammarpg.%I',tab)::regclass);
        END IF;
    END LOOP;
    INSERT INTO tammarpg.s1_recent SELECT * FROM unnest(batch);
    GET DIAGNOSTICS moved=ROW_COUNT;
    IF moved<>cardinality(batch) THEN RAISE EXCEPTION 'incomplete history move'; END IF;
    -- The deletion, new history and upper bound become visible together.
    IF newest IS NOT NULL THEN
        UPDATE tammarpg.s1_floor SET max_v7=greatest(max_v7,newest) WHERE singleton;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing replay boundary'; END IF;
    END IF;
    RETURN;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._compact_s1_chunk(integer,tid) FROM PUBLIC;

CREATE FUNCTION tammarpg.compact_s1_history(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT c.moved FROM tammarpg._compact_s1_chunk(p_limit,NULL) c
$$;

-- A future-skewed key stays under the active primary key. That key still
-- validates retries and late ACKs without influencing the ordered replay fence.
CREATE FUNCTION tammarpg.prune_s1_unordered_history(p_hours integer,p_limit integer)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' AS $$
DECLARE n integer;
BEGIN
    IF p_hours IS NULL OR p_hours NOT BETWEEN 24 AND 876000
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 10000 THEN
        RAISE invalid_parameter_value;
    END IF;
    WITH old AS MATERIALIZED (
        SELECT j.event_id FROM tammarpg.s1_job j
        WHERE j.unordered_v7
          AND greatest(j.created_at,coalesce(j.acked_at,j.expires_at))<
              date_trunc('hour',statement_timestamp())-make_interval(hours=>p_hours)
          AND (j.acked_at IS NOT NULL OR (j.receipt IS NULL AND j.expired))
          AND (j.trimmed OR (j.slot<>'infinity' AND NOT EXISTS (
              SELECT FROM tammarpg.s1_hour h WHERE h.starts_at=date_trunc('hour',j.slot))))
        ORDER BY greatest(j.created_at,coalesce(j.acked_at,j.expires_at))
        LIMIT p_limit FOR UPDATE SKIP LOCKED
    )
    DELETE FROM tammarpg.s1_job j USING old o WHERE j.event_id=o.event_id;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.prune_s1_unordered_history(integer,integer) FROM PUBLIC;

-- Repeat full cleanup chunks within budget. Stop on an unsuccessful DROP.
CREATE PROCEDURE tammarpg.maintain_s1_bodies(p_keep integer,p_keep_all boolean)
LANGUAGE plpgsql AS $$
DECLARE
    stop_at timestamptz:=clock_timestamp()+interval '8 seconds';
    n integer;
    saved integer;
    retired boolean;
BEGIN
    IF p_keep IS NULL OR p_keep NOT BETWEEN 0 AND 87600 OR p_keep_all IS NULL
       OR current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'expected 0..87600 hours, boolean and READ COMMITTED' USING ERRCODE='22023';
    END IF;
    LOOP
        n:=tammarpg.expire_s1_index(5000);
        COMMIT;
        EXIT WHEN n<5000 OR clock_timestamp()>=stop_at;
        PERFORM pg_sleep(0.002);
    END LOOP;
    LOOP
        SELECT r.preserved,r.dropped INTO saved,retired FROM tammarpg.retire_s1_hour(p_keep,2000) r;
        COMMIT;
        EXIT WHEN (coalesce(saved,0)=0 AND NOT coalesce(retired,false)) OR clock_timestamp()>=stop_at;
        PERFORM pg_sleep(0.002);
    END LOOP;
    LOOP
        n:=tammarpg.prune_s1_future_bodies(p_keep,5000);
        COMMIT;
        EXIT WHEN n<5000 OR clock_timestamp()>=stop_at;
        PERFORM pg_sleep(0.002);
    END LOOP;
    IF p_keep_all THEN
        LOOP
            n:=tammarpg.prune_s1_cold(p_keep,5000);
            COMMIT;
            EXIT WHEN n<5000 OR clock_timestamp()>=stop_at;
            PERFORM pg_sleep(0.002);
        END LOOP;
    END IF;
END
$$;
REVOKE ALL ON PROCEDURE tammarpg.maintain_s1_bodies(integer,boolean) FROM PUBLIC;

-- One observation per automatic run. The foreground never reads or writes
-- this table. Only an unfinished run can seed the next chunk size.
CREATE TABLE tammarpg.s1_compaction (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    finished_at timestamptz NOT NULL,
    elapsed_ms integer NOT NULL, batches integer NOT NULL,
    moved bigint NOT NULL, pruned bigint NOT NULL,
    peak_chunk integer NOT NULL, next_chunk integer NOT NULL CHECK (next_chunk BETWEEN 1000 AND 10000),
    budget_hit boolean NOT NULL
);
REVOKE ALL ON tammarpg.s1_compaction FROM PUBLIC;

-- Standalone CALL. Each chunk commits before another is selected. A positive
-- p_batches preserves the 5000-row fixed limit for explicit operator caps.
CREATE PROCEDURE tammarpg.maintain_s1_recent(
    p_history_hours integer DEFAULT 24, p_batches integer DEFAULT 0,
    p_keep_hours integer DEFAULT NULL
)
LANGUAGE plpgsql AS $$
DECLARE
    started timestamptz:=clock_timestamp();
    tick timestamptz;
    cost_ms integer;
    chunk integer:=5000;
    peak integer:=0;
    transferred integer;
    unordered_count integer;
    more_unordered boolean:=true;
    retired boolean;
    after_pos tid;
    next_pos tid;
    trimmed integer:=0;
    moved_total bigint:=0;
    pruned_total bigint:=0;
    rounds integer:=0;
    hit boolean:=false;
    more_cold boolean:=p_keep_hours IS NOT NULL;
BEGIN
    IF p_history_hours IS NULL OR p_history_hours NOT BETWEEN 24 AND 876000
       OR p_batches IS NULL OR p_batches NOT BETWEEN 0 AND 10000
       OR (p_keep_hours IS NOT NULL AND p_keep_hours NOT BETWEEN 0 AND 87600) THEN
        RAISE EXCEPTION 'invalid history hours, batches or grace period' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'run maintenance in READ COMMITTED';
    END IF;
    IF p_batches=0 THEN
        -- Reuse the previous observed speed only while catching up.
        SELECT coalesce((SELECT next_chunk FROM tammarpg.s1_compaction
                         WHERE singleton AND budget_hit),2500) INTO chunk;
    END IF;
    LOOP
        tick:=clock_timestamp();
        peak:=greatest(peak,chunk);
        rounds:=rounds+1;
        IF more_cold THEN
            BEGIN
                trimmed:=tammarpg.prune_s1_cold(p_keep_hours,chunk);
            EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
                trimmed:=0;
                RAISE WARNING 'S1 fallback body cleanup deferred by a concurrent transaction';
            END;
            COMMIT;
            more_cold:=trimmed=chunk;
            pruned_total:=pruned_total+trimmed;
        END IF;
        BEGIN
            SELECT c.moved,c.next_pos INTO transferred,next_pos
            FROM tammarpg._compact_s1_chunk(chunk,after_pos) c;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            transferred:=0;
            RAISE WARNING 'S1 history compaction deferred by a concurrent transaction';
        END;
        COMMIT;
        moved_total:=moved_total+transferred;
        IF more_unordered THEN
            BEGIN
                unordered_count:=tammarpg.prune_s1_unordered_history(p_history_hours,least(chunk,10000));
            EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
                unordered_count:=0;
                RAISE WARNING 'Unordered S1 history cleanup deferred by a concurrent transaction';
            END;
            COMMIT;
            more_unordered:=unordered_count>=chunk;
            pruned_total:=pruned_total+unordered_count;
        END IF;
        -- A short hinted scan never proves the earlier pages are empty.
        -- Revisit the prefix once without a cursor, including any skipped
        -- locks or physical positions reused by other transactions.
        EXIT WHEN transferred<chunk AND NOT more_cold AND NOT more_unordered AND after_pos IS NULL;
        after_pos:=CASE WHEN transferred=chunk AND p_batches=0 THEN next_pos END;
        IF p_batches>0 THEN
            EXIT WHEN rounds>=p_batches;
        ELSE
            -- 1,000..10,000 rows, with hysteresis to avoid oscillation.
            -- Include WAL flush and cold-body cost, not only DELETE time.
            cost_ms:=extract(epoch FROM clock_timestamp()-tick)*1000;
            IF cost_ms<45 THEN
                chunk:=least(10000,chunk*2);
            ELSIF cost_ms>120 THEN
                chunk:=greatest(1000,chunk/2);
            END IF;
            -- Soft limit checked between commits. Leave headroom for other
            -- work in the one-minute schedule. No count(*) or queue scans
            -- just to estimate demand. A busy or locked tail is retried.
            IF clock_timestamp()>=started+interval '40 seconds' OR rounds>=10000 THEN
                hit:=true;
                EXIT;
            END IF;
            PERFORM pg_sleep(least(0.01,greatest(0.001,cost_ms/10000.0))::double precision);
        END IF;
    END LOOP;
    -- The floor is monotonic. Retire only consecutive oldest hours, with a
    -- separate transaction for each drop so each exclusive lock stays short.
    LOOP
        BEGIN
            SELECT r.dropped INTO retired FROM tammarpg.retire_s1_history_hour(p_history_hours) r;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            retired:=false;
        END;
        COMMIT;
        EXIT WHEN NOT coalesce(retired,false) OR clock_timestamp()>=started+interval '42 seconds';
    END LOOP;

    IF p_batches=0 THEN
        INSERT INTO tammarpg.s1_compaction(finished_at,elapsed_ms,batches,moved,pruned,peak_chunk,next_chunk,budget_hit)
        VALUES(clock_timestamp(),extract(epoch FROM clock_timestamp()-started)*1000,
               rounds,moved_total,pruned_total,peak,chunk,hit)
        ON CONFLICT(singleton) DO UPDATE SET
            finished_at=excluded.finished_at,elapsed_ms=excluded.elapsed_ms,batches=excluded.batches,
            moved=excluded.moved,pruned=excluded.pruned,peak_chunk=excluded.peak_chunk,
            next_chunk=excluded.next_chunk,budget_hit=excluded.budget_hit;
    END IF;
END
$$;
REVOKE ALL ON PROCEDURE tammarpg.maintain_s1_recent(integer,integer,integer) FROM PUBLIC;

REVOKE ALL ON FUNCTION tammarpg.expire_s1_index(integer),tammarpg.compact_s1_history(integer) FROM PUBLIC;
