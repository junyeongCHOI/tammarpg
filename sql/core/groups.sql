-- Only policy edits take the group administration lock.

-- Keep vetoes off the common path.
CREATE INDEX lane_publish_veto ON tammarpg.lane(lane_id) WHERE NOT accepting;
CREATE INDEX lane_groups_idx ON tammarpg.lane USING gin(quota_keys);

CREATE VIEW tammarpg.group_info AS
SELECT quota_key AS group_key,group_state AS state,
       nullif(capacity,9223372036854775807::bigint) AS capacity,window_seconds,
       CASE WHEN window_start+make_interval(secs=>window_seconds)>statement_timestamp()
            THEN used ELSE 0::bigint END AS used,window_start,CASE WHEN capacity<9223372036854775807 AND group_hold_until>statement_timestamp()
                           THEN group_hold_until END AS hold_until
FROM tammarpg.quota WHERE group_state IS NOT NULL;

CREATE VIEW tammarpg.group_members AS
SELECT l.lane_id,q.quota_key AS group_key FROM tammarpg.lane l
JOIN tammarpg.quota q ON l.quota_keys @> ARRAY[q.quota_key] AND q.group_state IS NOT NULL;

-- Compute the publish veto per lane, including direct owner inserts.
CREATE FUNCTION tammarpg._group_admin() RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'group management requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    PERFORM pg_advisory_xact_lock(1634828657,7);
END
$$;

CREATE FUNCTION tammarpg._group_lane() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM tammarpg._group_admin();
    NEW.accepting:=NOT EXISTS (SELECT FROM tammarpg.quota q WHERE q.quota_key=ANY(NEW.quota_keys)
                          AND q.group_state IN ('STOPPED','CANCELLED','DRAINING'));
    RETURN NEW;
END
$$;
CREATE TRIGGER group_lane_insert BEFORE INSERT ON tammarpg.lane
FOR EACH ROW WHEN (cardinality(NEW.quota_keys)>0 OR NOT NEW.accepting)
EXECUTE FUNCTION tammarpg._group_lane();
CREATE TRIGGER group_lane_policy BEFORE UPDATE OF quota_keys ON tammarpg.lane
FOR EACH ROW EXECUTE FUNCTION tammarpg._group_lane();

CREATE FUNCTION tammarpg._check_group_publish(p_lane bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE ok boolean;
BEGIN
    SELECT l.accepting INTO ok FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE;
    IF NOT ok THEN
        RAISE EXCEPTION 'lane % is closed to publishing',p_lane USING ERRCODE='55000';
    END IF;
END
$$;

-- Lease APIs must not delay a grouped job until an obsolete quota boundary.
CREATE FUNCTION tammarpg._has_groups(p_lane bigint) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS(SELECT FROM tammarpg.lane l JOIN tammarpg.quota q ON q.quota_key=ANY(l.quota_keys)
        WHERE l.lane_id=p_lane AND (q.group_state IS NOT NULL OR EXISTS
            (SELECT FROM tammarpg.lane peer JOIN tammarpg.quota g ON g.quota_key=ANY(peer.quota_keys)
             WHERE peer.quota_keys @> ARRAY[q.quota_key] AND g.group_state IS NOT NULL)))
$$;

CREATE FUNCTION tammarpg._group_seconds(p_window interval,p_capacity bigint) RETURNS integer
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
DECLARE n numeric:=extract(epoch FROM p_window);
BEGIN
    IF n IS NULL OR NOT isfinite(p_window) OR extract(year FROM p_window)<>0 OR extract(month FROM p_window)<>0
       OR n NOT BETWEEN 1 AND 2147483647 OR n<>trunc(n)
       OR p_capacity<=0 OR p_capacity=9223372036854775807 THEN
        RAISE EXCEPTION 'expected positive whole seconds and a positive capacity below 2^63-1 or NULL'
            USING ERRCODE='22023';
    END IF;
    RETURN n::integer;
END
$$;

CREATE FUNCTION tammarpg.create_group(p_key text,p_capacity bigint DEFAULT NULL,
    p_window interval DEFAULT interval '1 second') RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    seconds integer:=tammarpg._group_seconds(p_window,p_capacity);
    cap bigint:=coalesce(p_capacity,9223372036854775807::bigint);
BEGIN
    -- Match the SDK's trim() and control-character checks regardless of locale.
    IF p_key IS NULL OR octet_length(p_key) NOT BETWEEN 1 AND 256
       OR p_key COLLATE "C" ~ U&'[[:cntrl:]\0080-\009F]'
       OR p_key COLLATE "C" <> btrim(p_key,
            U&' \00A0\1680\2000\2001\2002\2003\2004\2005\2006\2007\2008\2009\200A\2028\2029\202F\205F\3000\FEFF') THEN
        RAISE EXCEPTION 'expected a group key of 1..256 UTF-8 bytes without surrounding whitespace or control characters'
            USING ERRCODE='22023';
    END IF;
    PERFORM tammarpg._group_admin();
    -- Explicit, same-policy adoption of a quota key preserves its charges.
    PERFORM tammarpg.set_quota(p_key,seconds,cap);
    UPDATE tammarpg.quota SET group_state='ACTIVE' WHERE quota_key=p_key AND group_state IS NULL;
END
$$;

-- Refund shared credits only while their original quota windows remain valid.
DO $view$
DECLARE ddl text:='CREATE VIEW tammarpg._group_balances AS
    SELECT lane_id,quota_keys,remaining,valid_from,valid_until FROM tammarpg.scale_credit';
    routes text:='CREATE VIEW tammarpg._group_routes AS
        SELECT lane_id,quota_keys FROM tammarpg.scale_credit WHERE shard=0';
BEGIN
    -- configure_scale provisions all 16 shards together. One representative
    -- per configured lane also covers an empty cache racing its first refill.
    CREATE INDEX IF NOT EXISTS scale_credit_groups ON tammarpg.scale_credit USING gin(quota_keys) WHERE shard=0;
    IF to_regclass('tammarpg.lane_reserve') IS NOT NULL THEN
        CREATE INDEX IF NOT EXISTS lane_reserve_groups ON tammarpg.lane_reserve USING gin(quota_keys);
        routes:=routes||' UNION ALL SELECT lane_id,quota_keys FROM tammarpg.lane_reserve';
        ddl:=ddl||' UNION ALL SELECT lane_id,quota_keys,remaining,valid_from,valid_until FROM tammarpg.lane_reserve';
    END IF;
    EXECUTE ddl;
    EXECUTE routes;
END
$view$;

CREATE FUNCTION tammarpg._settle_groups(ids bigint[]) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE t timestamptz; peers bigint[]; refund_keys text[];
BEGIN
    IF coalesce(cardinality(ids),0)=0 THEN RETURN; END IF;
    -- The admin lock fences cache configuration and membership edits. Consumers
    -- lock at most one local cache before the sorted shared counters.
    IF to_regclass('tammarpg.lane_reserve') IS NOT NULL THEN
        PERFORM FROM tammarpg.lane_reserve r WHERE r.lane_id=ANY(ids) ORDER BY r.lane_id FOR NO KEY UPDATE;
    END IF;
    PERFORM FROM tammarpg.scale_credit c WHERE c.lane_id=ANY(ids)
        ORDER BY c.lane_id,c.shard FOR NO KEY UPDATE;
    IF EXISTS(SELECT FROM tammarpg._group_balances WHERE lane_id=ANY(ids) AND remaining>0) THEN
        -- Lock all lanes sharing the refunded quotas before the counters.
        -- Otherwise a concurrent denial could restore a stale retry_at.
        refund_keys:=ARRAY(SELECT DISTINCT unnest(b.quota_keys) FROM tammarpg._group_balances b
                           WHERE b.lane_id=ANY(ids) AND b.remaining>0);
        peers:=ARRAY(SELECT r.lane_id FROM tammarpg._group_routes r WHERE r.quota_keys && refund_keys
                     EXCEPT SELECT unnest(ids) ORDER BY 1);
        IF cardinality(peers)>0 THEN
            IF to_regclass('tammarpg.lane_reserve') IS NOT NULL THEN
                PERFORM FROM tammarpg.lane_reserve WHERE lane_id=ANY(peers) ORDER BY lane_id FOR NO KEY UPDATE;
                UPDATE tammarpg.lane_reserve SET retry_at=NULL WHERE lane_id=ANY(peers) AND isfinite(retry_at);
            END IF;
            PERFORM FROM tammarpg.scale_credit WHERE lane_id=ANY(peers) ORDER BY lane_id,shard FOR NO KEY UPDATE;
            UPDATE tammarpg.scale_credit SET retry_at=NULL WHERE lane_id=ANY(peers) AND isfinite(retry_at);
        END IF;
        PERFORM FROM tammarpg.quota q WHERE q.quota_key=ANY(refund_keys)
            ORDER BY q.quota_key FOR NO KEY UPDATE;
        t:=clock_timestamp();
        WITH refunds AS (
            SELECT k.key COLLATE "C" AS key,sum(b.remaining) AS units FROM tammarpg._group_balances b
            CROSS JOIN LATERAL unnest(b.quota_keys) k(key)
            WHERE b.lane_id=ANY(ids) AND b.remaining>0 AND t>=b.valid_from AND t<b.valid_until
            GROUP BY k.key COLLATE "C"
        )
        UPDATE tammarpg.quota q SET used=q.used-r.units FROM refunds r
        WHERE q.quota_key=r.key AND t>=q.window_start AND t<q.window_start+make_interval(secs=>q.window_seconds);
    END IF;
    UPDATE tammarpg.scale_credit SET remaining=0,valid_from=NULL,valid_until=NULL,retry_at=NULL
        WHERE lane_id=ANY(ids) AND (remaining>0 OR retry_at IS NOT NULL);
    IF to_regclass('tammarpg.lane_reserve') IS NOT NULL THEN
        UPDATE tammarpg.lane_reserve SET remaining=0,valid_from=NULL,valid_until=NULL,retry_at=NULL
            WHERE lane_id=ANY(ids) AND (remaining>0 OR retry_at IS NOT NULL);
    END IF;
END
$$;

-- Keep ordinary quota dimensions, canonicalize group membership, and
-- invalidate local permits only on a real change. Do not rewrite messages.
CREATE FUNCTION tammarpg.set_lane_groups(p_lane bigint,p_groups text[]) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE old_keys text[]; new_keys text[];
BEGIN
    PERFORM tammarpg._group_admin();
    SELECT quota_keys INTO STRICT old_keys FROM tammarpg.lane WHERE lane_id=p_lane FOR UPDATE;
    IF p_groups IS NULL OR array_ndims(p_groups)>1 OR
        (SELECT count(*) FROM tammarpg.quota WHERE quota_key=ANY(p_groups) AND group_state IS NOT NULL)<>cardinality(p_groups) THEN
        RAISE EXCEPTION 'expected an array of distinct registered groups' USING ERRCODE='22023';
    END IF;
    new_keys:=ARRAY(SELECT k FROM unnest(old_keys) k WHERE NOT EXISTS
        (SELECT FROM tammarpg.quota q WHERE q.quota_key=k AND q.group_state IS NOT NULL))
        || ARRAY(SELECT k FROM unnest(p_groups) k ORDER BY k COLLATE "C");
    IF old_keys IS DISTINCT FROM new_keys THEN
        PERFORM tammarpg._settle_groups(ARRAY[p_lane]);
        UPDATE tammarpg.lane SET quota_keys=new_keys WHERE lane_id=p_lane;
    END IF;
END
$$;
CREATE FUNCTION tammarpg._edit_group(p_lane bigint,p_key text,adding boolean) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE current_keys text[];
BEGIN
    PERFORM tammarpg._group_admin();
    IF NOT EXISTS(SELECT FROM tammarpg.quota WHERE quota_key=p_key AND group_state IS NOT NULL) THEN
        RAISE EXCEPTION 'unknown group %',p_key USING ERRCODE='22023';
    END IF;
    current_keys:=ARRAY(SELECT group_key FROM tammarpg.group_members WHERE lane_id=p_lane AND group_key<>p_key);
    IF adding THEN current_keys:=array_append(current_keys,p_key); END IF;
    PERFORM tammarpg.set_lane_groups(p_lane,current_keys);
END
$$;
CREATE FUNCTION tammarpg.attach_group(p_lane bigint,p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._edit_group(p_lane,p_key,true)
$$;
CREATE FUNCTION tammarpg.detach_group(p_lane bigint,p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._edit_group(p_lane,p_key,false)
$$;

-- The caller holds the group administration lock and has fenced all 16
-- slots before taking any ledger locks. Refund only the matching window.
CREATE FUNCTION tammarpg._refund_group_credit(p_key text) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE started timestamptz; refund bigint;
BEGIN
    SELECT window_start INTO STRICT started FROM tammarpg.quota WHERE quota_key=p_key FOR NO KEY UPDATE;
    WITH balance AS MATERIALIZED (
        SELECT g.remaining AS units FROM tammarpg.group_credit g
        WHERE g.group_key=p_key AND g.valid_from=started AND g.remaining>0
    ) SELECT sum(units) INTO refund FROM balance;
    IF refund>0 THEN
        UPDATE tammarpg.quota SET used=used-refund WHERE quota_key=p_key;
    END IF;
    UPDATE tammarpg.group_credit SET remaining=0,valid_from=NULL,valid_until=NULL
        WHERE group_key=p_key AND remaining>0;
END
$$;

CREATE FUNCTION tammarpg.configure_group_scale(p_key text,p_quantum integer)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM tammarpg._group_admin();
    IF p_quantum IS NULL OR p_quantum NOT BETWEEN 0 AND 65536 OR
       NOT EXISTS (SELECT FROM tammarpg.quota WHERE quota_key=p_key AND group_state IS NOT NULL) THEN
        RAISE EXCEPTION 'expected registered group and quantum 0..65536' USING ERRCODE='22023';
    END IF;
    PERFORM FROM tammarpg.group_credit WHERE group_key=p_key ORDER BY shard FOR NO KEY UPDATE;
    IF FOUND THEN
        -- Retry suppression on a lane must not outlive the refund.
        PERFORM tammarpg._settle_groups(ARRAY(SELECT DISTINCT r.lane_id FROM tammarpg._group_routes r
            WHERE r.quota_keys @> ARRAY[p_key] ORDER BY r.lane_id));
        PERFORM tammarpg._refund_group_credit(p_key);
        DELETE FROM tammarpg.group_credit WHERE group_key=p_key;
    END IF;
    IF p_quantum>0 THEN
        INSERT INTO tammarpg.group_credit(group_key,shard,quantum)
            SELECT p_key,i,p_quantum FROM generate_series(0,15) i;
    END IF;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._refund_group_credit(text),tammarpg.configure_group_scale(text,integer) FROM PUBLIC;

-- One transaction for a state/rate change, including all pre-issued credit.
CREATE FUNCTION tammarpg._change_group(p_key text,p_state text,p_capacity bigint,p_window interval)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    policy tammarpg.quota%ROWTYPE;
    shared boolean;
    ids bigint[];
    seconds integer;
    cap bigint:=coalesce(p_capacity,9223372036854775807::bigint);
    t timestamptz;
    width interval;
BEGIN
    PERFORM tammarpg._group_admin();
    SELECT * INTO policy FROM tammarpg.quota WHERE quota_key=p_key AND group_state IS NOT NULL;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown group %',p_key USING ERRCODE='22023'; END IF;
    IF p_state IS NOT NULL THEN
        IF p_state=policy.group_state THEN RETURN; END IF;
    ELSE
        seconds:=tammarpg._group_seconds(p_window,p_capacity);
        IF cap=policy.capacity AND seconds=policy.window_seconds THEN RETURN; END IF;
    END IF;
    IF policy.group_state='CANCELLED' THEN
        RAISE EXCEPTION 'group % is cancelled',p_key USING ERRCODE='55000';
    END IF;
    -- Publishers lock the route, unbuffered claims lock the ledger,
    -- prepaid claims lock their local caches. Fence only the relevant sets,
    -- always in this order. A soft pause leaves the publish route open.
    IF p_state IS NOT NULL AND
       (policy.group_state IN ('ACTIVE','PAUSED'))<>(p_state IN ('ACTIVE','PAUSED')) THEN
        PERFORM FROM tammarpg.lane l WHERE l.quota_keys @> ARRAY[p_key]
            ORDER BY l.lane_id FOR UPDATE;
    ELSIF p_state IS NOT NULL AND (policy.group_state='PAUSED' OR p_state='PAUSED') THEN
        PERFORM tammarpg._fence_sleep_routes(p_key);
    END IF;
    PERFORM FROM tammarpg.group_credit WHERE group_key=p_key ORDER BY shard FOR NO KEY UPDATE;
    shared:=FOUND;
    ids:=ARRAY(SELECT DISTINCT r.lane_id FROM tammarpg._group_routes r
               WHERE r.quota_keys @> ARRAY[p_key] ORDER BY r.lane_id);
    PERFORM tammarpg._settle_groups(ids);
    IF shared THEN PERFORM tammarpg._refund_group_credit(p_key); END IF;
    IF p_state IS NOT NULL THEN
        UPDATE tammarpg.quota SET group_state=p_state WHERE quota_key=p_key;
        IF p_state='PAUSED' OR policy.group_state='PAUSED' THEN
            PERFORM tammarpg._pause_timer(p_key,p_state='PAUSED');
        END IF;
        IF (policy.group_state IN ('ACTIVE','PAUSED'))<>(p_state IN ('ACTIVE','PAUSED')) THEN
            UPDATE tammarpg.lane l SET accepting=NOT EXISTS (SELECT FROM tammarpg.quota q
                WHERE q.quota_key=ANY(l.quota_keys) AND q.group_state IN ('STOPPED','CANCELLED','DRAINING'))
                WHERE l.quota_keys @> ARRAY[p_key];
        END IF;
    ELSE
        SELECT * INTO STRICT policy FROM tammarpg.quota WHERE quota_key=p_key FOR NO KEY UPDATE;
        IF seconds=policy.window_seconds THEN
            UPDATE tammarpg.quota SET capacity=cap WHERE quota_key=p_key;
        ELSE
            -- A new window cannot reconstruct prior subwindow consumption.
            -- Start at its next boundary, never reopen by toggling the width.
            t:=clock_timestamp();
            width:=make_interval(secs=>seconds);
            UPDATE tammarpg.quota SET capacity=cap,window_seconds=seconds,window_start=NULL,used=0,
                group_hold_until=greatest(group_hold_until,
                    CASE WHEN policy.window_start IS NOT NULL OR policy.group_hold_until>t
                         THEN date_bin(width,t,'epoch'::timestamptz)+width END)
            WHERE quota_key=p_key;
        END IF;
    END IF;
END
$$;

CREATE FUNCTION tammarpg.set_group_rate(p_key text,p_capacity bigint,p_window interval DEFAULT interval '1 second')
RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._change_group(p_key,NULL,p_capacity,p_window)
$$;
CREATE FUNCTION tammarpg.set_group_state(p_key text,p_state text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_state IS NULL OR p_state NOT IN ('ACTIVE','PAUSED','DRAINING','STOPPED','CANCELLED') THEN
        RAISE EXCEPTION 'invalid group state' USING ERRCODE='22023';
    END IF;
    PERFORM tammarpg._change_group(p_key,p_state,NULL,NULL);
END
$$;
CREATE FUNCTION tammarpg.pause_group(p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg.set_group_state(p_key,'PAUSED')
$$;
CREATE FUNCTION tammarpg.resume_group(p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg.set_group_state(p_key,'ACTIVE')
$$;

REVOKE ALL ON TABLE tammarpg.group_info,tammarpg.group_members,tammarpg._group_balances,tammarpg._group_routes FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg._group_admin(),tammarpg._group_lane(),tammarpg._check_group_publish(bigint),
    tammarpg._has_groups(bigint),tammarpg._group_seconds(interval,bigint),tammarpg._settle_groups(bigint[]),
    tammarpg._edit_group(bigint,text,boolean),tammarpg._change_group(text,text,bigint,interval),
    tammarpg.create_group(text,bigint,interval),tammarpg.attach_group(bigint,text),tammarpg.detach_group(bigint,text),
    tammarpg.set_lane_groups(bigint,text[]),tammarpg.set_group_rate(text,bigint,interval),
    tammarpg.set_group_state(text,text),tammarpg.pause_group(text),tammarpg.resume_group(text) FROM PUBLIC;
