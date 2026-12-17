-- Shared fixed-window quotas with a bounded, transactional balance per shard.
-- The administrative API is owner-only. Claims run in short READ COMMITTED
-- transactions, after locking one candidate. No issuing work outside SQL.

CREATE TABLE tammarpg.scale_credit (
    lane_id bigint NOT NULL REFERENCES tammarpg.lane ON DELETE CASCADE,
    shard smallint NOT NULL CHECK (shard BETWEEN 0 AND 15),
    quantum integer NOT NULL CHECK (quantum BETWEEN 1 AND 65536),
    quota_keys text[] NOT NULL,
    remaining integer NOT NULL DEFAULT 0 CHECK (remaining>=0 AND remaining<quantum),
    valid_from timestamptz,
    valid_until timestamptz,
    retry_at timestamptz,
    PRIMARY KEY(lane_id,shard),
    CHECK (remaining=0 OR (valid_from IS NOT NULL AND valid_until IS NOT NULL AND valid_from<valid_until))
) WITH (fillfactor=65);

-- Serialize with lane policy changes. Discard obsolete credits, never refund
-- an old charge into a potentially different window. Reapplying is a no-op.
CREATE FUNCTION tammarpg.configure_scale(p_lane bigint,p_quantum integer)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE keys text[];
BEGIN
    IF p_lane IS NULL OR p_quantum IS NULL OR p_quantum NOT BETWEEN 1 AND 65536 THEN
        RAISE EXCEPTION 'lane and quantum 1..65536 required' USING ERRCODE='22023';
    END IF;
    -- Serialize first provisioning with group policy changes. A newly
    -- created cache cannot be missed by an in-progress pause or rate edit.
    PERFORM pg_advisory_xact_lock(1634828657,7);
    SELECT l.quota_keys INTO STRICT keys FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR NO KEY UPDATE;
    INSERT INTO tammarpg.scale_credit AS c(lane_id,shard,quantum,quota_keys)
    SELECT p_lane,g,p_quantum,keys FROM generate_series(0,15) g
    ON CONFLICT(lane_id,shard) DO UPDATE SET
        quantum=excluded.quantum,quota_keys=excluded.quota_keys,remaining=0,
        valid_from=NULL,valid_until=NULL,retry_at=NULL
    WHERE c.quantum<>excluded.quantum OR c.quota_keys IS DISTINCT FROM excluded.quota_keys;
END
$$;

CREATE FUNCTION tammarpg._reset_scale() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE tammarpg.scale_credit SET quota_keys=NEW.quota_keys,remaining=0,
        valid_from=NULL,valid_until=NULL,retry_at=NULL WHERE lane_id=NEW.lane_id;
    RETURN NULL;
END
$$;
CREATE TRIGGER reset_scale_after_policy_change AFTER UPDATE OF quota_keys ON tammarpg.lane
FOR EACH ROW WHEN (OLD.quota_keys IS DISTINCT FROM NEW.quota_keys)
EXECUTE FUNCTION tammarpg._reset_scale();

-- Optional group-wide prepaid balance for high fan-out, single-key lanes.
-- It costs 16 rows per enabled group regardless of group cardinality.
CREATE TABLE tammarpg.group_credit (
    group_key text COLLATE "C" REFERENCES tammarpg.quota(quota_key) ON DELETE CASCADE,
    shard smallint NOT NULL CHECK (shard BETWEEN 0 AND 15),
    quantum integer NOT NULL CHECK (quantum BETWEEN 1 AND 65536),
    remaining integer NOT NULL DEFAULT 0 CHECK (remaining>=0 AND remaining<quantum),
    valid_from timestamptz, valid_until timestamptz,
    PRIMARY KEY(group_key,shard),
    CHECK (remaining=0 OR (valid_from IS NOT NULL AND valid_until>valid_from AND valid_until IS NOT NULL))
) WITH (fillfactor=60);
REVOKE ALL ON tammarpg.group_credit FROM PUBLIC;

-- The global ledger is also used by lease workers. Only the refill needs
-- locks on global rows. Charge in the intersection of all aligned windows.
-- A single claim spends at most p_wanted credits and reports its clock sample.
CREATE FUNCTION tammarpg._scale_take(
    p_lane bigint,p_shard integer,p_wanted integer,p_due timestamptz,p_expiry timestamptz
) RETURNS TABLE(granted integer,admitted_at timestamptz)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    c record;
    donor record;
    policy record;
    credit record;
    single_key text;
    shared boolean;
    reserved integer;
    carry integer:=0;
    window_at timestamptz;
    spent bigint;
    keys text[];
    configured boolean;
    requested integer := p_wanted;
    charged integer;
    next_check timestamptz;
    lo timestamptz;
    hi timestamptz;
BEGIN
    IF p_lane IS NULL OR p_shard IS NULL OR p_shard NOT BETWEEN 0 AND 15
        OR p_wanted IS NULL OR p_wanted<1 THEN
        RAISE EXCEPTION 'lane, shard 0..15 and positive request required' USING ERRCODE='22023';
    END IF;
    granted := 0;
    SELECT s.ctid AS pos,s.remaining,s.valid_from,s.valid_until,s.retry_at,s.quantum,s.quota_keys
    INTO c FROM ONLY tammarpg.scale_credit s WHERE s.lane_id=p_lane AND s.shard=p_shard FOR NO KEY UPDATE;
    configured := FOUND;
    IF configured THEN
        admitted_at := clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at THEN RETURN NEXT; RETURN; END IF;
        IF cardinality(c.quota_keys)=0 THEN granted:=p_wanted; RETURN NEXT; RETURN; END IF;
        IF c.remaining>0 AND c.valid_from<=admitted_at AND admitted_at<c.valid_until THEN
            granted := least(p_wanted,c.remaining);
            UPDATE ONLY tammarpg.scale_credit s SET remaining=c.remaining-granted WHERE s.ctid=c.pos;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
            RETURN NEXT; RETURN;
        END IF;
        keys := c.quota_keys;
    ELSE
        SELECT l.quota_keys INTO STRICT keys FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE OF l;
    END IF;

    -- Large fan-out groups usually have a single direct counter and no
    -- preallocation. Lock, read and debit its current tuple without sorting
    -- a one-key array or making a second ledger lookup. Preserve the same
    -- post-lock TTL, pause, clock rollback and window-change checks.
    IF NOT configured AND cardinality(keys)=1 AND array_ndims(keys)=1 THEN
        single_key:=keys[array_lower(keys,1)];
        SELECT g.ctid AS pos,g.remaining,g.quantum,g.valid_from,g.valid_until
          INTO credit FROM ONLY tammarpg.group_credit g WHERE g.group_key=single_key
          AND g.shard=p_shard FOR NO KEY UPDATE;
        shared:=FOUND;
        IF shared AND credit.remaining>0 THEN
            admitted_at:=clock_timestamp();
            IF p_due>admitted_at OR p_expiry<=admitted_at THEN RETURN NEXT; RETURN; END IF;
            IF credit.remaining>=p_wanted AND credit.valid_from<=admitted_at AND admitted_at<credit.valid_until THEN
                granted:=least(credit.remaining,p_wanted);
                UPDATE ONLY tammarpg.group_credit SET remaining=credit.remaining-granted WHERE ctid=credit.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
                RETURN NEXT; RETURN;
            END IF;
        END IF;
        SELECT q.ctid AS pos,q.group_state,q.group_hold_until,q.window_seconds,
               q.window_start,q.capacity,q.used INTO policy
        FROM ONLY tammarpg.quota q WHERE q.quota_key=single_key FOR NO KEY UPDATE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'unknown quota key in %',keys USING ERRCODE='22023';
        END IF;
        admitted_at:=clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at OR
           policy.group_state NOT IN ('ACTIVE','DRAINING') OR
           (policy.group_state IS NOT NULL AND policy.group_hold_until>admitted_at
            AND policy.capacity<9223372036854775807) THEN
            RETURN NEXT; RETURN;
        END IF;
        window_at:=date_bin(make_interval(secs=>policy.window_seconds),admitted_at,'epoch'::timestamptz);
        IF policy.window_start>window_at THEN RETURN NEXT; RETURN; END IF;
        spent:=CASE WHEN policy.window_start=window_at THEN policy.used ELSE 0 END;
        -- A previous single may have left a partial block. Top it up under
        -- the ledger lock if possible. Never carry permits over a boundary.
        IF shared AND credit.valid_from=window_at AND admitted_at<credit.valid_until THEN
            carry:=credit.remaining;
        END IF;
        granted:=carry+greatest(0,least(p_wanted-carry,policy.capacity-spent))::integer;
        IF granted>0 THEN
            reserved:=granted-carry;
            -- No speculation near exhaustion. Whole requests avoid fragmenting blocks.
            IF shared AND policy.capacity-spent>=credit.quantum*16 AND credit.quantum>p_wanted THEN
                reserved:=(credit.quantum/p_wanted)*p_wanted-carry;
            END IF;
            UPDATE ONLY tammarpg.quota SET window_start=window_at,used=spent+reserved WHERE ctid=policy.pos;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
            IF reserved>granted OR carry>0 THEN
                UPDATE ONLY tammarpg.group_credit SET remaining=reserved+carry-granted,valid_from=window_at,
                    valid_until=window_at+make_interval(secs=>policy.window_seconds) WHERE ctid=credit.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
            END IF;
        ELSIF shared THEN
            -- A different slot may still hold unspent permits for this same group.
            -- Never wait for another slot after locking the global ledger.
            SELECT g.ctid AS pos,g.remaining,g.valid_from,g.valid_until INTO donor
            FROM ONLY tammarpg.group_credit g WHERE g.group_key=single_key AND g.remaining>0
              AND g.valid_from=window_at AND admitted_at<g.valid_until
            LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
            IF FOUND THEN
                admitted_at:=clock_timestamp();
                IF p_due>admitted_at OR p_expiry<=admitted_at OR admitted_at<donor.valid_from
                   OR admitted_at>=donor.valid_until THEN RETURN NEXT; RETURN; END IF;
                granted:=least(p_wanted,donor.remaining);
                UPDATE ONLY tammarpg.group_credit SET remaining=donor.remaining-granted WHERE ctid=donor.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
            END IF;
        END IF;
        RETURN NEXT; RETURN;
    END IF;

    IF NOT configured OR c.retry_at IS NULL OR admitted_at>=c.retry_at THEN
        IF cardinality(keys)>0 THEN PERFORM tammarpg.lock_quota_keys(keys); END IF;
        admitted_at := clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at THEN RETURN NEXT; RETURN; END IF;
        IF cardinality(keys)=0 THEN granted:=p_wanted; RETURN NEXT; RETURN; END IF;
        -- Reduce speculative reservations as the tightest quota runs out.
        -- A requested block can still consume all remaining permits directly.
        IF configured AND c.quantum>p_wanted THEN
            SELECT greatest(p_wanted,least(c.quantum,min(
                CASE WHEN q.window_start+make_interval(secs=>q.window_seconds)>admitted_at
                     THEN q.capacity-q.used ELSE q.capacity END
            )/16))::integer INTO requested
            FROM tammarpg.quota q WHERE q.quota_key=ANY(keys);
            requested := (requested/p_wanted)*p_wanted;
        END IF;
        SELECT q.granted,q.retry_at INTO STRICT charged,next_check
        FROM tammarpg._take_locked_quota_at(keys,requested,admitted_at) q;
        granted := least(charged,p_wanted);
        IF NOT configured THEN RETURN NEXT; RETURN; END IF;
        IF charged>granted THEN
            SELECT max(q.window_start),min(q.window_start+make_interval(secs=>q.window_seconds))
            INTO lo,hi FROM tammarpg.quota q WHERE q.quota_key=ANY(keys);
        END IF;
        IF charged>granted OR next_check IS NOT NULL OR c.remaining>0 OR c.retry_at IS NOT NULL THEN
            UPDATE ONLY tammarpg.scale_credit s SET remaining=charged-granted,valid_from=lo,valid_until=hi,
                retry_at=next_check WHERE s.ctid=c.pos;
            IF NOT FOUND THEN RAISE serialization_failure; END IF;
        END IF;
        IF granted>0 THEN RETURN NEXT; RETURN; END IF;
    ELSIF c.remaining>0 AND c.valid_until<=admitted_at THEN
        UPDATE ONLY tammarpg.scale_credit s SET remaining=0,valid_from=NULL,valid_until=NULL WHERE s.ctid=c.pos;
    END IF;

    -- A pause cleared every local balance for this lane. There is
    -- nothing to borrow until resume invalidates the negative cache.
    IF next_check='infinity' OR c.retry_at='infinity' THEN RETURN NEXT; RETURN; END IF;
    -- Shared capacity is exhausted. Spend a balance already paid by this
    -- same lane without blocking the owner or acquiring a second quota lock.
    -- SKIP LOCKED also avoids inversion with a concurrent refill or reset.
    SELECT s.ctid AS pos,s.remaining,s.valid_from,s.valid_until INTO donor
    FROM ONLY tammarpg.scale_credit s
    WHERE s.lane_id=p_lane AND s.shard<>p_shard AND s.quota_keys=keys
      AND s.remaining>0 AND s.valid_from<=admitted_at AND admitted_at<s.valid_until
    LIMIT 1 FOR NO KEY UPDATE SKIP LOCKED;
    IF FOUND THEN
        admitted_at := clock_timestamp();
        IF p_due>admitted_at OR p_expiry<=admitted_at OR admitted_at<donor.valid_from
           OR admitted_at>=donor.valid_until THEN RETURN NEXT; RETURN; END IF;
        granted := least(p_wanted,donor.remaining);
        UPDATE ONLY tammarpg.scale_credit s SET remaining=donor.remaining-granted WHERE s.ctid=donor.pos;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
    END IF;
    RETURN NEXT;
END
$$;

REVOKE ALL ON TABLE tammarpg.scale_credit FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg.configure_scale(bigint,integer),tammarpg._reset_scale(),
    tammarpg._scale_take(bigint,integer,integer,timestamptz,timestamptz) FROM PUBLIC;
