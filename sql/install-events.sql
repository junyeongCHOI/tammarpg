-- Generated from sql/install.sql by "npm run build:sql"; do not edit.
-- The events-only schema. Run it once as the owner, inside a transaction, with any client.
SELECT set_config('tammarpg.search_path',current_setting('search_path'),true),
    set_config('tammarpg.timezone',current_setting('TimeZone'),true);
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL TIME ZONE 'UTC';
CREATE SCHEMA tammarpg;
REVOKE ALL ON SCHEMA tammarpg FROM PUBLIC;

CREATE TABLE tammarpg.lane (
    lane_id bigint PRIMARY KEY,
    quota_keys text[] NOT NULL DEFAULT ARRAY[]::text[],
    accepting boolean NOT NULL DEFAULT true,
    hibernate boolean NOT NULL DEFAULT false,
    waking boolean NOT NULL DEFAULT false,
    hibernate_due timestamptz,
    hibernate_run timestamptz,
    -- Batches per worker turn, relative to other ready lanes.
    weight smallint NOT NULL DEFAULT 1 CHECK (weight BETWEEN 1 AND 1000)
);

CREATE FUNCTION tammarpg.shard_for(id uuid) RETURNS integer
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT pg_catalog.get_byte(pg_catalog.sha256(pg_catalog.uuid_send(id)),0) & 15
$$;

-- UUIDv7 keeps B-tree inserts at the right edge, cutting full-page images in WAL.
CREATE FUNCTION tammarpg._uuid7() RETURNS uuid
LANGUAGE sql VOLATILE PARALLEL SAFE AS $$
    SELECT overlay(overlay(pg_catalog.gen_random_uuid()::text
        PLACING pg_catalog.concat(
            pg_catalog.lpad(pg_catalog.to_hex(pg_catalog.floor(extract(epoch FROM pg_catalog.statement_timestamp())*1000)::bigint >> 16),8,'0'),'-',
            pg_catalog.lpad(pg_catalog.to_hex(pg_catalog.floor(extract(epoch FROM pg_catalog.statement_timestamp())*1000)::bigint & 65535),4,'0'))
        FROM 1 FOR 13) PLACING '7' FROM 15 FOR 1)::uuid
$$;
REVOKE ALL ON FUNCTION tammarpg._uuid7() FROM PUBLIC;

CREATE FUNCTION tammarpg._deadline(p_now timestamptz, p_duration interval)
RETURNS timestamptz LANGUAGE plpgsql STABLE STRICT SET search_path = pg_catalog, pg_temp AS $$
DECLARE
    deadline timestamptz;
BEGIN
    IF NOT isfinite(p_duration) THEN
        RAISE EXCEPTION 'duration must be finite' USING ERRCODE = '22023';
    END IF;
    deadline := p_now + p_duration;
    IF deadline <= p_now THEN
        RAISE EXCEPTION 'duration must end in the future' USING ERRCODE = '22023';
    END IF;
    RETURN deadline;
END
$$;

-- Each claim, including redelivery, costs one permit per key.
-- Windows align to the Unix epoch using the database clock.

CREATE TABLE tammarpg.quota (
    quota_key text COLLATE "C" PRIMARY KEY
        CHECK (btrim(quota_key) <> '' AND octet_length(quota_key) <= 256),
    window_seconds integer NOT NULL CHECK (window_seconds > 0),
    capacity bigint NOT NULL CHECK (capacity > 0),
    window_start timestamptz,
    used bigint NOT NULL DEFAULT 0,
    group_state text CHECK (group_state IN ('ACTIVE','PAUSED','DRAINING','STOPPED','CANCELLED')),
    group_hold_until timestamptz,
    CHECK (used>=0 AND (group_state IS NOT NULL OR used<=capacity))
) WITH (fillfactor = 70);

-- Idempotent: never resets counters or changes a live policy.
CREATE FUNCTION tammarpg.set_quota(
    i_key text, i_window_seconds integer, i_capacity bigint
) RETURNS void
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    IF i_key IS NULL OR btrim(i_key) = '' OR octet_length(i_key) > 256
       OR i_window_seconds IS NULL OR i_window_seconds < 1
       OR i_capacity IS NULL OR i_capacity < 1 THEN
        RAISE EXCEPTION 'invalid quota key, window length, or capacity'
            USING ERRCODE = '22023';
    END IF;
    INSERT INTO tammarpg.quota (quota_key, window_seconds, capacity)
    VALUES (i_key, i_window_seconds, i_capacity)
    ON CONFLICT (quota_key) DO NOTHING;
    IF NOT EXISTS (
        SELECT 1 FROM tammarpg.quota AS q WHERE q.quota_key = i_key
          AND q.window_seconds = i_window_seconds AND q.capacity = i_capacity
    ) THEN
        RAISE EXCEPTION 'quota % already exists with a different policy', i_key
            USING ERRCODE = '22023';
    END IF;
END
$$;

-- Lock quota rows in bytewise order so concurrent claims cannot deadlock.
CREATE FUNCTION tammarpg.lock_quota_keys(i_keys text[])
RETURNS void LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    v_count integer := coalesce(cardinality(i_keys), 0);
    v_distinct integer;
    v_locked integer;
BEGIN
    IF v_count = 0 THEN RETURN; END IF;
    IF array_ndims(i_keys) <> 1 THEN
        RAISE EXCEPTION 'invalid quota key list' USING ERRCODE = '22023';
    END IF;
    PERFORM q.quota_key FROM tammarpg.quota AS q WHERE q.quota_key = ANY(i_keys)
    ORDER BY q.quota_key FOR NO KEY UPDATE;
    GET DIAGNOSTICS v_locked = ROW_COUNT;
    -- The PK yields one row per distinct valid key; validate input only on a mismatch.
    IF v_locked <> v_count THEN
        IF EXISTS (SELECT 1 FROM unnest(i_keys) AS k(value)
                   WHERE k.value IS NULL OR btrim(k.value) = '' OR octet_length(k.value) > 256) THEN
            RAISE EXCEPTION 'invalid quota key list' USING ERRCODE = '22023';
        END IF;
        SELECT count(DISTINCT k.value COLLATE "C") INTO v_distinct FROM unnest(i_keys) AS k(value);
        IF v_distinct <> v_count THEN
            RAISE EXCEPTION 'quota keys must be unique' USING ERRCODE = '22023';
        END IF;
        RAISE EXCEPTION 'unknown quota key in %', i_keys USING ERRCODE = '22023';
    END IF;
END
$$;

-- The caller locks all keys before sampling p_now.
-- Charges the largest prefix every key allows and returns the next window.
CREATE FUNCTION tammarpg._take_locked_quota_at(
    i_keys text[], i_wanted integer, p_now timestamptz
)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
DECLARE
    v_epoch CONSTANT timestamptz := '1970-01-01 00:00:00+00';
    v_quota tammarpg.quota%ROWTYPE;
    v_seconds integer;
    v_uniform boolean := true;
    v_width interval;
    v_start timestamptz;
    v_next timestamptz;
    v_available bigint;
BEGIN
    IF i_wanted IS NULL OR i_wanted < 1 THEN
        RAISE EXCEPTION 'requested permit count must be positive'
            USING ERRCODE = '22023';
    END IF;
    IF p_now IS NULL OR NOT isfinite(p_now) THEN
        RAISE EXCEPTION 'finite admission timestamp required' USING ERRCODE = '22023';
    END IF;
    granted := i_wanted;
    retry_at := NULL;
    IF coalesce(cardinality(i_keys), 0) = 0 THEN
        RETURN NEXT;
        RETURN;
    END IF;
    FOR v_quota IN SELECT * FROM tammarpg.quota AS q WHERE q.quota_key = ANY(i_keys)
    LOOP
        IF v_quota.group_state IS NOT NULL THEN
            IF v_quota.group_state NOT IN ('ACTIVE','DRAINING') THEN
                granted:=0; retry_at:='infinity'; RETURN NEXT; RETURN;
            ELSIF v_quota.group_hold_until>p_now AND v_quota.capacity<9223372036854775807 THEN
                granted:=0; retry_at:=v_quota.group_hold_until; RETURN NEXT; RETURN;
            END IF;
        END IF;
        IF v_seconds IS DISTINCT FROM v_quota.window_seconds THEN
            IF v_seconds IS NOT NULL THEN v_uniform := false; END IF;
            v_seconds := v_quota.window_seconds;
            v_width := make_interval(secs => v_seconds);
            v_start := date_bin(v_width, p_now, v_epoch);
        END IF;
        v_next := v_start + v_width;
        IF v_quota.window_start > v_start THEN
            -- Clock moved backwards: never reopen a past window.
            v_available := 0;
            v_next := v_quota.window_start;
            IF v_quota.used >= v_quota.capacity THEN
                v_next := v_next + v_width;
            END IF;
        ELSIF v_quota.window_start = v_start THEN
            v_available := greatest(0,v_quota.capacity - v_quota.used);
        ELSE
            v_available := v_quota.capacity;
        END IF;
        IF v_available < granted THEN
            granted := v_available::integer;
            retry_at := v_next;
        ELSIF v_available = granted THEN
            retry_at := greatest(retry_at, v_next);
        END IF;
    END LOOP;
    IF granted = i_wanted THEN retry_at := NULL; END IF;
    IF granted > 0 AND v_uniform THEN
        UPDATE tammarpg.quota AS q
        SET window_start = v_start,
            used = granted + CASE WHEN q.window_start = v_start THEN q.used ELSE 0::bigint END
        WHERE q.quota_key = ANY(i_keys);
    ELSIF granted > 0 THEN
        UPDATE tammarpg.quota AS q
        SET window_start = date_bin(make_interval(secs => q.window_seconds), p_now, v_epoch),
            used = granted + CASE
                WHEN q.window_start = date_bin(make_interval(secs => q.window_seconds), p_now, v_epoch)
                THEN q.used ELSE 0::bigint END
        WHERE q.quota_key = ANY(i_keys);
    END IF;
    RETURN NEXT;
END
$$;

CREATE FUNCTION tammarpg._take_locked_quota(i_keys text[], i_wanted integer)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE sql SET search_path = pg_catalog AS $$
    SELECT * FROM tammarpg._take_locked_quota_at(i_keys, i_wanted, clock_timestamp())
$$;

CREATE FUNCTION tammarpg.take_quota(i_keys text[], i_wanted integer)
RETURNS TABLE(granted integer, retry_at timestamptz)
LANGUAGE plpgsql SET search_path = pg_catalog AS $$
BEGIN
    PERFORM tammarpg.lock_quota_keys(i_keys);
    RETURN QUERY SELECT q.granted, q.retry_at
                 FROM tammarpg._take_locked_quota_at(i_keys, i_wanted, clock_timestamp()) AS q;
END
$$;

REVOKE ALL ON TABLE tammarpg.quota FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg.set_quota(text, integer, bigint),
                       tammarpg.lock_quota_keys(text[]), tammarpg.take_quota(text[], integer),
                       tammarpg._take_locked_quota(text[],integer),
                       tammarpg._take_locked_quota_at(text[],integer,timestamptz)
FROM PUBLIC;
-- Per-shard balances drawn from shared fixed-window quotas; the admin API is owner-only.
-- Claims run in short READ COMMITTED transactions after locking one candidate.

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

-- Discards obsolete credits rather than refunding into a possibly different window.
CREATE FUNCTION tammarpg.configure_scale(p_lane bigint,p_quantum integer)
RETURNS void LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE keys text[];
BEGIN
    IF p_lane IS NULL OR p_quantum IS NULL OR p_quantum NOT BETWEEN 1 AND 65536 THEN
        RAISE EXCEPTION 'lane and quantum 1..65536 required' USING ERRCODE='22023';
    END IF;
    -- Serialize with group policy changes so a pause or rate edit cannot miss new credits.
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

-- Optional group-wide prepaid balance for high fan-out, single-key lanes: 16 rows per group.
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

-- Only refills lock the global quota rows, which lease workers share.
-- Charges within the intersection of all aligned windows; grants at most p_wanted.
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

    -- Single-key fast path: no sort or second lookup, but the same post-lock
    -- TTL, pause, clock rollback and window-change checks.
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
        -- Top up a partial block left by a previous claim; never carry permits across windows.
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
            -- Borrow from another slot of this group, never waiting while holding the ledger lock.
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
        -- Shrink speculative reservations as the tightest quota runs out, never below p_wanted.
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

    -- Paused: balances were cleared and stay empty until resume.
    IF next_check='infinity' OR c.retry_at='infinity' THEN RETURN NEXT; RETURN; END IF;
    -- Quota exhausted: spend this lane's prepaid balance from another shard.
    -- SKIP LOCKED avoids blocking and lock inversion with a concurrent refill or reset.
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
-- Only policy edits take the group administration lock.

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

DO $view$
DECLARE ddl text:='CREATE VIEW tammarpg._group_balances AS
    SELECT lane_id,quota_keys,remaining,valid_from,valid_until FROM tammarpg.scale_credit';
    routes text:='CREATE VIEW tammarpg._group_routes AS
        SELECT lane_id,quota_keys FROM tammarpg.scale_credit WHERE shard=0';
BEGIN
    -- configure_scale provisions all 16 shards together, so shard 0 represents each lane.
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
        -- Lock peer lanes before the counters, or a denial could restore a stale retry_at.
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

-- Settles local permits only on a real change; queued messages are not rewritten.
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

-- The caller holds the admin lock and has locked all 16 slots before any ledger lock.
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
    -- Publishers lock the route, unbuffered claims the ledger, prepaid claims their caches.
    -- Fence only the relevant sets, in this order. A pause leaves publishing open.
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

REVOKE ALL ON TABLE tammarpg.group_info,tammarpg.group_members,tammarpg._group_balances,tammarpg._group_routes FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg._group_admin(),tammarpg._group_lane(),tammarpg._check_group_publish(bigint),
    tammarpg._has_groups(bigint),tammarpg._group_seconds(interval,bigint),tammarpg._settle_groups(bigint[]),
    tammarpg._edit_group(bigint,text,boolean),tammarpg._change_group(text,text,bigint,interval),
    tammarpg.create_group(text,bigint,interval),tammarpg.attach_group(bigint,text),tammarpg.detach_group(bigint,text),
    tammarpg.set_lane_groups(bigint,text[]) FROM PUBLIC;
-- Pause timers live here, off the hot quota ledger.
CREATE TABLE tammarpg.group_timer (
    group_key text COLLATE "C" PRIMARY KEY REFERENCES tammarpg.quota(quota_key) ON DELETE CASCADE,
    after_seconds integer DEFAULT 3600 CHECK(after_seconds>=0),
    paused_at timestamptz,
    scan_due timestamptz,
    scan_last bigint,
    wake_scan boolean NOT NULL DEFAULT false
);
CREATE INDEX group_sleep_scan ON tammarpg.group_timer(scan_due,group_key) WHERE scan_due IS NOT NULL;

CREATE FUNCTION tammarpg._schedule_group_scan() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    NEW.scan_due:=NEW.paused_at+make_interval(secs=>NEW.after_seconds);
    NEW.scan_last:=NULL;
    -- A pause during a partial wake rescans already-cold routes before the next deadline.
    IF TG_OP='UPDATE' AND (OLD.wake_scan OR
            OLD.paused_at+make_interval(secs=>OLD.after_seconds)<=clock_timestamp())
            AND (NEW.scan_due IS NULL OR NEW.scan_due>clock_timestamp()) THEN
        NEW.wake_scan:=true;
        NEW.scan_due:=clock_timestamp();
    ELSE
        NEW.wake_scan:=false;
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER group_sleep_policy BEFORE INSERT OR UPDATE OF paused_at,after_seconds
ON tammarpg.group_timer FOR EACH ROW EXECUTE FUNCTION tammarpg._schedule_group_scan();

CREATE INDEX lane_sleep_due ON tammarpg.lane(hibernate_run,lane_id) WHERE hibernate_run IS NOT NULL;

-- Separate cold and due indexes so polls skip sleeping lanes.
CREATE INDEX lane_sleep_cold ON tammarpg.lane(lane_id) WHERE hibernate;
CREATE FUNCTION tammarpg._fence_sleep_routes(p_key text) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM FROM tammarpg.lane l WHERE l.hibernate_run IS NOT NULL
        AND l.quota_keys @> ARRAY[p_key] ORDER BY l.lane_id FOR UPDATE;
END
$$;

-- Policy edits are already serialized; the route changes only under this lane's exclusive lock.
CREATE FUNCTION tammarpg._schedule_lane_sleep() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE t timestamptz:=clock_timestamp();
BEGIN
    SELECT min(s.paused_at+make_interval(secs=>s.after_seconds))
    INTO NEW.hibernate_due FROM tammarpg.group_timer s
    WHERE s.group_key=ANY(NEW.quota_keys) AND s.paused_at IS NOT NULL AND s.after_seconds IS NOT NULL;
    -- Future deadlines live exclusively on group_timer. A newly attached
    -- member of an already scanned group schedules itself immediately.
    IF NEW.hibernate_due>t THEN NEW.hibernate_due:=NULL; END IF;
    IF NEW.hibernate AND NEW.hibernate_due IS NULL THEN
        NEW.hibernate:=false;
        NEW.waking:=true;
        NEW.hibernate_run:=t;
    ELSIF NOT NEW.hibernate AND NOT NEW.waking THEN
        NEW.hibernate_run:=NEW.hibernate_due;
    END IF;
    RETURN NEW;
END
$$;
CREATE TRIGGER sleep_insert BEFORE INSERT ON tammarpg.lane
FOR EACH ROW WHEN (cardinality(NEW.quota_keys)>0 OR NEW.hibernate OR NEW.hibernate_due IS NOT NULL)
EXECUTE FUNCTION tammarpg._schedule_lane_sleep();
CREATE TRIGGER sleep_policy BEFORE UPDATE OF quota_keys,hibernate_due ON tammarpg.lane
FOR EACH ROW EXECUTE FUNCTION tammarpg._schedule_lane_sleep();

-- Writing hibernate_due re-runs the lane trigger's rule across overlapping groups.
-- A resume can cancel an unfinished pass.
CREATE FUNCTION tammarpg._pause_timer(p_key text,paused boolean) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    INSERT INTO tammarpg.group_timer(group_key,paused_at) VALUES(p_key,CASE WHEN paused THEN clock_timestamp() END)
        ON CONFLICT(group_key) DO UPDATE SET paused_at=excluded.paused_at;
    UPDATE tammarpg.lane l SET hibernate_due=NULL WHERE l.hibernate_run IS NOT NULL
        AND l.quota_keys @> ARRAY[p_key];
END
$$;
CREATE FUNCTION tammarpg.set_group_hibernation(p_key text,p_after interval DEFAULT interval '1 hour')
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE secs numeric:=extract(epoch FROM p_after); state_now text;
BEGIN
    IF p_after IS NOT NULL AND (NOT isfinite(p_after) OR extract(month FROM p_after)<>0
       OR extract(year FROM p_after)<>0 OR secs NOT BETWEEN 0 AND 2147483647 OR secs<>trunc(secs)) THEN
        RAISE EXCEPTION 'expected nonnegative whole seconds, or NULL to disable' USING ERRCODE='22023';
    END IF;
    PERFORM tammarpg._group_admin();
    SELECT group_state INTO state_now FROM tammarpg.quota WHERE quota_key=p_key;
    IF state_now IS NULL THEN RAISE EXCEPTION 'unknown group %',p_key USING ERRCODE='22023'; END IF;
    IF state_now='CANCELLED' THEN RAISE EXCEPTION 'cancelled group' USING ERRCODE='55000'; END IF;
    INSERT INTO tammarpg.group_timer AS g(group_key,after_seconds) VALUES(p_key,secs::integer)
    ON CONFLICT(group_key) DO UPDATE SET after_seconds=excluded.after_seconds
        WHERE g.after_seconds IS DISTINCT FROM excluded.after_seconds;
    IF FOUND AND state_now='PAUSED' THEN
        PERFORM tammarpg._fence_sleep_routes(p_key);
        UPDATE tammarpg.lane l SET hibernate_due=NULL WHERE l.hibernate_run IS NOT NULL
            AND l.quota_keys @> ARRAY[p_key];
    END IF;
END
$$;

CREATE VIEW tammarpg.group_hibernation AS
SELECT q.quota_key AS group_key,q.group_state AS state,
       CASE WHEN s.group_key IS NULL THEN 3600 ELSE s.after_seconds END AS after_seconds,
       s.paused_at,s.paused_at+make_interval(secs=>s.after_seconds) AS due_at,
       CASE WHEN q.group_state='PAUSED' AND s.paused_at+make_interval(secs=>s.after_seconds)<=statement_timestamp()
                 THEN CASE WHEN a.lanes=a.sleeping AND s.scan_due IS NULL THEN 'HIBERNATED' ELSE 'HIBERNATING' END
            WHEN a.restoring OR (s.wake_scan AND a.sleeping>0) THEN 'RESUMING' ELSE q.group_state END AS phase,
       a.lanes,a.sleeping,a.pending
FROM tammarpg.quota q LEFT JOIN tammarpg.group_timer s ON s.group_key=q.quota_key
CROSS JOIN LATERAL (
    SELECT count(*) AS lanes,count(*) FILTER(WHERE l.hibernate AND l.hibernate_run IS NULL) AS sleeping,
           count(*) FILTER(WHERE l.hibernate_run<=statement_timestamp() OR (s.wake_scan AND l.hibernate) OR
               (NOT l.hibernate AND s.paused_at+make_interval(secs=>s.after_seconds)<=statement_timestamp())) AS pending,
           bool_or(l.waking) AS restoring
    FROM tammarpg.lane l WHERE l.quota_keys @> ARRAY[q.quota_key]
) a WHERE q.group_state IS NOT NULL;

REVOKE ALL ON TABLE tammarpg.group_timer,tammarpg.group_hibernation FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg._schedule_lane_sleep(),tammarpg._schedule_group_scan(),
    tammarpg._fence_sleep_routes(text),tammarpg._pause_timer(text,boolean),
    tammarpg.set_group_hibernation(text,interval) FROM PUBLIC;
-- A group ID puts a hash slot of its name above a global sequence, so a name's groups
-- are contiguous and discovery never walks another name's backlog.
CREATE SEQUENCE tammarpg.consumer_group_id AS bigint MAXVALUE 17592186044415 CACHE 64;
-- Inlined into each insert, so it has no SET clause and qualifies every name.
CREATE FUNCTION tammarpg._group_slot(p_name text) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN pg_catalog.int8shl(pg_catalog.int8and(pg_catalog.hashtext(p_name),524287),44);
CREATE TABLE tammarpg.consumer_group (
    group_id bigint PRIMARY KEY,
    lane_id bigint NOT NULL REFERENCES tammarpg.lane,
    group_name text COLLATE "C" NOT NULL,
    filters text[] COLLATE "C" NOT NULL,
    ack_timeout interval NOT NULL,
    -- 2147483647 is unlimited, so comparing attempts needs no special case.
    max_retries integer NOT NULL CHECK (max_retries BETWEEN 0 AND 100 OR max_retries=2147483647),
    -- Separate holds behind paused, so resuming one never lifts the other.
    -- Placed in the alignment gap before an interval, they add no row bytes.
    user_paused boolean NOT NULL DEFAULT false,
    topic_paused boolean NOT NULL DEFAULT false,
    -- Named as required by a publisher before registering; keeps its deliveries until adopted.
    provisional boolean NOT NULL DEFAULT false,
    retry_delay interval NOT NULL,
    retry_max interval NOT NULL,
    required boolean NOT NULL,
    -- Claims read only the effective flag.
    paused boolean NOT NULL DEFAULT false,
    capacity bigint,
    window_seconds integer NOT NULL,
    UNIQUE(lane_id,group_name),
    CHECK (paused=(user_paused OR topic_paused OR provisional))
);
CREATE INDEX active_subscriptions ON tammarpg.consumer_group(group_name,group_id) WHERE NOT paused;
-- Worth its update cost: on lanes with many narrow groups it beats reading every group.
CREATE INDEX consumer_group_filters ON tammarpg.consumer_group USING gin(filters);
-- An uncapped claim locks policy without writing a counter.
CREATE TABLE tammarpg.consumer_budget (
    group_id bigint PRIMARY KEY REFERENCES tammarpg.consumer_group,
    window_start timestamptz,
    used bigint NOT NULL DEFAULT 0,
    hold_until timestamptz
) WITH (fillfactor=60);

-- Retain the UUID and signature after the final delivery closes.
CREATE TABLE tammarpg.shared_event (
    event_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL,
    event_type text COLLATE "C" NOT NULL,
    pack_id bigint,
    created_at timestamptz NOT NULL,
    scheduled_at timestamptz,
    expires_at timestamptz,
    payload bytea,
    signature bytea NOT NULL,
    closed_at timestamptz,
    frame_index smallint,
    CHECK (CASE WHEN frame_index IS NULL THEN (payload IS NULL)=(closed_at IS NOT NULL)
                ELSE pack_id IS NOT NULL AND payload IS NULL END)
) WITH (toast_tuple_target=8160); -- A body that fits a page skips the TOAST table and its index.
ALTER TABLE tammarpg.shared_event ALTER COLUMN payload SET STORAGE EXTERNAL;
CREATE INDEX shared_closed ON tammarpg.shared_event(closed_at) WHERE closed_at IS NOT NULL;

-- Keep event_id first for the last-subscriber lookup.
CREATE TABLE tammarpg.consumer_delivery (
    event_id uuid NOT NULL,
    group_id bigint NOT NULL,
    scheduled boolean NOT NULL,
    visible_at timestamptz NOT NULL,
    expires_at timestamptz,
    receipt uuid,
    ack_due_at timestamptz,
    attempt integer NOT NULL DEFAULT 0,
    state text NOT NULL DEFAULT 'ready',
    worker text,
    reason text,
    failed_at timestamptz,
    PRIMARY KEY(event_id,group_id),
    CHECK (state IN ('ready','inflight','acked','dead','discarded')),
    CHECK ((state='inflight')=(ack_due_at IS NOT NULL)),
    CHECK (state<>'inflight' OR receipt IS NOT NULL)
) WITH (fillfactor=78);
CREATE INDEX delivery_ready ON tammarpg.consumer_delivery(scheduled,group_id,visible_at)
    WHERE state='ready';
CREATE UNIQUE INDEX delivery_ticket ON tammarpg.consumer_delivery(receipt)
    WHERE receipt IS NOT NULL;
CREATE INDEX delivery_due ON tammarpg.consumer_delivery(ack_due_at)
    WHERE state='inflight';
CREATE INDEX delivery_group_due ON tammarpg.consumer_delivery(group_id,ack_due_at,event_id)
    WHERE state='inflight';
CREATE INDEX delivery_expiry ON tammarpg.consumer_delivery(expires_at)
    WHERE state='ready' AND expires_at IS NOT NULL;
CREATE INDEX delivery_group_expiry ON tammarpg.consumer_delivery(group_id,expires_at,event_id)
    WHERE state='ready' AND expires_at IS NOT NULL;
CREATE INDEX delivery_failures ON tammarpg.consumer_delivery(group_id,failed_at,event_id)
    WHERE state='dead';
CREATE INDEX delivery_finished ON tammarpg.consumer_delivery(event_id)
    WHERE state IN ('acked','discarded');
REVOKE ALL ON tammarpg.consumer_group,tammarpg.consumer_budget,tammarpg.shared_event,tammarpg.consumer_delivery FROM PUBLIC;

CREATE FUNCTION tammarpg._consumer_filters(p_filters text[]) RETURNS text[]
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_filters IS NULL OR array_ndims(p_filters)>1 OR cardinality(p_filters)>256 OR
       EXISTS (SELECT FROM unnest(p_filters) f WHERE f IS NULL OR octet_length(f)>128
         OR (f<>'*' AND f COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*([.][*])?$')) THEN
        RAISE EXCEPTION 'invalid event filter list' USING ERRCODE='22023';
    END IF;
    IF '*'=ANY(p_filters) THEN RETURN ARRAY['*']; END IF;
    RETURN ARRAY(SELECT DISTINCT f COLLATE "C" FROM unnest(p_filters) f ORDER BY 1);
END
$$;

CREATE FUNCTION tammarpg.set_consumer_filters(p_lane bigint,p_name text,p_filters text[])
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    -- Serialize with publishing. A replay never adds subscriptions.
    PERFORM FROM tammarpg.lane WHERE lane_id=p_lane FOR UPDATE;
    UPDATE tammarpg.consumer_group SET filters=tammarpg._consumer_filters(p_filters)
    WHERE lane_id=p_lane AND group_name=p_name;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023'; END IF;
END
$$;
CREATE FUNCTION tammarpg.set_consumer_rate(p_lane bigint,p_name text,p_capacity bigint,
    p_window interval DEFAULT '1 second') RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; secs integer:=tammarpg._group_seconds(p_window,p_capacity);
    width interval:=make_interval(secs=>secs); t timestamptz;
BEGIN
    SELECT * INTO STRICT g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name FOR UPDATE;
    IF g.capacity IS NOT DISTINCT FROM p_capacity AND g.window_seconds=secs THEN RETURN; END IF;
    t:=clock_timestamp();
    IF g.window_seconds<>secs THEN
        -- Changing the window defers new permits. A cap-only edit preserves spend.
        UPDATE tammarpg.consumer_budget SET hold_until=CASE WHEN window_start IS NOT NULL OR hold_until>t
            THEN greatest(hold_until,date_bin(width,t,'epoch'::timestamptz)+width) END,
            window_start=NULL,used=0 WHERE group_id=g.group_id;
    END IF;
    UPDATE tammarpg.consumer_group SET capacity=p_capacity,window_seconds=secs WHERE group_id=g.group_id;
END
$$;
CREATE FUNCTION tammarpg.pause_consumer_group(p_lane bigint,p_name text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    UPDATE tammarpg.consumer_group SET user_paused=true,paused=true WHERE lane_id=p_lane AND group_name=p_name;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023'; END IF;
END
$$;
CREATE FUNCTION tammarpg.resume_consumer_group(p_lane bigint,p_name text) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE pending boolean;
BEGIN
    UPDATE tammarpg.consumer_group SET user_paused=false,paused=topic_paused OR provisional
    WHERE lane_id=p_lane AND group_name=p_name RETURNING provisional INTO pending;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023'; END IF;
    IF pending THEN
        RAISE EXCEPTION 'consumer group % is not registered on lane %',p_name,p_lane USING ERRCODE='55000';
    END IF;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._consumer_filters(text[]),
    tammarpg.set_consumer_filters(bigint,text,text[]),tammarpg.set_consumer_rate(bigint,text,bigint,interval),
    tammarpg.pause_consumer_group(bigint,text),tammarpg.resume_consumer_group(bigint,text) FROM PUBLIC;

-- Topics are ':'-separated lane paths. Patterns are matched only when a topic or
-- subscription is created; publishing and claiming never evaluate one.
CREATE SEQUENCE tammarpg.topic_lane AS bigint
    MINVALUE 4503599627370496 MAXVALUE 9007199254740991 START 4503599627370496;
CREATE TABLE tammarpg.topic (
    lane_id bigint PRIMARY KEY REFERENCES tammarpg.lane,
    path text COLLATE "C" NOT NULL UNIQUE
);
-- One consumer name across every topic its patterns match.
CREATE TABLE tammarpg.subscription (
    group_name text COLLATE "C" PRIMARY KEY,
    patterns text[] COLLATE "C" NOT NULL,
    regexes text[] COLLATE "C" NOT NULL,
    prefixes text[] COLLATE "C" NOT NULL,
    filters text[] COLLATE "C" NOT NULL,
    ack_timeout interval NOT NULL,
    max_retries integer NOT NULL,
    retry_delay interval NOT NULL,
    retry_max interval NOT NULL,
    required boolean NOT NULL,
    capacity bigint,
    window_seconds integer NOT NULL
);
-- Settings inherited by every topic at or below a path prefix.
CREATE TABLE tammarpg.topic_rule (
    prefix text COLLATE "C" PRIMARY KEY,
    weight smallint CHECK (weight BETWEEN 1 AND 1000),
    paused text[] COLLATE "C" NOT NULL DEFAULT ARRAY[]::text[],
    limited boolean NOT NULL DEFAULT false,
    quantum integer CHECK (quantum BETWEEN 1 AND 65536)
);
REVOKE ALL ON tammarpg.topic,tammarpg.subscription,tammarpg.topic_rule FROM PUBLIC;
REVOKE ALL ON SEQUENCE tammarpg.topic_lane FROM PUBLIC;

-- 'A:B:C' yields the root '', A, A:B and A:B:C.
CREATE FUNCTION tammarpg._topic_prefixes(p_path text) RETURNS text[]
LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE SET search_path=pg_catalog,pg_temp AS $$
DECLARE keys text[]:=ARRAY['']; pos integer:=0; step integer;
BEGIN
    LOOP
        step:=strpos(substr(p_path,pos+1),':');
        EXIT WHEN step=0;
        pos:=pos+step;
        keys:=array_append(keys,left(p_path,pos-1));
    END LOOP;
    RETURN array_append(keys,p_path);
END
$$;

-- A lane outside the topic tree has no inherited holds.
CREATE FUNCTION tammarpg._topic_held(p_lane bigint,p_name text) RETURNS boolean
LANGUAGE sql STABLE SET search_path=pg_catalog,pg_temp AS $$
    SELECT EXISTS(SELECT FROM tammarpg.topic t JOIN tammarpg.topic_rule r
        ON r.prefix=ANY(tammarpg._topic_prefixes(t.path))
        WHERE t.lane_id=p_lane AND (r.paused @> ARRAY['*'] OR r.paused @> ARRAY[p_name]))
$$;

-- Missing names get a provisional group, or a full one if a subscription has that name.
-- Only missing names are validated; existing ones already were.
CREATE FUNCTION tammarpg._provision_consumers(p_lane bigint,p_names text[]) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE missing text[];
BEGIN
    IF array_ndims(p_names)<>1 OR cardinality(p_names)>64 OR array_position(p_names,NULL) IS NOT NULL
       OR (SELECT count(DISTINCT n COLLATE "C") FROM unnest(p_names) n)<>cardinality(p_names) THEN
        RAISE EXCEPTION 'expected up to 64 distinct required consumer names' USING ERRCODE='22023';
    END IF;
    missing:=ARRAY(SELECT n FROM unnest(p_names) n WHERE NOT EXISTS(SELECT FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=n) ORDER BY n COLLATE "C");
    IF cardinality(missing)=0 THEN RETURN; END IF;
    IF EXISTS(SELECT FROM unnest(missing) n WHERE octet_length(n) NOT BETWEEN 1 AND 128
        OR n COLLATE "C" ~ '^[[:space:]]|[[:space:]]$|[[:cntrl:]]') THEN
        RAISE EXCEPTION 'invalid required consumer name' USING ERRCODE='22023';
    END IF;
    -- A template supplies the delivery policy, but not its filters: this lane
    -- was outside its patterns, so only explicitly required events arrive.
    WITH ins AS (
        INSERT INTO tammarpg.consumer_group(group_id,lane_id,group_name,filters,ack_timeout,max_retries,retry_delay,
            retry_max,required,capacity,window_seconds,provisional,topic_paused,paused)
        SELECT tammarpg._group_slot(n)|nextval('tammarpg.consumer_group_id'),p_lane,n,ARRAY[]::text[],coalesce(s.ack_timeout,'15 minutes'),coalesce(s.max_retries,0),
            coalesce(s.retry_delay,'1 second'),coalesce(s.retry_max,'5 minutes'),coalesce(s.required,true),
            s.capacity,coalesce(s.window_seconds,1),s.group_name IS NULL,h,h OR s.group_name IS NULL
        FROM unnest(missing) n LEFT JOIN tammarpg.subscription s ON s.group_name=n
        CROSS JOIN LATERAL (SELECT tammarpg._topic_held(p_lane,n) AS h) x
        ORDER BY n COLLATE "C"
        ON CONFLICT (lane_id,group_name) DO NOTHING RETURNING group_id
    ) INSERT INTO tammarpg.consumer_budget(group_id) SELECT group_id FROM ins;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._group_slot(text),tammarpg._topic_prefixes(text),tammarpg._topic_held(bigint,text),
    tammarpg._provision_consumers(bigint,text[]) FROM PUBLIC;

-- A partial claim or ACK expands only the affected subscription.
CREATE SEQUENCE tammarpg.consumer_pack_id AS bigint CACHE 64;
-- Share one immutable ID array across subscribers.
CREATE TABLE tammarpg.shared_pack (
    pack_id bigint PRIMARY KEY,
    event_ids uuid[] NOT NULL CHECK (cardinality(event_ids) BETWEEN 1 AND 1000),
    frame_type text
);
ALTER TABLE tammarpg.shared_pack ALTER COLUMN event_ids SET STORAGE EXTERNAL;
REVOKE ALL ON tammarpg.shared_pack FROM PUBLIC;

-- Advance a bounded scan independently of delivery settlement.
CREATE TABLE tammarpg.shared_pack_sweep (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    after_pack bigint NOT NULL
);
REVOKE ALL ON tammarpg.shared_pack_sweep FROM PUBLIC;

-- Compressed bodies live here only. Count open events, not subscriptions.
CREATE TABLE tammarpg.shared_frame (
    frame_id bigint PRIMARY KEY,
    data bytea NOT NULL,
    remaining smallint NOT NULL CHECK (remaining BETWEEN 1 AND 64),
    removed bigint NOT NULL DEFAULT 0,
    pending boolean NOT NULL DEFAULT false
);
ALTER TABLE tammarpg.shared_frame ALTER COLUMN data SET STORAGE EXTERNAL;
CREATE INDEX shared_frame_pending ON tammarpg.shared_frame(frame_id) WHERE pending;
REVOKE ALL ON tammarpg.shared_frame FROM PUBLIC;

-- The plain-row API must roll back any claim that needs a compressed frame.
CREATE FUNCTION tammarpg._wire_required() RETURNS bytea
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RAISE EXCEPTION 'compressed frame requires a wire-capable queue reader' USING ERRCODE='0A000';
END
$$;
REVOKE ALL ON FUNCTION tammarpg._wire_required() FROM PUBLIC;

-- A frame that closes in one step needs only one retention deadline.
-- Its UUIDs stay in shared_event for duplicate detection until this entry expires.
CREATE TABLE tammarpg.closed_frame (
    frame_id bigint PRIMARY KEY,
    closed_at timestamptz NOT NULL,
    event_ids uuid[] NOT NULL CHECK (cardinality(event_ids) BETWEEN 2 AND 64)
);
CREATE INDEX closed_frame_deadline ON tammarpg.closed_frame(closed_at);
REVOKE ALL ON tammarpg.closed_frame FROM PUBLIC;
-- Set by keep_event_bodies. Without a row, every body is cleared as its event closes.
CREATE TABLE tammarpg.kept_body (max_bytes integer NOT NULL CHECK (max_bytes>0));
REVOKE ALL ON tammarpg.kept_body FROM PUBLIC;

CREATE TABLE tammarpg.consumer_pack (
    pack_id bigint NOT NULL,
    group_id bigint NOT NULL,
    scheduled boolean NOT NULL,
    visible_at timestamptz NOT NULL,
    expires_at timestamptz,
    state text NOT NULL DEFAULT 'ready' CHECK (state IN ('ready','inflight','acked','discarded')),
    ticket text COLLATE "C",
    worker text,
    ack_due_at timestamptz,
    item_count smallint NOT NULL CHECK (item_count BETWEEN 1 AND 1000),
    min_event_id uuid NOT NULL,
    batchable boolean NOT NULL DEFAULT false,
    PRIMARY KEY(pack_id,group_id),
    CHECK ((state='inflight')=(ack_due_at IS NOT NULL))
) WITH (fillfactor=80);
CREATE INDEX consumer_pack_ready ON tammarpg.consumer_pack(scheduled,group_id,visible_at)
    WHERE state='ready';
CREATE UNIQUE INDEX consumer_pack_receipt ON tammarpg.consumer_pack(ticket) WHERE ticket IS NOT NULL;
CREATE INDEX consumer_pack_timeout ON tammarpg.consumer_pack(ack_due_at) WHERE state='inflight';
CREATE INDEX consumer_pack_group_timeout ON tammarpg.consumer_pack(group_id,ack_due_at,min_event_id)
    WHERE state='inflight';
CREATE INDEX consumer_pack_expiry ON tammarpg.consumer_pack(expires_at)
    WHERE state='ready' AND expires_at IS NOT NULL;
CREATE INDEX consumer_pack_group_expiry ON tammarpg.consumer_pack(group_id,expires_at,min_event_id)
    WHERE state='ready' AND expires_at IS NOT NULL;
CREATE INDEX consumer_pack_closed ON tammarpg.consumer_pack(pack_id)
    WHERE state IN ('acked','discarded');
REVOKE ALL ON tammarpg.consumer_pack FROM PUBLIC;
REVOKE ALL ON SEQUENCE tammarpg.consumer_pack_id FROM PUBLIC;

-- UUIDv8 receipts share a random claim prefix and use a 12-bit member index.
CREATE FUNCTION tammarpg._item_ticket(prefix text,i integer) RETURNS uuid
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT (prefix||pg_catalog.lpad(pg_catalog.to_hex(i),3,'0'))::uuid
$$;
CREATE FUNCTION tammarpg._expand_delivery(p_group bigint,p_pack bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE b tammarpg.consumer_pack%ROWTYPE; ids uuid[];
BEGIN
    DELETE FROM tammarpg.consumer_pack WHERE group_id=p_group AND pack_id=p_pack
        AND state IN ('ready','inflight','acked') RETURNING * INTO b;
    IF NOT FOUND THEN RETURN; END IF;
    SELECT s.event_ids INTO STRICT ids FROM tammarpg.shared_pack s WHERE s.pack_id=p_pack;
    DELETE FROM tammarpg.shared_pack s WHERE s.pack_id=p_pack
       AND NOT EXISTS (SELECT FROM tammarpg.consumer_pack c WHERE c.pack_id=p_pack);
    INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at,state,receipt,worker,ack_due_at,attempt)
    SELECT x.id,p_group,b.scheduled,b.visible_at,b.expires_at,b.state,
           tammarpg._item_ticket(b.ticket,x.i::integer),b.worker,b.ack_due_at,
           CASE WHEN b.state IN ('inflight','acked') THEN 1 ELSE 0 END
    FROM unnest(ids) WITH ORDINALITY x(id,i);
END
$$;

CREATE FUNCTION tammarpg._expand_overdue(p_group bigint,p_limit integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE r record; n integer:=0; cutoff timestamptz:=clock_timestamp();
BEGIN
    -- The two modes use different leading keys, even in a cached plan.
    FOR r IN
        WITH global_due AS (
         SELECT b.group_id,b.pack_id,b.item_count AS items FROM tammarpg.consumer_pack b
         WHERE p_group IS NULL AND b.state='inflight' AND b.ack_due_at<=cutoff
         ORDER BY b.ack_due_at LIMIT p_limit FOR UPDATE SKIP LOCKED
        ), group_due AS (
         SELECT b.group_id,b.pack_id,b.item_count AS items FROM tammarpg.consumer_pack b
         WHERE p_group IS NOT NULL AND b.group_id=p_group AND b.state='inflight'
           AND (b.group_id,b.ack_due_at)<=(p_group,cutoff)
         ORDER BY b.ack_due_at LIMIT p_limit FOR UPDATE SKIP LOCKED
        )
        SELECT * FROM global_due
        UNION ALL
        SELECT * FROM group_due
    LOOP
        PERFORM tammarpg._expand_delivery(r.group_id,r.pack_id);
        n:=n+r.items;
        EXIT WHEN n>=p_limit;
    END LOOP;
    RETURN n;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._item_ticket(text,integer),tammarpg._expand_delivery(bigint,bigint),
    tammarpg._expand_overdue(bigint,integer) FROM PUBLIC;
-- Workers that sleep until their next scheduled time or a notification instead of polling.
-- A sleeper adds a row, then looks for work again, also in transactions that may have missed the row.
-- Whoever brings work forward deletes the row and notifies, so a busy queue sends no notifications.
-- The sequence holds one bit per hash of a sleeper's name and mode, which spares publishers any query.
-- The listening session holds an advisory lock on the row's ID while it sleeps; a row without it is stale.
CREATE UNLOGGED TABLE IF NOT EXISTS tammarpg.event_sleeper (
    sleeper_id integer NOT NULL,
    group_name text COLLATE "C" NOT NULL,
    scheduled boolean NOT NULL,
    wake_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS event_sleeper_group ON tammarpg.event_sleeper(group_name,scheduled);
CREATE UNLOGGED SEQUENCE IF NOT EXISTS tammarpg.event_sleepers MINVALUE 0;
REVOKE ALL ON tammarpg.event_sleeper FROM PUBLIC;
REVOKE ALL ON SEQUENCE tammarpg.event_sleepers FROM PUBLIC;

CREATE OR REPLACE FUNCTION tammarpg._wake_channel(p_name text,p_scheduled boolean) RETURNS text
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN 'tammarpg:'||pg_catalog.hashtextextended(p_name COLLATE "C",p_scheduled::integer);

-- Takes a group ID or _group_slot of its name.
CREATE OR REPLACE FUNCTION tammarpg._sleep_bit(p_slot bigint,p_scheduled boolean) RETURNS bigint
LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
RETURN 1::bigint<<(((p_slot>>44)*2+p_scheduled::integer)%63)::integer;
-- Whether to call _wake_event. Call it once the deliveries' tables are locked, so that a sleeper which it
-- misses finds this transaction in check_event_sleep. Inlined, so it has no SET clause.
CREATE OR REPLACE FUNCTION tammarpg._asleep(p_group bigint,p_scheduled boolean) RETURNS boolean
LANGUAGE sql VOLATILE
RETURN pg_catalog.pg_sequence_last_value('tammarpg.event_sleepers'::regclass)&tammarpg._sleep_bit(p_group,p_scheduled)<>0;

-- Wakes the group's workers that would sleep past p_due, and returns p_due. Runs with its caller's settings.
CREATE OR REPLACE FUNCTION tammarpg._wake_event(p_name text,p_scheduled boolean,p_due timestamptz) RETURNS timestamptz
LANGUAGE plpgsql AS $$
DECLARE asleep boolean;
BEGIN
    IF NOT EXISTS(SELECT FROM tammarpg.event_sleeper s WHERE s.group_name=p_name AND s.scheduled=p_scheduled
        AND s.wake_at>p_due) THEN RETURN p_due; END IF;
    WITH gone AS (
        DELETE FROM tammarpg.event_sleeper s WHERE s.ctid=ANY(ARRAY(SELECT q.ctid FROM tammarpg.event_sleeper q
            WHERE q.group_name=p_name AND q.scheduled=p_scheduled AND q.wake_at>p_due FOR UPDATE SKIP LOCKED))
    ) SELECT bool_or(NOT pg_try_advisory_xact_lock_shared(1634828659,s.sleeper_id)) INTO asleep
    FROM tammarpg.event_sleeper s WHERE s.group_name=p_name AND s.scheduled=p_scheduled AND s.wake_at>p_due;
    IF asleep THEN PERFORM pg_notify(tammarpg._wake_channel(p_name,p_scheduled),''); END IF;
    RETURN p_due;
END
$$;

-- Call it after adding or removing sleepers. The lock lasts until COMMIT, so each call sees all earlier ones.
CREATE OR REPLACE FUNCTION tammarpg._mark_sleepers() RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(1634828657,13);
    PERFORM setval('tammarpg.event_sleepers',coalesce(bit_or(tammarpg._sleep_bit(tammarpg._group_slot(s.group_name),s.scheduled)),0))
    FROM (SELECT DISTINCT q.group_name,q.scheduled FROM tammarpg.event_sleeper q) s;
END
$$;

-- For policy changes, which can make any group claimable. Call it after the change, not before.
CREATE OR REPLACE FUNCTION tammarpg._wake_all() RETURNS void
LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._wake_event(s.group_name,s.scheduled,'-infinity')
    FROM (SELECT DISTINCT q.group_name,q.scheduled FROM tammarpg.event_sleeper q) s
$$;
CREATE OR REPLACE FUNCTION tammarpg._wake_changed() RETURNS trigger
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM tammarpg._wake_all();
    RETURN NULL;
END
$$;
CREATE OR REPLACE TRIGGER wake_sleepers AFTER UPDATE OF paused,capacity,window_seconds ON tammarpg.consumer_group
FOR EACH STATEMENT EXECUTE FUNCTION tammarpg._wake_changed();
CREATE OR REPLACE TRIGGER wake_sleepers AFTER UPDATE OF quota_keys ON tammarpg.lane
FOR EACH STATEMENT EXECUTE FUNCTION tammarpg._wake_changed();

-- Milliseconds until a claim in any of the name's groups has work, or NULL. p_resolve first retries ended leases.
CREATE OR REPLACE FUNCTION tammarpg._sleep_wait(p_name text,p_scheduled boolean,p_resolve boolean) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE r record; t timestamptz:=clock_timestamp(); best integer;
BEGIN
    -- Group limits only postpone a group's earliest row, so later groups need no exact time.
    FOR r IN
        WITH RECURSIVE page(id) AS (
            SELECT 0::bigint
            UNION ALL
            SELECT least(
                (SELECT b.group_id FROM tammarpg.consumer_pack b WHERE b.state='ready' AND b.scheduled=p_scheduled
                   AND b.group_id>=active.group_id ORDER BY b.group_id LIMIT 1),
                (SELECT d.group_id FROM tammarpg.consumer_delivery d WHERE d.state='ready' AND d.scheduled=p_scheduled
                   AND d.group_id>=active.group_id ORDER BY d.group_id LIMIT 1),
                (SELECT b.group_id FROM tammarpg.consumer_pack b WHERE b.state='inflight'
                   AND b.group_id>=active.group_id ORDER BY b.group_id LIMIT 1),
                (SELECT d.group_id FROM tammarpg.consumer_delivery d WHERE d.state='inflight'
                   AND d.group_id>=active.group_id ORDER BY d.group_id LIMIT 1))
            FROM page p CROSS JOIN LATERAL (
                SELECT g.group_id FROM tammarpg.consumer_group g
                WHERE g.group_name=p_name AND NOT g.paused AND g.group_id>p.id ORDER BY g.group_id LIMIT 1
            ) active WHERE p.id IS NOT NULL
        )
        SELECT g.group_id,g.lane_id,x.leased,least(x.ready,x.leased) AS due
        FROM page p CROSS JOIN LATERAL (SELECT * FROM tammarpg.consumer_group q WHERE q.group_id=p.id OFFSET 0) g
        CROSS JOIN LATERAL (SELECT least(
            (SELECT d.visible_at FROM tammarpg.consumer_delivery d WHERE d.group_id=p.id AND d.state='ready'
               AND d.scheduled=p_scheduled ORDER BY d.visible_at LIMIT 1),
            (SELECT b.visible_at FROM tammarpg.consumer_pack b WHERE b.group_id=p.id AND b.state='ready'
               AND b.scheduled=p_scheduled ORDER BY b.visible_at LIMIT 1)) AS ready,least(
            (SELECT d.ack_due_at FROM tammarpg.consumer_delivery d WHERE d.group_id BETWEEN p.id AND p.id
               AND d.state='inflight' ORDER BY d.group_id,d.ack_due_at LIMIT 1),
            (SELECT b.ack_due_at FROM tammarpg.consumer_pack b WHERE b.group_id BETWEEN p.id AND p.id
               AND b.state='inflight' ORDER BY b.group_id,b.ack_due_at LIMIT 1)) AS leased OFFSET 0) x
        WHERE g.group_name=p_name AND NOT g.paused ORDER BY 4
    LOOP
        EXIT WHEN r.due>=t+best*interval '1 millisecond';
        IF p_resolve AND r.leased<=t THEN PERFORM tammarpg._consumer_timeouts(r.group_id,1000); END IF;
        best:=least(best,tammarpg._event_wait(r.lane_id,p_name,p_scheduled));
        EXIT WHEN best=0;
    END LOOP;
    RETURN best;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg._check_sleep(p_name text,p_scheduled boolean) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_name IS NULL OR octet_length(p_name) NOT BETWEEN 1 AND 128 OR p_scheduled IS NULL THEN
        RAISE invalid_parameter_value;
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'sleeping requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
END
$$;

-- Run these four on one dedicated session, each in its own transaction: listen once, then arm, check until
-- no holders are left, sleep for the shorter wait_ms (NULL: until notified), and disarm on waking.
-- Returns the channel, which every worker of this name and mode shares.
CREATE OR REPLACE FUNCTION tammarpg.listen_events(p_name text,p_scheduled boolean DEFAULT false) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE channel text:=tammarpg._wake_channel(p_name,p_scheduled);
BEGIN
    PERFORM tammarpg._check_sleep(p_name,p_scheduled);
    EXECUTE format('LISTEN %I',channel);
    RETURN channel;
END
$$;

-- With work ready now, returns wait_ms 0 and no sleeper_id.
CREATE OR REPLACE FUNCTION tammarpg.arm_event_sleep(p_name text,p_scheduled boolean,OUT sleeper_id integer,OUT wait_ms integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM tammarpg._check_sleep(p_name,p_scheduled);
    wait_ms:=tammarpg._sleep_wait(p_name,p_scheduled,true);
    IF wait_ms=0 THEN RETURN; END IF;
    -- An old snapshot elsewhere keeps vacuum from removing past sleeps. Start over instead of growing.
    IF pg_relation_size('tammarpg.event_sleeper')>65536 THEN
        BEGIN
            LOCK TABLE tammarpg.event_sleeper IN ACCESS EXCLUSIVE MODE NOWAIT;
            PERFORM tammarpg._wake_all();
            TRUNCATE tammarpg.event_sleeper;
        EXCEPTION WHEN lock_not_available THEN NULL;
        END;
    END IF;
    sleeper_id:=(pg_current_xact_id()::text::bigint & 2147483647)::integer;
    PERFORM pg_advisory_lock(1634828659,sleeper_id);
    INSERT INTO tammarpg.event_sleeper VALUES(sleeper_id,p_name,p_scheduled,
        coalesce(clock_timestamp()+wait_ms*interval '1 millisecond','infinity'));
    PERFORM tammarpg._mark_sleepers();
END
$$;

-- holders are the transactions, among p_holders if given, that may bring work without having seen the sleeper.
CREATE OR REPLACE FUNCTION tammarpg.check_event_sleep(p_name text,p_scheduled boolean,p_holders text[] DEFAULT NULL,
    OUT holders text[],OUT wait_ms integer)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    PERFORM tammarpg._check_sleep(p_name,p_scheduled);
    holders:=ARRAY(SELECT DISTINCT l.virtualtransaction FROM pg_locks l
        WHERE l.locktype='relation' AND l.mode='RowExclusiveLock' AND l.granted
          AND l.database=(SELECT d.oid FROM pg_database d WHERE d.datname=current_database())
          AND l.relation=ANY(ARRAY['tammarpg.shared_event','tammarpg.consumer_delivery','tammarpg.consumer_group',
              'tammarpg.lane','tammarpg.quota']::regclass[]::oid[])
          AND l.pid IS DISTINCT FROM pg_backend_pid() AND (p_holders IS NULL OR l.virtualtransaction=ANY(p_holders)));
    -- In a later snapshot than the locks, so whatever they no longer hold is visible.
    wait_ms:=tammarpg._sleep_wait(p_name,p_scheduled,false);
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.disarm_event_sleep(p_name text,p_scheduled boolean,p_sleeper integer) RETURNS void
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET enable_seqscan=off AS $$
BEGIN
    PERFORM pg_advisory_unlock(1634828659,p_sleeper);
    DELETE FROM tammarpg.event_sleeper s WHERE s.ctid=ANY(ARRAY(SELECT q.ctid FROM tammarpg.event_sleeper q
        WHERE q.group_name=p_name AND q.scheduled=p_scheduled AND q.sleeper_id=p_sleeper FOR UPDATE SKIP LOCKED));
    PERFORM tammarpg._mark_sleepers();
END
$$;
REVOKE ALL ON FUNCTION tammarpg._wake_channel(text,boolean),tammarpg._wake_event(text,boolean,timestamptz),
    tammarpg._sleep_bit(bigint,boolean),tammarpg._asleep(bigint,boolean),
    tammarpg._mark_sleepers(),tammarpg._wake_all(),tammarpg._wake_changed(),tammarpg._sleep_wait(text,boolean,boolean),
    tammarpg._check_sleep(text,boolean),tammarpg.listen_events(text,boolean),
    tammarpg.arm_event_sleep(text,boolean),tammarpg.check_event_sleep(text,boolean,text[]),
    tammarpg.disarm_event_sleep(text,boolean,integer) FROM PUBLIC;
-- Rate and state changes of a shared group. They can end a sleep, so they load after events/idle.sql.
CREATE OR REPLACE FUNCTION tammarpg.set_group_rate(p_key text,p_capacity bigint,p_window interval DEFAULT interval '1 second')
RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._change_group(p_key,NULL,p_capacity,p_window);
    SELECT tammarpg._wake_all();
$$;
CREATE OR REPLACE FUNCTION tammarpg.set_group_state(p_key text,p_state text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_state IS NULL OR p_state NOT IN ('ACTIVE','PAUSED','DRAINING','STOPPED','CANCELLED') THEN
        RAISE EXCEPTION 'invalid group state' USING ERRCODE='22023';
    END IF;
    PERFORM tammarpg._change_group(p_key,p_state,NULL,NULL);
    PERFORM tammarpg._wake_all();
END
$$;
CREATE OR REPLACE FUNCTION tammarpg.pause_group(p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg.set_group_state(p_key,'PAUSED')
$$;
CREATE OR REPLACE FUNCTION tammarpg.resume_group(p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg.set_group_state(p_key,'ACTIVE')
$$;
REVOKE ALL ON FUNCTION tammarpg.set_group_rate(text,bigint,interval),tammarpg.set_group_state(text,text),
    tammarpg.pause_group(text),tammarpg.resume_group(text) FROM PUBLIC;
-- Events and their deliveries commit in one READ COMMITTED transaction.
CREATE OR REPLACE FUNCTION tammarpg._consumer_route_keys(kind text)
RETURNS text[] LANGUAGE plpgsql IMMUTABLE STRICT PARALLEL SAFE
SET search_path=pg_catalog,pg_temp AS $$
DECLARE keys text[]:=ARRAY['*',kind]; pos integer:=0; step integer;
BEGIN
    LOOP
        step:=strpos(substr(kind,pos+1),'.');
        EXIT WHEN step=0;
        pos:=pos+step;
        keys:=array_append(keys,left(kind,pos)||'*');
    END LOOP;
    RETURN keys;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._consumer_route_keys(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION tammarpg._raise_unrouted_consumer_batch()
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RAISE EXCEPTION 'no subscriber for one or more new events' USING ERRCODE='22023';
END
$$;
REVOKE ALL ON FUNCTION tammarpg._raise_unrouted_consumer_batch() FROM PUBLIC;

-- p_required names consumers that must receive the event even before they
-- register. Without it, the statement and plan are exactly the filter route.
CREATE OR REPLACE FUNCTION tammarpg.publish_event(p_lane bigint,p_id uuid,p_type text,p_payload bytea,
    p_at timestamptz DEFAULT NULL,p_ttl interval DEFAULT NULL,p_required text[] DEFAULT NULL)
RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    created timestamptz:=statement_timestamp();
    due timestamptz:=coalesce(p_at,created);
    expiry timestamptz:=due+p_ttl;
    digest bytea:=sha256(p_payload);
    allowed boolean;
    routed bigint;
    named bigint;
    sleepers bigint;
BEGIN
    IF p_lane IS NULL OR p_id IS NULL OR p_type IS NULL OR octet_length(p_type)>128
       OR p_type COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*$'
       OR p_payload IS NULL OR NOT isfinite(p_at) OR NOT isfinite(p_ttl) OR extract(month FROM p_ttl)<>0 OR extract(year FROM p_ttl)<>0
       OR NOT isfinite(expiry) OR expiry<=due THEN
        RAISE EXCEPTION 'invalid event identity, type, payload, schedule or TTL' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'publication requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    -- Lock the subscription set before checking admission.
    SELECT l.accepting INTO STRICT allowed FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE;
    IF NOT allowed THEN RAISE EXCEPTION 'lane closed to publishing' USING ERRCODE='55000'; END IF;
    INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,created_at,scheduled_at,expires_at,payload,signature)
        VALUES (p_id,p_lane,p_type,created,p_at,expiry,p_payload,digest)
        ON CONFLICT (event_id) DO NOTHING;
    IF NOT FOUND THEN
        IF NOT EXISTS(SELECT FROM tammarpg.shared_event e WHERE e.event_id=p_id AND e.lane_id=p_lane
            AND e.event_type=p_type AND e.signature=digest AND e.scheduled_at IS NOT DISTINCT FROM p_at) THEN
            RAISE EXCEPTION 'conflicting event ID' USING ERRCODE='22023';
        END IF;
        RETURN false;
    END IF;
    IF coalesce(cardinality(p_required),0)=0 THEN
        -- See _asleep. Its expression would cost more than this second statement.
        sleepers:=pg_sequence_last_value('tammarpg.event_sleepers'::regclass);
        IF sleepers<>0 THEN
            INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
            SELECT p_id,g.group_id,p_at IS NOT NULL,CASE WHEN NOT g.paused AND sleepers&tammarpg._sleep_bit(g.group_id,p_at IS NOT NULL)<>0
                THEN tammarpg._wake_event(g.group_name,p_at IS NOT NULL,due) ELSE due END,expiry
            FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND g.filters&&(SELECT tammarpg._consumer_route_keys(p_type));
        ELSE
            INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
            SELECT p_id,g.group_id,p_at IS NOT NULL,due,expiry
            FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND g.filters&&(SELECT tammarpg._consumer_route_keys(p_type));
        END IF;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'no subscriber for event type %',p_type USING ERRCODE='22023';
        END IF;
        RETURN true;
    END IF;
    -- Only names never seen on this lane take the provisioning branch.
    WITH routes AS MATERIALIZED (
        SELECT g.group_id,g.group_name,g.paused,g.group_name=ANY(p_required) AS named FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(p_type))
            OR g.group_name=ANY(p_required))
    ), ins AS (
        INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
        SELECT p_id,r.group_id,p_at IS NOT NULL,CASE WHEN NOT r.paused AND tammarpg._asleep(r.group_id,p_at IS NOT NULL)
            THEN tammarpg._wake_event(r.group_name,p_at IS NOT NULL,due) ELSE due END,expiry FROM routes r
    ) SELECT count(*),count(*) FILTER (WHERE r.named) INTO routed,named FROM routes r;
    -- Provisioning validates the names, including more than 64 that all exist.
    IF named<>cardinality(p_required) OR named>64 THEN
        PERFORM tammarpg._provision_consumers(p_lane,p_required);
        INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
        SELECT p_id,g.group_id,p_at IS NOT NULL,CASE WHEN NOT g.paused AND tammarpg._asleep(g.group_id,p_at IS NOT NULL)
            THEN tammarpg._wake_event(g.group_name,p_at IS NOT NULL,due) ELSE due END,expiry
        FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=ANY(p_required)
        ON CONFLICT (event_id,group_id) DO NOTHING;
    END IF;
    RETURN true;
END
$$;

-- Build per-item results from INSERT RETURNING, never a preflight query.
CREATE OR REPLACE FUNCTION tammarpg._publish_events_core(p_lane bigint,p_ids uuid[],p_types text[],
    p_payloads bytea[],p_at timestamptz[],p_ttl interval,p_mask boolean,p_signatures bytea[],
    p_required text[],OUT inserted integer,OUT flags boolean[])
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp
SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    created timestamptz:=statement_timestamp();
    n integer:=cardinality(p_ids);
    allowed boolean;
    packs bigint[];
    routes integer;
    fresh uuid[];
    first_at timestamptz:=p_at[array_lower(p_at,1)];
    first_kind text:=p_types[array_lower(p_types,1)];
    due timestamptz:=coalesce(first_at,created);
    first_id uuid;
    first_body bytea;
    digest bytea;
    sleepers bigint;
BEGIN
    IF n=1 THEN
        -- One event needs no array queries. Same checks, routes and errors as below.
        first_id:=p_ids[array_lower(p_ids,1)];
        first_body:=p_payloads[array_lower(p_payloads,1)];
        digest:=p_signatures[array_lower(p_signatures,1)];
        IF p_lane IS NULL OR cardinality(p_types) IS DISTINCT FROM 1 OR cardinality(p_payloads) IS DISTINCT FROM 1
           OR (p_at IS NOT NULL AND cardinality(p_at)<>1) OR (p_signatures IS NOT NULL AND
               (cardinality(p_signatures)<>1 OR array_ndims(p_signatures)<>1 OR octet_length(digest) IS DISTINCT FROM 32))
           OR array_ndims(p_ids)<>1 OR array_ndims(p_types)<>1 OR array_ndims(p_payloads)<>1 OR array_ndims(p_at)<>1
           OR NOT isfinite(p_ttl) OR extract(month FROM p_ttl)<>0 OR extract(year FROM p_ttl)<>0 OR p_ttl<=interval '0'
           OR first_id IS NULL OR first_body IS NULL OR first_kind IS NULL OR octet_length(first_kind)>128
           OR first_kind COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*$' OR NOT isfinite(first_at) THEN
            RAISE EXCEPTION 'invalid event batch, duplicate ID or TTL' USING ERRCODE='22023';
        END IF;
    ELSIF p_lane IS NULL OR n IS NULL OR n NOT BETWEEN 1 AND 1000 OR cardinality(p_types) IS DISTINCT FROM n
       OR cardinality(p_payloads) IS DISTINCT FROM n OR (p_at IS NOT NULL AND cardinality(p_at)<>n)
       OR (p_signatures IS NOT NULL AND (cardinality(p_signatures)<>n OR array_ndims(p_signatures)<>1
           OR EXISTS(SELECT FROM unnest(p_signatures) s WHERE octet_length(s) IS DISTINCT FROM 32)))
       OR array_ndims(p_ids)<>1 OR array_ndims(p_types)<>1 OR array_ndims(p_payloads)<>1 OR array_ndims(p_at)<>1
       OR NOT isfinite(p_ttl) OR extract(month FROM p_ttl)<>0 OR extract(year FROM p_ttl)<>0 OR p_ttl<=interval '0' OR
       (SELECT count(DISTINCT id) FROM unnest(p_ids) id)<>n OR array_position(p_payloads,NULL) IS NOT NULL
       OR EXISTS (SELECT FROM (SELECT DISTINCT kind FROM unnest(p_types) kind) t WHERE kind IS NULL
         OR octet_length(kind)>128 OR kind COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*$')
       OR EXISTS (SELECT FROM unnest(p_at) t WHERE NOT isfinite(t)) THEN
        RAISE EXCEPTION 'invalid event batch, duplicate ID or TTL' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'publication requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    SELECT l.accepting INTO STRICT allowed FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE;
    IF NOT allowed THEN RAISE EXCEPTION 'lane closed to publishing' USING ERRCODE='55000'; END IF;
    -- Provision once per batch so routing below sees every required group.
    IF cardinality(p_required)>0 AND (cardinality(p_required)>64 OR (SELECT count(*) FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=ANY(p_required))<>cardinality(p_required)) THEN
        PERFORM tammarpg._provision_consumers(p_lane,p_required);
    END IF;
    IF n=1 THEN
        digest:=coalesce(digest,sha256(first_body));
        INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,created_at,scheduled_at,expires_at,payload,signature)
            VALUES (first_id,p_lane,first_kind,created,first_at,coalesce(first_at,created)+p_ttl,first_body,digest)
            ON CONFLICT (event_id) DO NOTHING;
        IF FOUND THEN
            sleepers:=pg_sequence_last_value('tammarpg.event_sleepers'::regclass);
            IF sleepers<>0 THEN
                INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
                SELECT first_id,g.group_id,first_at IS NOT NULL,CASE WHEN NOT g.paused AND sleepers&tammarpg._sleep_bit(g.group_id,first_at IS NOT NULL)<>0
                    THEN tammarpg._wake_event(g.group_name,first_at IS NOT NULL,due) ELSE due END,due+p_ttl
                FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(first_kind))
                    OR g.group_name=ANY(p_required));
            ELSE
                INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
                SELECT first_id,g.group_id,first_at IS NOT NULL,due,due+p_ttl
                FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(first_kind))
                    OR g.group_name=ANY(p_required));
            END IF;
            IF NOT FOUND THEN PERFORM tammarpg._raise_unrouted_consumer_batch(); END IF;
            inserted:=1;
        ELSIF EXISTS(SELECT FROM tammarpg.shared_event e WHERE e.event_id=first_id AND e.lane_id=p_lane
            AND e.event_type=first_kind AND e.signature=digest AND e.scheduled_at IS NOT DISTINCT FROM first_at) THEN
            inserted:=0;
        ELSE
            RAISE EXCEPTION 'conflicting event ID in batch' USING ERRCODE='22023';
        END IF;
        IF p_mask THEN flags:=ARRAY[inserted=1]; END IF;
        RETURN;
    END IF;
    IF n>=8 AND NOT EXISTS(SELECT FROM unnest(p_types) kind WHERE kind<>first_kind)
       AND (p_at IS NULL OR NOT EXISTS(SELECT FROM unnest(p_at) ts WHERE ts IS DISTINCT FROM first_at)) THEN
        -- A homogeneous batch needs one delivery row per group for every 64 events, which a claim of 64
        -- takes whole and a larger claim gathers. A replay conflicts before it writes a body to TOAST.
        SELECT array_agg(nextval('tammarpg.consumer_pack_id')) INTO packs FROM generate_series(1,(n+63)/64);
        WITH ins AS (
            INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,pack_id,created_at,scheduled_at,expires_at,payload,signature)
            SELECT id,p_lane,first_kind,packs[(ord+63)/64],created,first_at,coalesce(first_at,created)+p_ttl,body,coalesce(sig,sha256(body))
            FROM unnest(p_ids,p_payloads,p_signatures) WITH ORDINALITY a(id,body,sig,ord) ORDER BY id
            ON CONFLICT(event_id) DO NOTHING RETURNING event_id,pack_id
        ), parts AS MATERIALIZED (
            SELECT i.pack_id,count(*)::integer AS items,array_agg(i.event_id ORDER BY i.event_id) AS ids,
                   64*(array_position(packs,i.pack_id)-1) AS skipped FROM ins i GROUP BY i.pack_id
        ), members AS (
            -- Keep the published order unless part of the 64 already existed.
            INSERT INTO tammarpg.shared_pack(pack_id,event_ids)
            SELECT p.pack_id,CASE WHEN p.items=least(64,n-p.skipped)
                THEN p_ids[array_lower(p_ids,1)+p.skipped:array_lower(p_ids,1)+p.skipped+63] ELSE p.ids END FROM parts p
        ), routed AS (
            -- Packs become ready a microsecond apart, so claims take them in the published order.
            INSERT INTO tammarpg.consumer_pack(pack_id,group_id,item_count,scheduled,visible_at,expires_at,min_event_id)
            SELECT p.pack_id,g.group_id,p.items,first_at IS NOT NULL,
                   CASE WHEN NOT g.paused AND tammarpg._asleep(g.group_id,first_at IS NOT NULL)
                       THEN tammarpg._wake_event(g.group_name,first_at IS NOT NULL,due) ELSE due END
                       +p.skipped/64*interval '1 microsecond',due+p_ttl,p.ids[1]
            FROM tammarpg.consumer_group g CROSS JOIN parts p
            WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(first_kind))
                OR g.group_name=ANY(p_required)) ORDER BY p.pack_id RETURNING 1
        ) SELECT count(*),array_agg(event_id) FILTER (WHERE p_mask),(SELECT count(*) FROM routed)
        INTO inserted,fresh,routes FROM ins;
        IF inserted>0 AND routes=0 THEN RAISE EXCEPTION 'no subscriber for event type %',first_kind USING ERRCODE='22023'; END IF;
    ELSE
        -- Acquire overlapping IDs in the same order and route each type once.
        WITH ins AS (
            INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,created_at,scheduled_at,expires_at,payload,signature)
            SELECT id,p_lane,kind,created,at_time,coalesce(at_time,created)+p_ttl,body,coalesce(sig,sha256(body))
            FROM unnest(p_ids,p_types,p_payloads,p_at,p_signatures) a(id,kind,body,at_time,sig)
            ORDER BY id ON CONFLICT(event_id) DO NOTHING
            RETURNING event_id,event_type,scheduled_at,expires_at
        ), types AS MATERIALIZED (
            SELECT t.event_type,tammarpg._consumer_route_keys(t.event_type) AS keys
            FROM (SELECT DISTINCT event_type FROM ins) t
        ), routed AS (
            INSERT INTO tammarpg.consumer_delivery(event_id,group_id,scheduled,visible_at,expires_at)
            SELECT e.event_id,coalesce(g.group_id,tammarpg._raise_unrouted_consumer_batch()),
                   e.scheduled_at IS NOT NULL,CASE WHEN CASE WHEN e.scheduled_at IS NULL THEN g.asleep ELSE g.asleep_late END
                       THEN tammarpg._wake_event(g.group_name,e.scheduled_at IS NOT NULL,coalesce(e.scheduled_at,created))
                       ELSE coalesce(e.scheduled_at,created) END,e.expires_at
            FROM ins e JOIN (
                SELECT t.event_type,g.*
                FROM types t LEFT JOIN LATERAL (
                    SELECT c.group_id,c.group_name,NOT c.paused AND tammarpg._asleep(c.group_id,false) AS asleep,
                           NOT c.paused AND tammarpg._asleep(c.group_id,true) AS asleep_late FROM tammarpg.consumer_group c WHERE c.lane_id=p_lane
                      AND (c.filters&&t.keys OR c.group_name=ANY(p_required))
                    OFFSET 0
                ) g ON true
                -- OFFSET 0 resolves each distinct type once before joining back to its events.
                OFFSET 0
            ) g USING(event_type)
        )
        SELECT count(*),array_agg(event_id) FILTER (WHERE p_mask) INTO inserted,fresh FROM ins;
    END IF;
    IF inserted<n AND EXISTS(
        SELECT FROM unnest(p_ids,p_types,p_payloads,p_at,p_signatures) a(id,kind,body,at_time,sig)
        LEFT JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=a.id OFFSET 0) e ON true
        WHERE e.event_id IS NULL OR e.lane_id<>p_lane OR e.event_type<>a.kind
           OR e.scheduled_at IS DISTINCT FROM a.at_time OR e.signature<>coalesce(a.sig,sha256(a.body))
    ) THEN
        RAISE EXCEPTION 'conflicting event ID in batch' USING ERRCODE='22023';
    END IF;
    IF p_mask THEN
        IF inserted=0 OR inserted=n THEN
            flags:=array_fill(inserted=n,ARRAY[n]);
        ELSE
            SELECT array_agg(f.id IS NOT NULL ORDER BY i.ord) INTO flags
            FROM unnest(p_ids) WITH ORDINALITY i(id,ord) LEFT JOIN unnest(fresh) f(id) USING(id);
        END IF;
    END IF;
END
$$;
CREATE OR REPLACE FUNCTION tammarpg._publish_events(p_lane bigint,p_ids uuid[],p_types text[],
    p_payloads bytea[],p_at timestamptz[],p_ttl interval,p_mask boolean,p_required text[],
    OUT inserted integer,OUT flags boolean[])
LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT * FROM tammarpg._publish_events_core(p_lane,p_ids,p_types,p_payloads,p_at,p_ttl,p_mask,NULL,p_required)
$$;

-- Trusted SDK writers hash the original bytes before encoding.
CREATE OR REPLACE FUNCTION tammarpg.publish_encoded_events(p_lane bigint,p_ids uuid[],p_types text[],
    p_payloads bytea[],p_at timestamptz[],p_ttl interval,p_signatures bytea[],p_required text[] DEFAULT NULL)
RETURNS boolean[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    -- PL/pgSQL keeps the plan between calls; before PostgreSQL 18 an SQL function plans each one.
    RETURN (SELECT c.flags FROM tammarpg._publish_events_core(p_lane,p_ids,p_types,p_payloads,p_at,p_ttl,true,p_signatures,p_required) c);
END
$$;
REVOKE ALL ON FUNCTION
    tammarpg._publish_events_core(bigint,uuid[],text[],bytea[],timestamptz[],interval,boolean,bytea[],text[]),
    tammarpg.publish_encoded_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,bytea[],text[]) FROM PUBLIC;
CREATE OR REPLACE FUNCTION tammarpg.publish_events(p_lane bigint,p_ids uuid[],p_types text[],
    p_payloads bytea[],p_at timestamptz[] DEFAULT NULL,p_ttl interval DEFAULT NULL,p_required text[] DEFAULT NULL)
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT inserted FROM tammarpg._publish_events(p_lane,p_ids,p_types,p_payloads,p_at,p_ttl,false,p_required)
$$;
CREATE OR REPLACE FUNCTION tammarpg.publish_events_mask(p_lane bigint,p_ids uuid[],p_types text[],
    p_payloads bytea[],p_at timestamptz[] DEFAULT NULL,p_ttl interval DEFAULT NULL,p_required text[] DEFAULT NULL)
RETURNS boolean[] LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT flags FROM tammarpg._publish_events(p_lane,p_ids,p_types,p_payloads,p_at,p_ttl,true,p_required)
$$;
-- Bound the envelope here. Only trusted SDKs can verify zstd content and member hashes.
CREATE OR REPLACE FUNCTION tammarpg._valid_event_frame(data bytea,items integer)
RETURNS boolean LANGUAGE sql IMMUTABLE PARALLEL SAFE AS $$
    SELECT CASE WHEN pg_catalog.octet_length(data) BETWEEN 31 AND 16777216 THEN
        pg_catalog.substr(data,1,10)=pg_catalog.decode('895450470d0a1a0a0101','hex')
        AND pg_catalog.substr(data,15,4)=pg_catalog.decode('28b52ffd','hex')
        AND (pg_catalog.get_byte(data,18) & 31)=4
        AND pg_catalog.substr(data,11,4) BETWEEN
            pg_catalog.int4send(greatest(pg_catalog.octet_length(data),20+4*items))
            AND pg_catalog.int4send(16777216)
    ELSE false END
$$;

-- Keep single-frame writes free of array copies and multi-frame requests atomic.
CREATE OR REPLACE FUNCTION tammarpg._publish_frames(
    p_lane bigint,p_ids uuid[],p_type text,p_signatures bytea[],p_frame bytea,p_frames bytea[],
    p_at timestamptz,p_ttl interval,p_required text[]
) RETURNS boolean[] LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp
SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    created timestamptz:=statement_timestamp();
    due timestamptz:=coalesce(p_at,created);
    expiry timestamptz:=due+p_ttl;
    n integer:=cardinality(p_ids);
    allowed boolean;
    pack bigint;
    packs bigint[];
    total integer:=(n+63)/64;
    single_frame boolean:=p_frames IS NULL;
BEGIN
    IF p_lane IS NULL OR n IS NULL OR n NOT BETWEEN 2 AND 1000 OR cardinality(p_signatures) IS DISTINCT FROM n
       OR array_ndims(p_ids)<>1 OR array_ndims(p_signatures)<>1
       OR array_lower(p_ids,1)<>1 OR array_lower(p_signatures,1)<>1
       OR array_position(p_ids,NULL) IS NOT NULL
       OR EXISTS(SELECT FROM unnest(p_signatures) s WHERE octet_length(s) IS DISTINCT FROM 32)
       OR (CASE WHEN single_frame THEN n>64 OR NOT tammarpg._valid_event_frame(p_frame,n)
               ELSE n<=64 OR array_ndims(p_frames)<>1 OR array_lower(p_frames,1)<>1
                    OR cardinality(p_frames)<>total
                    OR EXISTS(SELECT FROM unnest(p_frames) WITH ORDINALITY x(data,i)
                        WHERE NOT tammarpg._valid_event_frame(x.data,CASE WHEN x.i=total THEN greatest(2,n-(total-1)*64)
                            WHEN x.i=total-1 AND n%64=1 THEN 63 ELSE 64 END))
          END)
       OR p_type IS NULL OR octet_length(p_type)>128
       OR p_type COLLATE "C" !~ '^[a-zA-Z0-9_-]+([.][a-zA-Z0-9_-]+)*$'
       OR NOT isfinite(p_at) OR NOT isfinite(p_ttl) OR extract(month FROM p_ttl)<>0 OR extract(year FROM p_ttl)<>0
       OR NOT isfinite(expiry) OR expiry<=due THEN
        RAISE EXCEPTION 'invalid frame, membership, type, schedule or TTL' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'publication requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    SELECT l.accepting INTO STRICT allowed FROM tammarpg.lane l WHERE l.lane_id=p_lane FOR KEY SHARE;
    IF NOT allowed THEN RAISE EXCEPTION 'lane closed to publishing' USING ERRCODE='55000'; END IF;
    IF cardinality(p_required)>0 AND (cardinality(p_required)>64 OR (SELECT count(*) FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=ANY(p_required))<>cardinality(p_required)) THEN
        PERFORM tammarpg._provision_consumers(p_lane,p_required);
    END IF;
    -- Plain INSERT skips speculative writes; on conflict, roll back before comparing UUIDs.
    BEGIN
        IF single_frame THEN
            pack:=nextval('tammarpg.consumer_pack_id');
            INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,pack_id,frame_index,created_at,
                                        scheduled_at,expires_at,payload,signature)
            SELECT a.id,p_lane,p_type,pack,a.ord-1,created,p_at,expiry,NULL,a.sig
            FROM unnest(p_ids,p_signatures) WITH ORDINALITY a(id,sig,ord)
            ORDER BY a.id;
        ELSE
            SELECT array_agg(nextval('tammarpg.consumer_pack_id')) INTO packs FROM generate_series(1,total);
            -- Keep a global UUID lock order. A 65-item tail splits into 63+2.
            INSERT INTO tammarpg.shared_event(event_id,lane_id,event_type,pack_id,frame_index,created_at,
                                        scheduled_at,expires_at,payload,signature)
            SELECT a.id,p_lane,p_type,packs[x.part],a.ord-least((x.part-1)*64+1,n-1),
                   created,p_at,expiry,NULL,a.sig
            FROM unnest(p_ids,p_signatures) WITH ORDINALITY a(id,sig,ord)
            CROSS JOIN LATERAL (SELECT CASE WHEN a.ord>=n-1 THEN total ELSE (a.ord+63)/64 END AS part) x
            ORDER BY a.id;
        END IF;
    EXCEPTION WHEN unique_violation THEN
        -- Tell a malformed input array from a legitimate retry.
        IF (SELECT count(DISTINCT id) FROM unnest(p_ids) id)<>n THEN
            RAISE EXCEPTION 'duplicate ID in frame' USING ERRCODE='22023';
        END IF;
        IF NOT EXISTS(
            SELECT FROM unnest(p_ids,p_signatures) a(id,sig)
            LEFT JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=a.id OFFSET 0) e ON true
            WHERE e.event_id IS NULL OR e.lane_id<>p_lane OR e.event_type<>p_type
               OR e.scheduled_at IS DISTINCT FROM p_at OR e.signature<>a.sig
        ) THEN RETURN array_fill(false,ARRAY[n]); END IF;
        RAISE EXCEPTION 'frame needs per-item conflict checks' USING ERRCODE='TP001';
    END;
    IF single_frame THEN
        WITH frame AS (
            INSERT INTO tammarpg.shared_frame(frame_id,data,remaining) VALUES(pack,p_frame,n)
        ), members AS (
            INSERT INTO tammarpg.shared_pack(pack_id,event_ids,frame_type) VALUES(pack,p_ids,p_type)
        )
        INSERT INTO tammarpg.consumer_pack(pack_id,group_id,item_count,scheduled,visible_at,expires_at,min_event_id,batchable)
        SELECT pack,g.group_id,n,p_at IS NOT NULL,CASE WHEN NOT g.paused AND tammarpg._asleep(g.group_id,p_at IS NOT NULL)
            THEN tammarpg._wake_event(g.group_name,p_at IS NOT NULL,due) ELSE due END,expiry,
               (SELECT id FROM unnest(p_ids) id ORDER BY id LIMIT 1),
               n=64 AND substr(p_frame,11,4)<=int4send(1048576)
        FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(p_type))
            OR g.group_name=ANY(p_required));
    ELSE
        WITH boundaries AS MATERIALIZED (
            SELECT i,lo,hi,(SELECT id FROM unnest(p_ids[lo:hi]) id ORDER BY id LIMIT 1) AS first_id,
                   hi-lo=63 AND substr(p_frames[i],11,4)<=int4send(1048576) AS batchable
            FROM generate_series(1,total) i CROSS JOIN LATERAL (
                SELECT least((i-1)*64+1,n-1) lo,CASE WHEN i=total THEN n ELSE least(i*64,n-2) END hi
            ) bounds
        ), frames AS (
            INSERT INTO tammarpg.shared_frame(frame_id,data,remaining)
            SELECT packs[i],p_frames[i],hi-lo+1 FROM boundaries
        ), members AS (
            INSERT INTO tammarpg.shared_pack(pack_id,event_ids,frame_type)
            SELECT packs[i],p_ids[lo:hi],p_type FROM boundaries
        )
        INSERT INTO tammarpg.consumer_pack(pack_id,group_id,item_count,scheduled,visible_at,expires_at,min_event_id,batchable)
        SELECT packs[b.i],g.group_id,b.hi-b.lo+1,p_at IS NOT NULL,CASE WHEN NOT g.paused AND tammarpg._asleep(g.group_id,p_at IS NOT NULL)
            THEN tammarpg._wake_event(g.group_name,p_at IS NOT NULL,due) ELSE due END,expiry,b.first_id,b.batchable
        FROM tammarpg.consumer_group g CROSS JOIN boundaries b
        WHERE g.lane_id=p_lane AND (g.filters&&(SELECT tammarpg._consumer_route_keys(p_type))
            OR g.group_name=ANY(p_required));
    END IF;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'no subscriber for event type %',p_type USING ERRCODE='22023';
    END IF;
    RETURN array_fill(true,ARRAY[n]);
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.publish_frame(
    p_lane bigint,p_ids uuid[],p_type text,p_signatures bytea[],p_frame bytea,
    p_at timestamptz DEFAULT NULL,p_ttl interval DEFAULT NULL,p_required text[] DEFAULT NULL
) RETURNS boolean[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RETURN tammarpg._publish_frames(p_lane,p_ids,p_type,p_signatures,p_frame,NULL,p_at,p_ttl,p_required);
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.publish_frames(
    p_lane bigint,p_ids uuid[],p_type text,p_signatures bytea[],p_frames bytea[],
    p_at timestamptz DEFAULT NULL,p_ttl interval DEFAULT NULL,p_required text[] DEFAULT NULL
) RETURNS boolean[] LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    RETURN tammarpg._publish_frames(p_lane,p_ids,p_type,p_signatures,NULL,p_frames,p_at,p_ttl,p_required);
END
$$;

REVOKE ALL ON FUNCTION
    tammarpg._valid_event_frame(bytea,integer),
    tammarpg._publish_frames(bigint,uuid[],text,bytea[],bytea,bytea[],timestamptz,interval,text[]),
    tammarpg.publish_frame(bigint,uuid[],text,bytea[],bytea,timestamptz,interval,text[]),
    tammarpg.publish_frames(bigint,uuid[],text,bytea[],bytea[],timestamptz,interval,text[]) FROM PUBLIC;
REVOKE ALL ON FUNCTION
    tammarpg._publish_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,boolean,text[]),
    tammarpg.publish_events_mask(bigint,uuid[],text[],bytea[],timestamptz[],interval,text[]),
    tammarpg.publish_event(bigint,uuid,text,bytea,timestamptz,interval,text[]),
    tammarpg.publish_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,text[]) FROM PUBLIC;
-- When a lane's shared limits next admit a claim: 'infinity' while a group is paused, NULL or a past time
-- when nothing defers it. Reads without locks. Prepaid credits outlast the window's count, so any this
-- lane can spend leave the claim to decide. As in _scale_take, group credits serve only a single-key lane
-- without its own credit rows.
CREATE OR REPLACE FUNCTION tammarpg._quota_resume(p_lane bigint,p_keys text[],t timestamptz) RETURNS timestamptz
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE resume_at timestamptz;
BEGIN
    SELECT max(CASE WHEN q.group_state IN ('PAUSED','STOPPED','CANCELLED') THEN 'infinity' ELSE greatest(
        CASE WHEN q.capacity<9223372036854775807 THEN q.group_hold_until END,
        CASE WHEN q.used>=q.capacity THEN q.window_start+make_interval(secs=>q.window_seconds) END) END)
    INTO resume_at FROM tammarpg.quota q WHERE q.quota_key=ANY(p_keys);
    IF resume_at>t AND (EXISTS(SELECT FROM tammarpg.scale_credit s WHERE s.lane_id=p_lane AND s.remaining>0 AND s.valid_until>t)
        OR (cardinality(p_keys)=1 AND NOT EXISTS(SELECT FROM tammarpg.scale_credit s WHERE s.lane_id=p_lane)
            AND EXISTS(SELECT FROM tammarpg.group_credit s WHERE s.group_key=ANY(p_keys)
                AND s.remaining>0 AND s.valid_until>t))) THEN RETURN NULL; END IF;
    RETURN resume_at;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._quota_resume(bigint,text[],timestamptz) FROM PUBLIC;

-- Whether a lease of the group has run out. One group's range sorted by the group first, with sorts off,
-- keeps every plan off the indexes of all groups' deadlines, also one made while nothing was leased.
CREATE OR REPLACE FUNCTION tammarpg._leases_ended(p_group bigint,t timestamptz) RETURNS boolean
LANGUAGE plpgsql STABLE SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off SET enable_sort=off AS $$
BEGIN
    RETURN (SELECT true FROM tammarpg.consumer_pack p WHERE p.state='inflight' AND p.group_id BETWEEN p_group AND p_group
            AND (p.group_id,p.ack_due_at)<=(p_group,t) ORDER BY p.group_id,p.ack_due_at LIMIT 1) IS NOT NULL
        OR (SELECT true FROM tammarpg.consumer_delivery d WHERE d.state='inflight' AND d.group_id BETWEEN p_group AND p_group
            AND (d.group_id,d.ack_due_at)<=(p_group,t) ORDER BY d.group_id,d.ack_due_at LIMIT 1) IS NOT NULL;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._leases_ended(bigint,timestamptz) FROM PUBLIC;

-- Claims and quota reservations roll back together.
-- A plan cached while the tables were nearly empty must still suit a backlog. Without sequential scans,
-- ctid updates stay TID scans; OFFSET 0 keeps each lookup by key; "+0", "||''" and uuid_send(), which
-- sorts like the uuid, keep a query for given receipts off every index but the receipt's.
CREATE OR REPLACE FUNCTION tammarpg.consume_event_frames(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea,member_ids uuid[])
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE
    g record;
    budget tammarpg.consumer_budget%ROWTYPE;
    starts timestamptz;
    spent bigint;
    t timestamptz;
    due timestamptz;
    expiry timestamptz;
    id uuid;
    pos tid;
    positions tid[];
    wanted integer;
    n integer;
    checked boolean:=false;
    locked boolean:=false;
    split_at timestamptz;
    pack_at timestamptz;
    pack_loc tid;
    oldest timestamptz;
    b record;
    pack_ids uuid[];
    prefix text;
    frame_kind text;
    packed boolean;
    packed_count integer;
    room integer;
    locs tid[];
    totals bigint[];
    last timestamptz;
    packs bigint[];
    tickets text[];
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 OR p_scheduled IS NULL
        OR octet_length(p_worker) NOT BETWEEN 1 AND 128
        OR p_worker COLLATE "C" ~ '^[[:space:]]|[[:space:]]$|[[:cntrl:]]' THEN
        RAISE EXCEPTION 'invalid consumer limit, mode or worker' USING ERRCODE='22023';
    END IF;
    IF current_setting('transaction_isolation')<>'read committed' THEN
        RAISE EXCEPTION 'consumption requires READ COMMITTED' USING ERRCODE='0A000';
    END IF;
    SELECT l.quota_keys,c.group_id,c.paused,c.ack_timeout,c.capacity,c.window_seconds,l.ctid AS lane_loc,c.ctid AS group_loc
    INTO STRICT g FROM tammarpg.lane l JOIN tammarpg.consumer_group c ON c.lane_id=l.lane_id
    WHERE l.lane_id=p_lane AND c.group_name=p_name;
    IF g.paused THEN RETURN; END IF;
    LOOP
        t:=clock_timestamp();
        -- Look before locking: a claim that cannot return anything must not write, commit or wait.
        -- Claimed items leave dead index entries before the ready ones until vacuum. Walk past them once
        -- here and start every later scan at the oldest ready item.
        SELECT s.loc,s.visible_at,p.loc,p.visible_at,least(s.visible_at,p.visible_at) INTO pos,split_at,pack_loc,pack_at,oldest
        FROM (SELECT) one LEFT JOIN LATERAL (
            SELECT d.ctid AS loc,d.visible_at FROM tammarpg.consumer_delivery d
            WHERE d.group_id=g.group_id AND d.state='ready' AND d.scheduled=p_scheduled
              AND d.visible_at<=t AND (d.expires_at IS NULL OR d.expires_at>t)
            ORDER BY d.visible_at LIMIT 1
        ) s ON true LEFT JOIN LATERAL (
            SELECT c.ctid AS loc,c.visible_at FROM tammarpg.consumer_pack c
            WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled
              AND c.visible_at<=t AND (c.expires_at IS NULL OR c.expires_at>t)
            ORDER BY c.visible_at LIMIT 1
        ) p ON true;
        IF oldest IS NULL AND (checked OR NOT tammarpg._leases_ended(g.group_id,t)) THEN RETURN; END IF;
        IF NOT locked THEN
            IF g.capacity IS NOT NULL AND EXISTS(SELECT FROM tammarpg.consumer_budget cb WHERE cb.group_id=g.group_id
                AND (cb.hold_until>t OR (cb.used>=g.capacity AND cb.window_start+make_interval(secs=>g.window_seconds)>t))) THEN
                RETURN;
            END IF;
            IF cardinality(g.quota_keys)>0 AND tammarpg._quota_resume(p_lane,g.quota_keys,t)>t THEN RETURN; END IF;
            SELECT l.quota_keys,c.group_id,c.paused,c.ack_timeout,c.capacity,c.window_seconds INTO g
            FROM tammarpg.lane l CROSS JOIN tammarpg.consumer_group c
            WHERE l.ctid=g.lane_loc AND l.lane_id=p_lane AND c.ctid=g.group_loc AND c.lane_id=p_lane AND c.group_name=p_name
            FOR KEY SHARE OF l FOR SHARE OF c;
            IF NOT FOUND THEN
                SELECT l.quota_keys,c.group_id,c.paused,c.ack_timeout,c.capacity,c.window_seconds INTO STRICT g
                FROM tammarpg.lane l JOIN tammarpg.consumer_group c ON c.lane_id=l.lane_id
                WHERE l.lane_id=p_lane AND c.group_name=p_name FOR KEY SHARE OF l FOR SHARE OF c;
            END IF;
            IF g.paused THEN RETURN; END IF;
            locked:=true;
            t:=clock_timestamp();
        END IF;
        packed:=false;
        wanted:=0;
        IF pack_at<=coalesce(split_at,pack_at) THEN
            SELECT c.ctid AS loc,c.pack_id,c.item_count,c.batchable,c.scheduled,c.visible_at,c.expires_at
            INTO b FROM tammarpg.consumer_pack c
            WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled AND c.visible_at>=oldest
              AND c.visible_at<=least(t,split_at) AND (c.expires_at IS NULL OR c.expires_at>t)
            ORDER BY c.visible_at LIMIT 1 FOR UPDATE OF c SKIP LOCKED;
            packed:=FOUND;
        END IF;
        IF NOT packed THEN
            IF p_limit=1 THEN
                SELECT d.ctid,d.visible_at,d.expires_at INTO pos,due,expiry
                FROM tammarpg.consumer_delivery d WHERE d.ctid=pos AND d.group_id=g.group_id AND d.state='ready'
                  AND d.scheduled=p_scheduled AND d.visible_at<=t AND (d.expires_at IS NULL OR d.expires_at>t)
                FOR UPDATE SKIP LOCKED;
                IF NOT FOUND THEN
                    SELECT d.ctid,d.visible_at,d.expires_at INTO pos,due,expiry
                    FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
                      AND d.scheduled=p_scheduled AND d.visible_at>=oldest AND d.visible_at<=t
                      AND (d.expires_at IS NULL OR d.expires_at>t)
                    ORDER BY d.visible_at LIMIT 1 FOR UPDATE SKIP LOCKED;
                END IF;
                IF FOUND THEN wanted:=1; END IF;
            ELSE
                SELECT array_agg(tk.pos),max(tk.ready),min(tk.ex) INTO positions,due,expiry FROM (
                    SELECT d.ctid AS pos,d.visible_at AS ready,d.expires_at AS ex
                    FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.state='ready'
                      AND d.scheduled=p_scheduled AND d.visible_at>=oldest AND d.visible_at<=t
                      AND (d.expires_at IS NULL OR d.expires_at>t)
                    ORDER BY d.visible_at LIMIT p_limit FOR UPDATE SKIP LOCKED
                ) tk;
                wanted:=coalesce(cardinality(positions),0);
                IF wanted BETWEEN 1 AND p_limit-1 AND pack_loc IS NOT NULL THEN
                    -- A small claim that ends one split pack goes on into the next.
                    SELECT c.ctid AS loc,c.pack_id,c.item_count,c.batchable,c.scheduled,c.visible_at,c.expires_at
                    INTO b FROM tammarpg.consumer_pack c
                    WHERE c.ctid=pack_loc AND c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled
                      AND c.visible_at<=t AND (c.expires_at IS NULL OR c.expires_at>t) AND c.item_count>p_limit
                      AND (SELECT s.frame_type IS NULL FROM tammarpg.shared_pack s WHERE s.pack_id=c.pack_id)
                    FOR UPDATE OF c SKIP LOCKED;
                    packed:=FOUND;
                END IF;
            END IF;
            IF wanted=0 THEN
                -- No separate item could be locked. Take a pack even if it became ready after them.
                SELECT c.ctid AS loc,c.pack_id,c.item_count,c.batchable,c.scheduled,c.visible_at,c.expires_at
                INTO b FROM tammarpg.consumer_pack c
                WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled AND c.visible_at>=oldest
                  AND c.visible_at<=t AND (c.expires_at IS NULL OR c.expires_at>t)
                ORDER BY c.visible_at LIMIT 1 FOR UPDATE OF c SKIP LOCKED;
                packed:=FOUND;
            END IF;
        END IF;
        IF packed THEN
            wanted:=least(p_limit,b.item_count);
            due:=greatest(due,b.visible_at);
            expiry:=least(expiry,b.expires_at);
        END IF;
        EXIT WHEN wanted>0;
        -- An empty poll can resolve timeouts without waiting for cron.
        IF checked OR NOT tammarpg._leases_ended(g.group_id,t) THEN RETURN; END IF;
        PERFORM tammarpg._consumer_timeouts(g.group_id,least(1000,greatest(32,p_limit)));
        checked:=true;
    END LOOP;
    IF packed THEN
        packed_count:=b.item_count;
        SELECT s.event_ids,s.frame_type INTO STRICT pack_ids,frame_kind
        FROM tammarpg.shared_pack s WHERE s.pack_id=b.pack_id;
        -- A larger claim gathers the packs that became ready with this one: plain ones up to the limit, or
        -- full frames that no rate limit can split. A reader decides from the first row how to read the rest.
        room:=CASE WHEN frame_kind IS NULL THEN least(p_limit,g.capacity)
                   WHEN b.batchable AND g.capacity IS NULL AND cardinality(g.quota_keys)=0 THEN p_limit END;
        IF room>=packed_count+64 THEN
            -- Lock only what is returned: the caller's transaction may hold the locks for long.
            SELECT array_agg(s.pos ORDER BY s.total),array_agg(s.total ORDER BY s.total),max(s.visible_at) INTO locs,totals,last FROM (
                SELECT q.pos,q.visible_at,packed_count+sum(q.item_count) OVER (ORDER BY q.visible_at,q.pack_id) AS total FROM (
                    SELECT c.ctid AS pos,c.pack_id,c.item_count,c.visible_at FROM tammarpg.consumer_pack c
                    WHERE c.group_id=g.group_id AND c.state='ready' AND c.scheduled=p_scheduled AND c.visible_at>=due
                      AND c.visible_at<=least(t,due+CASE WHEN frame_kind IS NULL THEN interval '15 microseconds' ELSE '0' END)
                      AND c.expires_at IS NOT DISTINCT FROM expiry AND c.ctid<>b.loc AND c.item_count<=64
                      AND CASE WHEN frame_kind IS NOT NULL THEN c.batchable
                               ELSE (SELECT s.frame_type IS NULL FROM tammarpg.shared_pack s WHERE s.pack_id=c.pack_id) END
                    ORDER BY c.visible_at LIMIT (room-packed_count)/64 FOR UPDATE SKIP LOCKED
                ) q
            ) s;
            locs:=b.loc||locs;
            totals:=packed_count||totals;
            wanted:=totals[cardinality(totals)];
            IF frame_kind IS NULL AND wanted<room AND cardinality(totals)>(room-packed_count)/64 THEN
                -- The batch may end in a smaller pack, or the rate limit inside the next one.
                SELECT c.ctid,c.item_count INTO pos,n FROM tammarpg.consumer_pack c
                WHERE c.ctid=(SELECT q.ctid FROM tammarpg.consumer_pack q
                        WHERE q.group_id=g.group_id AND q.state='ready' AND q.scheduled=p_scheduled
                          AND q.visible_at>last AND q.visible_at<=least(t,due+interval '15 microseconds')
                        ORDER BY q.visible_at LIMIT 1)
                  AND c.state='ready' AND c.item_count<=p_limit-wanted AND c.expires_at IS NOT DISTINCT FROM expiry
                  AND (SELECT s.frame_type IS NULL FROM tammarpg.shared_pack s WHERE s.pack_id=c.pack_id)
                FOR UPDATE OF c SKIP LOCKED;
                IF FOUND THEN
                    locs:=locs||pos;
                    wanted:=wanted+n;
                    totals:=totals||wanted::bigint;
                END IF;
            END IF;
        END IF;
    END IF;
    IF g.capacity IS NULL THEN
        IF cardinality(g.quota_keys)=0 THEN
            t:=clock_timestamp();
            IF due>t OR expiry<=t THEN RETURN; END IF;
            n:=wanted;
        ELSE
            SELECT q.granted,q.admitted_at INTO STRICT n,t FROM tammarpg._scale_take(
                p_lane,pg_backend_pid() & 15,wanted,due,expiry) q;
        END IF;
    ELSE
        -- Lock the subscriber first and recheck its window after shared quota locks.
        SELECT * INTO STRICT budget FROM tammarpg.consumer_budget cb WHERE cb.group_id=g.group_id FOR NO KEY UPDATE;
        t:=clock_timestamp();
        IF due>t OR expiry<=t OR budget.hold_until>t THEN RETURN; END IF;
        starts:=date_bin(make_interval(secs=>g.window_seconds),t,'epoch'::timestamptz);
        IF budget.window_start>starts THEN RETURN; END IF;
        spent:=CASE WHEN budget.window_start=starts THEN budget.used ELSE 0 END;
        IF spent>=g.capacity THEN RETURN; END IF;
        n:=least(wanted,g.capacity-spent)::integer;
        IF cardinality(g.quota_keys)>0 THEN
            SELECT q.granted,q.admitted_at INTO STRICT n,t FROM tammarpg._scale_take(
                p_lane,pg_backend_pid() & 15,n,greatest(due,starts,budget.hold_until),
                least(expiry,starts+make_interval(secs=>g.window_seconds))) q;
        END IF;
        IF n>0 THEN
            UPDATE tammarpg.consumer_budget cb SET used=spent+n,window_start=starts WHERE cb.group_id=g.group_id;
        END IF;
    END IF;
    IF n<=0 THEN RETURN; END IF;
    ack_due_at:=t+g.ack_timeout;
    IF totals IS NOT NULL AND n>=packed_count THEN
        WITH issued AS (
            UPDATE tammarpg.consumer_pack c SET state='inflight',
                ticket=left(overlay(tammarpg._uuid7()::text placing '8' from 15 for 1),33),
                worker=p_worker,ack_due_at=consume_event_frames.ack_due_at
            FROM unnest(locs,totals) x(pos,total) WHERE c.ctid=x.pos AND x.total<=n
            RETURNING x.total,c.pack_id,c.ticket
        ) SELECT array_agg(i.pack_id ORDER BY i.total),array_agg(i.ticket ORDER BY i.total),max(i.total)
        INTO packs,tickets,wanted FROM issued i;
        IF packs IS NULL THEN RAISE serialization_failure; END IF;
        IF frame_kind IS NOT NULL THEN
            RETURN QUERY SELECT NULL::uuid,m.frame_type,NULL::bytea,tammarpg._item_ticket(i.ticket,1),
                1,CASE WHEN p_scheduled THEN due END,expiry,consume_event_frames.ack_due_at,
                i.pack_id,NULL::integer,m.data,m.event_ids
            FROM unnest(packs,tickets) i(pack_id,ticket) CROSS JOIN LATERAL (
                SELECT s.frame_type,s.event_ids,f.data FROM tammarpg.shared_pack s
                JOIN tammarpg.shared_frame f ON f.frame_id=s.pack_id WHERE s.pack_id=i.pack_id OFFSET 0) m;
            GET DIAGNOSTICS packed_count=ROW_COUNT;
            IF packed_count<>cardinality(packs) THEN RAISE EXCEPTION 'incomplete packed delivery'; END IF;
            RETURN;
        END IF;
        RETURN QUERY SELECT e.event_id,e.event_type,e.payload,tammarpg._item_ticket(i.ticket,x.i::integer),
            1,e.scheduled_at,e.expires_at,consume_event_frames.ack_due_at,
            NULL::bigint,NULL::integer,NULL::bytea,NULL::uuid[]
        FROM unnest(packs,tickets) WITH ORDINALITY i(pack_id,ticket,ord)
        CROSS JOIN LATERAL (SELECT s.event_ids FROM tammarpg.shared_pack s WHERE s.pack_id=i.pack_id OFFSET 0) m
        CROSS JOIN LATERAL unnest(m.event_ids) WITH ORDINALITY x(id,i)
        CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=x.id
            AND q.payload IS NOT NULL OFFSET 0) e ORDER BY i.ord,x.i;
        GET DIAGNOSTICS packed_count=ROW_COUNT;
        IF packed_count<>wanted THEN RAISE EXCEPTION 'incomplete packed delivery'; END IF;
        n:=n-wanted;
        IF n=0 THEN RETURN; END IF;
        -- The rate limit ends inside the next pack.
        SELECT c.pack_id,c.item_count,s.event_ids INTO STRICT b FROM tammarpg.consumer_pack c
        CROSS JOIN LATERAL (SELECT q.event_ids FROM tammarpg.shared_pack q WHERE q.pack_id=c.pack_id OFFSET 0) s
        WHERE c.ctid=locs[cardinality(packs)+1];
        packed_count:=b.item_count;
        pack_ids:=b.event_ids;
    END IF;
    IF packed AND n=packed_count THEN
        prefix:=left(overlay(tammarpg._uuid7()::text placing '8' from 15 for 1),33);
        UPDATE tammarpg.consumer_pack c SET state='inflight',ticket=prefix,worker=p_worker,
            ack_due_at=consume_event_frames.ack_due_at
        WHERE c.ctid=b.loc;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
        IF frame_kind IS NOT NULL THEN
            -- A ready pack pins all members in their original order.
            SELECT f.data INTO STRICT frame_data FROM tammarpg.shared_frame f
            WHERE f.frame_id=b.pack_id AND f.remaining=n;
            -- Common metadata crosses the wire once.
            event_type:=frame_kind;
            receipt:=tammarpg._item_ticket(prefix,1);
            attempt:=1;
            scheduled_at:=CASE WHEN b.scheduled THEN b.visible_at END;
            expires_at:=b.expires_at;
            frame_id:=b.pack_id;
            member_ids:=pack_ids;
            RETURN NEXT;
            RETURN;
        END IF;
        RETURN QUERY SELECT e.event_id,e.event_type,e.payload,tammarpg._item_ticket(prefix,x.i::integer),
             1,e.scheduled_at,e.expires_at,consume_event_frames.ack_due_at,
             NULL::bigint,NULL::integer,NULL::bytea,NULL::uuid[]
        FROM unnest(pack_ids) WITH ORDINALITY x(id,i)
        CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=x.id
            AND q.payload IS NOT NULL OFFSET 0) e ORDER BY x.i;
        GET DIAGNOSTICS wanted=ROW_COUNT;
        IF wanted<>n THEN RAISE EXCEPTION 'incomplete packed delivery'; END IF;
        RETURN;
    ELSIF packed THEN
        -- Split this subscription only. Its permits are already charged.
        PERFORM tammarpg._expand_delivery(g.group_id,b.pack_id);
        wanted:=coalesce(cardinality(positions),0)+b.item_count;
        SELECT positions||array_agg(d.ctid ORDER BY x.i) INTO positions
        FROM unnest(pack_ids) WITH ORDINALITY x(id,i)
        CROSS JOIN LATERAL (SELECT q.ctid FROM tammarpg.consumer_delivery q WHERE q.event_id=x.id
            AND q.group_id=g.group_id OFFSET 0) d;
        IF cardinality(positions) IS DISTINCT FROM wanted THEN RAISE serialization_failure; END IF;
        pos:=positions[1];
    END IF;
    IF p_limit=1 THEN
        receipt:=tammarpg._uuid7();
        UPDATE tammarpg.consumer_delivery d SET state='inflight',receipt=consume_event_frames.receipt,
            ack_due_at=consume_event_frames.ack_due_at,worker=p_worker,attempt=d.attempt+1,reason=NULL,failed_at=NULL
        WHERE d.ctid=pos RETURNING d.event_id,d.attempt INTO STRICT id,attempt;
        SELECT e.event_id,e.event_type,e.payload,e.scheduled_at,e.expires_at,
               CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index
        INTO STRICT event_id,event_type,payload,scheduled_at,expires_at,frame_id,frame_index FROM tammarpg.shared_event e WHERE e.event_id=id;
        IF payload IS NULL AND frame_id IS NULL THEN RAISE EXCEPTION 'missing shared payload'; END IF;
        IF frame_id IS NOT NULL THEN
            SELECT f.data INTO STRICT frame_data FROM tammarpg.shared_frame f WHERE f.frame_id=consume_event_frames.frame_id;
        END IF;
        RETURN NEXT;
    ELSE
        RETURN QUERY WITH issued AS (
            UPDATE tammarpg.consumer_delivery d SET state='inflight',receipt=tammarpg._uuid7(),
                ack_due_at=consume_event_frames.ack_due_at,worker=p_worker,attempt=d.attempt+1,reason=NULL,failed_at=NULL
            FROM unnest(positions[1:n]) WITH ORDINALITY x(loc,i) WHERE d.ctid=x.loc
            RETURNING x.i,d.event_id,d.receipt,d.attempt,d.ack_due_at
        )
        SELECT i.event_id,e.event_type,e.payload,i.receipt,i.attempt,e.scheduled_at,e.expires_at,i.ack_due_at,
               CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index::integer,
               CASE WHEN e.frame_index IS NOT NULL AND row_number() OVER (PARTITION BY e.pack_id ORDER BY i.i)=1
                   THEN (SELECT f.data FROM tammarpg.shared_frame f WHERE f.frame_id=e.pack_id) END,NULL::uuid[]
        FROM issued i CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=i.event_id
            AND q.closed_at IS NULL OFFSET 0) e ORDER BY i.i;
        GET DIAGNOSTICS wanted=ROW_COUNT;
        IF wanted<>n THEN RAISE EXCEPTION 'incomplete delivery'; END IF;
    END IF;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.consume_event_frames(bigint,text,integer,boolean,text) FROM PUBLIC;

-- Expands frames to one row per event.
CREATE OR REPLACE FUNCTION tammarpg.consume_events_wire(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    -- PL/pgSQL keeps the plan between calls; before PostgreSQL 18 an SQL function plans each one.
    RETURN QUERY
    SELECT coalesce(m.id,f.event_id),f.event_type,
           CASE WHEN m.i IS NULL THEN f.payload ELSE ''::bytea END,
           CASE WHEN m.i>1 THEN tammarpg._item_ticket(left(f.receipt::text,33),m.i::integer) ELSE f.receipt END,
           f.attempt,f.scheduled_at,f.expires_at,f.ack_due_at,f.frame_id,
           coalesce(m.i::integer-1,f.frame_index),
           CASE WHEN m.i IS NULL OR m.i=1 THEN f.frame_data END
    FROM tammarpg.consume_event_frames(p_lane,p_name,p_limit,p_scheduled,p_worker) f
    LEFT JOIN LATERAL unnest(f.member_ids) WITH ORDINALITY m(id,i) ON true;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.consume_events_wire(bigint,text,integer,boolean,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION tammarpg.consume_events(p_lane bigint,p_name text,p_limit integer DEFAULT 1,
    p_scheduled boolean DEFAULT false,p_worker text DEFAULT NULL)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,receipt uuid,attempt integer,
    scheduled_at timestamptz,expires_at timestamptz,ack_due_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT w.event_id,w.event_type,CASE WHEN w.frame_id IS NULL THEN w.payload ELSE tammarpg._wire_required() END,
           w.receipt,w.attempt,w.scheduled_at,w.expires_at,w.ack_due_at
    FROM tammarpg.consume_event_frames(p_lane,p_name,p_limit,p_scheduled,p_worker) w
$$;

-- An ACK settles the packs it covers whole and splits the rest. A replay counts valid members once without
-- rebuilding settled rows.
CREATE OR REPLACE FUNCTION tammarpg._resolve_tickets(p_group bigint,p_receipts uuid[],p_ack boolean) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE b record; n integer:=0;
BEGIN
    FOR b IN
        WITH requested AS (
            SELECT left(x.receipt::text,33) COLLATE "C" AS ticket,
                   array_agg(DISTINCT right(x.receipt::text,3) COLLATE "C" ORDER BY right(x.receipt::text,3) COLLATE "C") AS members
            FROM unnest(p_receipts) x(receipt)
            WHERE get_byte(uuid_send(x.receipt),6)>>4=8 AND right(x.receipt::text,3)<>'000'
            GROUP BY 1
        )
        SELECT c.ctid AS pos,c.pack_id,c.ack_due_at,c.state,c.item_count,r.members FROM tammarpg.consumer_pack c
        JOIN requested r ON r.ticket=c.ticket AND r.members[1]<=lpad(to_hex(c.item_count::integer),3,'0')
        -- Always look packs up by ticket, even in a plan cached while there were few (see consume.sql).
        WHERE c.ticket=ANY(ARRAY(SELECT q.ticket FROM requested q)) AND c.group_id+0=p_group
          AND ((p_ack AND c.state||''='acked') OR (c.state||''='inflight' AND c.ack_due_at>clock_timestamp()))
        ORDER BY c.pack_id+0 FOR UPDATE OF c
    LOOP
        IF b.state='acked' THEN
            n:=n+(SELECT count(*) FROM unnest(b.members) m
                  WHERE m COLLATE "C"<=lpad(to_hex(b.item_count::integer),3,'0'));
        ELSIF b.ack_due_at>clock_timestamp() THEN
            IF p_ack AND cardinality(b.members)=b.item_count
               AND b.members[b.item_count]<=lpad(to_hex(b.item_count::integer),3,'0') THEN
                UPDATE tammarpg.consumer_pack c SET state='acked',ack_due_at=NULL WHERE c.ctid=b.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
                n:=n+b.item_count;
            ELSE
                PERFORM tammarpg._expand_delivery(p_group,b.pack_id);
            END IF;
        END IF;
    END LOOP;
    RETURN n;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg._expand_tickets(p_group bigint,p_receipts uuid[]) RETURNS void
LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._resolve_tickets(p_group,p_receipts,false)
$$;

REVOKE ALL ON FUNCTION tammarpg._expand_tickets(bigint,uuid[]),tammarpg._resolve_tickets(bigint,uuid[],boolean) FROM PUBLIC;

-- Lock all matching packs in the same order as a per-item fallback.
-- The count guard excludes partial sets before any row is updated.
CREATE OR REPLACE FUNCTION tammarpg._ack_complete_frames(p_group bigint,p_prefixes text[])
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE matched integer; n integer;
BEGIN
    WITH locked AS MATERIALIZED (
        SELECT c.ctid AS pos,c.state,c.ack_due_at,c.item_count
        FROM tammarpg.consumer_pack c
        WHERE c.group_id+0=p_group AND c.ticket=ANY(p_prefixes)
          AND c.state IN ('inflight','acked')
        ORDER BY c.pack_id+0 FOR UPDATE
    ), changed AS (
        UPDATE tammarpg.consumer_pack c SET state='acked',ack_due_at=NULL
        FROM locked l WHERE (SELECT count(*) FROM locked WHERE item_count=64)=cardinality(p_prefixes)
          AND c.ctid=l.pos AND l.state='inflight' AND l.ack_due_at>clock_timestamp() RETURNING 1
    )
    SELECT (SELECT count(*) FROM locked WHERE item_count=64),64*((SELECT count(*) FROM changed)+
        (SELECT count(*) FROM locked WHERE state='acked')) INTO matched,n;
    IF matched=cardinality(p_prefixes) THEN RETURN n; END IF;
    RETURN NULL;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.ack_event_frames(p_lane bigint,p_name text,p_starts uuid[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE gid bigint; prefixes text[]; amount integer:=cardinality(p_starts);
    first_id text;
    item record;
BEGIN
    IF amount IS NULL OR amount NOT BETWEEN 1 AND 15 OR array_ndims(p_starts)<>1 THEN RETURN NULL; END IF;
    -- A single group has no lock ordering or partial set to unwind.
    IF amount=1 THEN
        first_id:=p_starts[array_lower(p_starts,1)]::text;
        IF first_id IS NULL OR substr(first_id,15,1)<>'8' OR right(first_id,3)<>'001' THEN RETURN NULL; END IF;
        SELECT c.ctid AS pos,c.state,c.ack_due_at INTO item
        FROM tammarpg.consumer_group g JOIN tammarpg.consumer_pack c ON c.group_id=g.group_id
        WHERE g.lane_id=p_lane AND g.group_name=p_name
          AND c.ticket=left(first_id,33) AND c.item_count=64 FOR UPDATE OF c;
        IF NOT FOUND THEN RETURN NULL; END IF;
        IF item.state='acked' THEN RETURN 64; END IF;
        IF item.state<>'inflight' OR item.ack_due_at<=clock_timestamp() THEN RETURN 0; END IF;
        UPDATE tammarpg.consumer_pack SET state='acked',ack_due_at=NULL WHERE ctid=item.pos;
        IF NOT FOUND THEN RAISE serialization_failure; END IF;
        RETURN 64;
    END IF;
    SELECT array_agg(left(x.r::text,33)) INTO prefixes FROM unnest(p_starts) x(r)
    WHERE get_byte(uuid_send(x.r),6)>>4=8 AND right(x.r::text,3)='001';
    IF cardinality(prefixes) IS DISTINCT FROM amount THEN RETURN NULL; END IF;
    SELECT g.group_id INTO STRICT gid FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND g.group_name=p_name;
    RETURN tammarpg._ack_complete_frames(gid,prefixes);
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.ack_events(p_lane bigint,p_name text,p_receipts uuid[])
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE r1 record; first_ticket uuid; prefix text; gid bigint; n integer; amount integer:=cardinality(p_receipts);
    prefixes text[]; replayed integer:=0;
BEGIN
    IF amount IS NULL OR amount NOT BETWEEN 1 AND 1000 OR array_ndims(p_receipts)<>1
        OR array_position(p_receipts,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'expected 1..1000 receipts' USING ERRCODE='22023';
    END IF;
    SELECT g.group_id INTO STRICT gid FROM tammarpg.consumer_group g WHERE g.lane_id=p_lane AND g.group_name=p_name;
    first_ticket:=p_receipts[array_lower(p_receipts,1)];
    IF get_byte(uuid_send(first_ticket),6)>>4=8 AND amount>1 THEN
        prefix:=left(first_ticket::text,33);
        -- A complete sequence of frames can be ACKed in place. Lock in the
        -- same order as _expand_tickets and check deadlines after locking.
        IF amount>=128 AND amount%64=0 AND left(p_receipts[array_upper(p_receipts,1)]::text,33)<>prefix THEN
            SELECT array_agg(left(p_receipts[i]::text,33) ORDER BY i) INTO prefixes
            FROM generate_series(array_lower(p_receipts,1),array_upper(p_receipts,1),64) i;
            IF NOT EXISTS (SELECT FROM unnest(p_receipts) WITH ORDINALITY x(val,i)
                WHERE x.val<>tammarpg._item_ticket(prefixes[1+(x.i-1)/64],1+((x.i-1)%64)::integer)) THEN
                n:=tammarpg._ack_complete_frames(gid,prefixes);
                IF n IS NOT NULL THEN RETURN n; END IF;
            END IF;
        END IF;
        -- Only a complete, ordered receipt list qualifies for the fast path.
        IF NOT EXISTS (SELECT FROM unnest(p_receipts) WITH ORDINALITY x(val,i)
              WHERE x.val<>tammarpg._item_ticket(prefix,x.i::integer)) THEN
            SELECT c.ctid AS pos,c.state,c.ack_due_at INTO r1 FROM tammarpg.consumer_pack c
            WHERE c.group_id=gid AND c.ticket=prefix AND c.item_count=amount FOR UPDATE;
            IF FOUND THEN
                IF r1.state='acked' THEN RETURN amount; END IF;
                IF r1.state<>'inflight' OR r1.ack_due_at<=clock_timestamp() THEN RETURN 0; END IF;
                UPDATE tammarpg.consumer_pack SET state='acked',ack_due_at=NULL WHERE ctid=r1.pos;
                IF NOT FOUND THEN RAISE serialization_failure; END IF;
                RETURN amount;
            END IF;
        END IF;
    END IF;
    IF get_byte(uuid_send(first_ticket),6)>>4=8 OR (amount>1 AND EXISTS (
        SELECT FROM unnest(p_receipts) r WHERE get_byte(uuid_send(r),6)>>4=8)) THEN
        replayed:=tammarpg._resolve_tickets(gid,p_receipts,true);
        IF replayed=amount THEN RETURN replayed; END IF;
    END IF;
    IF amount=1 THEN
        UPDATE tammarpg.consumer_delivery d SET state='acked',ack_due_at=NULL WHERE d.receipt=first_ticket
          AND d.group_id+0=gid AND d.state||''='inflight' AND d.ack_due_at>clock_timestamp();
        IF FOUND THEN RETURN 1; END IF;
        RETURN (SELECT count(*) FROM tammarpg.consumer_delivery d WHERE d.receipt=first_ticket
          AND d.group_id+0=gid AND d.state||''='acked');
    END IF;
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.state,d.ack_due_at FROM tammarpg.consumer_delivery d
        WHERE d.receipt=ANY(p_receipts) AND d.group_id+0=gid AND d.state IN ('inflight','acked')
        ORDER BY uuid_send(d.event_id) FOR UPDATE
    ), changed AS (
        UPDATE tammarpg.consumer_delivery d SET state='acked',ack_due_at=NULL
        FROM locked r WHERE d.ctid=r.pos AND r.state='inflight' AND r.ack_due_at>clock_timestamp() RETURNING 1
    )
    SELECT ((SELECT count(*) FROM changed)+(SELECT count(*) FROM locked WHERE state='acked'))::integer INTO n;
    RETURN n+replayed;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.consume_events(bigint,text,integer,boolean,text),
    tammarpg._ack_complete_frames(bigint,text[]),
    tammarpg.ack_event_frames(bigint,text,uuid[]),
    tammarpg.ack_events(bigint,text,uuid[]) FROM PUBLIC;

-- Lists ready lanes without claiming: one index probe per subscription, whatever the backlog. Leaves out
-- lanes whose limit is spent until the next window; the claim stays authoritative for all of it.
CREATE OR REPLACE FUNCTION tammarpg.ready_event_lanes(p_name text,p_scheduled boolean DEFAULT false,
    p_after bigint DEFAULT 0,p_limit integer DEFAULT 128)
RETURNS TABLE(lanes bigint[],next_group bigint)
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
BEGIN
    IF p_name IS NULL OR octet_length(p_name) NOT BETWEEN 1 AND 128
       OR p_scheduled IS NULL OR p_after IS NULL OR p_after<0
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN
        RAISE invalid_parameter_value;
    END IF;
    RETURN QUERY
    WITH RECURSIVE page(id,step) AS (
        SELECT p_after,0
        UNION ALL
        SELECT least(
            (SELECT b.group_id FROM tammarpg.consumer_pack b
             WHERE b.state='ready' AND b.scheduled=p_scheduled AND b.group_id>=active.group_id ORDER BY b.group_id LIMIT 1),
            (SELECT d.group_id FROM tammarpg.consumer_delivery d
             WHERE d.state='ready' AND d.scheduled=p_scheduled AND d.group_id>=active.group_id ORDER BY d.group_id LIMIT 1)
        ),p.step+1
        FROM page p
        -- Skip-scan past paused or unrelated subscriptions.
        CROSS JOIN LATERAL (
            SELECT g.group_id FROM tammarpg.consumer_group g
            WHERE g.group_name=p_name AND NOT g.paused AND g.group_id>p.id
            ORDER BY g.group_id LIMIT 1
        ) active
        WHERE p.id IS NOT NULL AND p.step<p_limit
    ), candidates AS MATERIALIZED (
        SELECT id FROM page WHERE step>0 AND id IS NOT NULL
    )
    SELECT ARRAY(
        SELECT g.lane_id FROM candidates c
        CROSS JOIN LATERAL (SELECT * FROM tammarpg.consumer_group q WHERE q.group_id=c.id OFFSET 0) g
        CROSS JOIN LATERAL (SELECT * FROM tammarpg.lane q WHERE q.lane_id=g.lane_id OFFSET 0) l
        WHERE g.group_name=p_name AND NOT g.paused
          AND (g.capacity IS NULL OR NOT EXISTS(SELECT FROM tammarpg.consumer_budget cb WHERE cb.group_id=g.group_id
              AND (cb.hold_until>statement_timestamp() OR (cb.used>=g.capacity
                  AND cb.window_start+make_interval(secs=>g.window_seconds)>statement_timestamp())) OFFSET 0))
          AND (cardinality(l.quota_keys)=0 OR (tammarpg._quota_resume(l.lane_id,l.quota_keys,
              statement_timestamp())>statement_timestamp()) IS NOT TRUE)
          AND (EXISTS(SELECT FROM tammarpg.consumer_pack b WHERE b.group_id=c.id AND b.state='ready'
                      AND b.scheduled=p_scheduled AND b.visible_at<=statement_timestamp() OFFSET 0)
            OR EXISTS(SELECT FROM tammarpg.consumer_delivery d WHERE d.group_id=c.id AND d.state='ready'
                      AND d.scheduled=p_scheduled AND d.visible_at<=statement_timestamp() OFFSET 0))
        ORDER BY c.id
    ),CASE WHEN count(*)=p_limit THEN max(id) END FROM candidates;
END
$$;

-- ready_event_lanes plus lane weights for weighted worker turns.
CREATE OR REPLACE FUNCTION tammarpg.ready_event_turns(p_name text,p_scheduled boolean DEFAULT false,
    p_after bigint DEFAULT 0,p_limit integer DEFAULT 128)
RETURNS TABLE(lanes bigint[],next_group bigint,weights smallint[])
LANGUAGE plpgsql STABLE SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
BEGIN
    IF p_name IS NULL OR octet_length(p_name) NOT BETWEEN 1 AND 128
       OR p_scheduled IS NULL OR p_after IS NULL OR p_after<0
       OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN
        RAISE invalid_parameter_value;
    END IF;
    RETURN QUERY
    WITH RECURSIVE page(id,step) AS (
        SELECT p_after,0
        UNION ALL
        SELECT least(
            (SELECT b.group_id FROM tammarpg.consumer_pack b
             WHERE b.state='ready' AND b.scheduled=p_scheduled AND b.group_id>=active.group_id ORDER BY b.group_id LIMIT 1),
            (SELECT d.group_id FROM tammarpg.consumer_delivery d
             WHERE d.state='ready' AND d.scheduled=p_scheduled AND d.group_id>=active.group_id ORDER BY d.group_id LIMIT 1)
        ),p.step+1
        FROM page p
        -- Skip-scan past paused or unrelated subscriptions.
        CROSS JOIN LATERAL (
            SELECT g.group_id FROM tammarpg.consumer_group g
            WHERE g.group_name=p_name AND NOT g.paused AND g.group_id>p.id
            ORDER BY g.group_id LIMIT 1
        ) active
        WHERE p.id IS NOT NULL AND p.step<p_limit
    ), candidates AS MATERIALIZED (
        SELECT id FROM page WHERE step>0 AND id IS NOT NULL
    )
    -- Weights stay NULL while every ready lane has the default weight.
    SELECT coalesce(r.lanes,ARRAY[]::bigint[]),k.next_group,CASE WHEN r.weighted THEN r.weights END
    FROM (SELECT CASE WHEN count(*)=p_limit THEN max(id) END AS next_group FROM candidates) k
    CROSS JOIN (
        SELECT array_agg(s.lane_id) AS lanes,array_agg(s.weight) AS weights,bool_or(s.weight<>1) AS weighted
        FROM (
            SELECT g.lane_id,l.weight FROM candidates c
            CROSS JOIN LATERAL (SELECT * FROM tammarpg.consumer_group q WHERE q.group_id=c.id OFFSET 0) g
            CROSS JOIN LATERAL (SELECT * FROM tammarpg.lane q WHERE q.lane_id=g.lane_id OFFSET 0) l
            WHERE g.group_name=p_name AND NOT g.paused
              AND (g.capacity IS NULL OR NOT EXISTS(SELECT FROM tammarpg.consumer_budget cb WHERE cb.group_id=g.group_id
                  AND (cb.hold_until>statement_timestamp() OR (cb.used>=g.capacity
                      AND cb.window_start+make_interval(secs=>g.window_seconds)>statement_timestamp())) OFFSET 0))
              AND (cardinality(l.quota_keys)=0 OR (tammarpg._quota_resume(l.lane_id,l.quota_keys,
                  statement_timestamp())>statement_timestamp()) IS NOT TRUE)
              AND (EXISTS(SELECT FROM tammarpg.consumer_pack b WHERE b.group_id=c.id AND b.state='ready'
                          AND b.scheduled=p_scheduled AND b.visible_at<=statement_timestamp() OFFSET 0)
                OR EXISTS(SELECT FROM tammarpg.consumer_delivery d WHERE d.group_id=c.id AND d.state='ready'
                          AND d.scheduled=p_scheduled AND d.visible_at<=statement_timestamp() OFFSET 0))
            ORDER BY c.id
        ) s
    ) r;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.ready_event_lanes(text,boolean,bigint,integer),
    tammarpg.ready_event_turns(text,boolean,bigint,integer) FROM PUBLIC;
-- Measure retries from failure or deadline, regardless of scheduler lag.
CREATE OR REPLACE FUNCTION tammarpg._consumer_retry(p_delay interval,p_ceiling interval,p_attempt integer)
RETURNS interval LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE AS $$
    SELECT pg_catalog.make_interval(secs=>least(extract(epoch FROM p_ceiling)::float8,
        extract(epoch FROM p_delay)::float8*pg_catalog.power(2::float8,least(40,p_attempt-1))))
$$;

CREATE OR REPLACE FUNCTION tammarpg.fail_events(p_lane bigint,p_name text,p_receipts uuid[],p_error text)
RETURNS integer LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp
SET TimeZone='UTC' SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; n integer;
BEGIN
    IF p_error IS NULL OR octet_length(p_error) NOT BETWEEN 1 AND 2048 OR p_receipts IS NULL
        OR cardinality(p_receipts) NOT BETWEEN 1 AND 1000 OR array_ndims(p_receipts)<>1
        OR array_position(p_receipts,NULL) IS NOT NULL THEN
        RAISE EXCEPTION 'expected receipts and 1..2048 error bytes' USING ERRCODE='22023';
    END IF;
    SELECT * INTO STRICT g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    IF EXISTS (SELECT FROM unnest(p_receipts) r WHERE get_byte(uuid_send(r),6)>>4=8) THEN
        PERFORM tammarpg._expand_tickets(g.group_id,p_receipts);
    END IF;
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.ack_due_at,d.attempt,d.expires_at FROM tammarpg.consumer_delivery d
        WHERE d.receipt=ANY(p_receipts) AND d.group_id+0=g.group_id AND d.state||''='inflight'
        ORDER BY uuid_send(d.event_id) FOR UPDATE
    ), checked AS MATERIALIZED (
        SELECT r.*,clock_timestamp() AS t FROM locked r
    ), decisions AS MATERIALIZED (
        SELECT c.*,c.t+tammarpg._consumer_retry(g.retry_delay,g.retry_max,c.attempt) AS due
        FROM checked c WHERE c.ack_due_at>c.t
    )
    UPDATE tammarpg.consumer_delivery d SET
        state=CASE WHEN r.attempt<=g.max_retries AND (r.expires_at IS NULL OR r.due<r.expires_at)
            THEN 'ready' ELSE 'dead' END,
        attempt=least(r.attempt,2147483646),reason=p_error,failed_at=r.t,visible_at=r.due,ack_due_at=NULL,receipt=NULL
    FROM decisions r WHERE d.ctid=r.pos;
    GET DIAGNOSTICS n=ROW_COUNT;
    -- A retry can come before the lease deadline that a sleeper waits for.
    IF tammarpg._asleep(g.group_id,false) THEN PERFORM tammarpg._wake_event(p_name,false,clock_timestamp()+g.retry_delay); END IF;
    IF tammarpg._asleep(g.group_id,true) THEN PERFORM tammarpg._wake_event(p_name,true,clock_timestamp()+g.retry_delay); END IF;
    RETURN n;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg._consumer_timeouts(p_group bigint,p_limit integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET enable_seqscan=off AS $$
DECLARE t timestamptz:=clock_timestamp(); n integer;
BEGIN
    PERFORM tammarpg._expand_overdue(p_group,p_limit);
    WITH global_due AS (
        SELECT d.ctid AS pos,d.group_id,d.attempt,d.ack_due_at,d.expires_at FROM tammarpg.consumer_delivery d
        WHERE p_group IS NULL AND d.state='inflight' AND d.ack_due_at<=t
        ORDER BY d.ack_due_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), group_due AS (
        SELECT d.ctid AS pos,d.group_id,d.attempt,d.ack_due_at,d.expires_at FROM tammarpg.consumer_delivery d
        WHERE p_group IS NOT NULL AND d.group_id=p_group AND d.state='inflight'
          AND (d.group_id,d.ack_due_at)<=(p_group,t)
        ORDER BY d.ack_due_at LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), due AS (
        SELECT * FROM global_due UNION ALL SELECT * FROM group_due
    ), decisions AS MATERIALIZED (
        SELECT r.*,g.max_retries,r.ack_due_at+tammarpg._consumer_retry(g.retry_delay,g.retry_max,r.attempt) AS next_try
        FROM due r JOIN tammarpg.consumer_group g ON g.group_id=r.group_id
    )
    UPDATE tammarpg.consumer_delivery d SET
        state=CASE WHEN r.attempt<=r.max_retries AND (r.expires_at IS NULL OR
             greatest(t,r.next_try)<r.expires_at) THEN 'ready' ELSE 'dead' END,
        attempt=least(r.attempt,2147483646),visible_at=r.next_try,reason='ack_timeout',failed_at=r.ack_due_at,ack_due_at=NULL,receipt=NULL
    FROM decisions r WHERE d.ctid=r.pos;
    GET DIAGNOSTICS n=ROW_COUNT;
    RETURN n;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.consumer_dead_letters_wire(p_lane bigint,p_name text,p_limit integer DEFAULT 100)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,attempt integer,reason text,
    failed_at timestamptz,worker text,scheduled_at timestamptz,expires_at timestamptz,
    frame_id bigint,frame_index integer,frame_data bytea)
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
-- Prefer the grouped date-and-ID order over sorting rows from the global maintenance indexes.
SET enable_incremental_sort=off SET enable_seqscan=off AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; t timestamptz:=clock_timestamp();
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 1000 THEN RAISE invalid_parameter_value; END IF;
    SELECT * INTO STRICT g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    -- Read-only including terminal timeouts even before the next scheduler tick.
    -- An item beyond its source's page cannot enter the merged page.
    RETURN QUERY WITH failed(event_id,attempt,reason,failed_at,worker) AS (
        (SELECT d.event_id,d.attempt,d.reason,d.failed_at,d.worker FROM tammarpg.consumer_delivery d
         WHERE d.group_id=g.group_id AND d.state='dead'
         ORDER BY d.failed_at,d.event_id LIMIT p_limit)
        UNION ALL
        (SELECT d.event_id,d.attempt,'ack_timeout',d.ack_due_at,d.worker FROM tammarpg.consumer_delivery d
         WHERE d.group_id=g.group_id AND d.state='inflight' AND (d.group_id,d.ack_due_at)<=(g.group_id,t)
           AND (d.attempt>g.max_retries OR d.expires_at<=greatest(t,d.ack_due_at+
               tammarpg._consumer_retry(g.retry_delay,g.retry_max,d.attempt)))
         ORDER BY d.ack_due_at,d.event_id LIMIT p_limit)
        UNION ALL
        (SELECT d.event_id,d.attempt,'expired',d.expires_at,d.worker FROM tammarpg.consumer_delivery d
         WHERE d.group_id=g.group_id AND d.state='ready' AND d.expires_at IS NOT NULL
           AND (d.group_id,d.expires_at)<=(g.group_id,t) AND (g.required OR d.attempt>0)
         ORDER BY d.expires_at,d.event_id LIMIT p_limit)
        UNION ALL
        SELECT x.id,1,'ack_timeout',p.ack_due_at,p.worker
        FROM (
            -- Every skipped pack comes after at least p_limit member UUIDs.
            SELECT b.pack_id,b.ack_due_at,b.worker
            FROM tammarpg.consumer_pack b
            WHERE b.group_id=g.group_id AND b.state='inflight' AND (b.group_id,b.ack_due_at)<=(g.group_id,t)
              AND (g.max_retries=0 OR b.expires_at<=greatest(t,b.ack_due_at+g.retry_delay))
            ORDER BY b.ack_due_at,b.min_event_id LIMIT p_limit
        ) p CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_pack q WHERE q.pack_id=p.pack_id OFFSET 0) s
        CROSS JOIN LATERAL unnest(s.event_ids) x(id)
        UNION ALL
        SELECT x.id,0,'expired',p.expires_at,NULL
        FROM (
            SELECT b.pack_id,b.expires_at
            FROM tammarpg.consumer_pack b
            WHERE g.required AND b.group_id=g.group_id AND b.state='ready' AND b.expires_at IS NOT NULL
              AND (b.group_id,b.expires_at)<=(g.group_id,t)
            ORDER BY b.expires_at,b.min_event_id LIMIT p_limit
        ) p CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_pack q WHERE q.pack_id=p.pack_id OFFSET 0) s
        CROSS JOIN LATERAL unnest(s.event_ids) x(id)
    ), page AS MATERIALIZED (
        SELECT f.* FROM failed f ORDER BY f.failed_at,f.event_id LIMIT p_limit
    )
    SELECT f.event_id,e.event_type,e.payload,f.attempt,f.reason,f.failed_at,f.worker,
           e.scheduled_at,e.expires_at,
           CASE WHEN e.frame_index IS NOT NULL THEN e.pack_id END,e.frame_index::integer,
           CASE WHEN e.frame_index IS NOT NULL AND
                row_number() OVER (PARTITION BY e.pack_id ORDER BY f.failed_at,f.event_id)=1
             THEN (SELECT z.data FROM tammarpg.shared_frame z WHERE z.frame_id=e.pack_id) END
    FROM page f CROSS JOIN LATERAL (SELECT * FROM tammarpg.shared_event q WHERE q.event_id=f.event_id OFFSET 0) e
    ORDER BY f.failed_at,f.event_id;
END
$$;

REVOKE ALL ON FUNCTION tammarpg.consumer_dead_letters_wire(bigint,text,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION tammarpg.consumer_dead_letters(p_lane bigint,p_name text,p_limit integer DEFAULT 100)
RETURNS TABLE(event_id uuid,event_type text,payload bytea,attempt integer,reason text,
    failed_at timestamptz,worker text,scheduled_at timestamptz,expires_at timestamptz)
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT w.event_id,w.event_type,CASE WHEN w.frame_id IS NULL THEN w.payload ELSE tammarpg._wire_required() END,
           w.attempt,w.reason,w.failed_at,w.worker,w.scheduled_at,w.expires_at
    FROM tammarpg.consumer_dead_letters_wire(p_lane,p_name,p_limit) w
$$;

-- Redrive one subscription without extending the original TTL.
CREATE OR REPLACE FUNCTION tammarpg._resolve_delivery(p_lane bigint,p_name text,p_ids uuid[],p_replay boolean)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET enable_seqscan=off AS $$
DECLARE g tammarpg.consumer_group%ROWTYPE; n integer; b record; cutoff timestamptz;
BEGIN
    IF p_ids IS NULL OR cardinality(p_ids) NOT BETWEEN 1 AND 1000 OR array_ndims(p_ids)<>1
       OR array_position(p_ids,NULL) IS NOT NULL THEN RAISE invalid_parameter_value; END IF;
    SELECT * INTO STRICT g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    cutoff:=clock_timestamp();
    FOR b IN SELECT c.pack_id,c.expires_at FROM tammarpg.consumer_pack c WHERE c.group_id=g.group_id
        AND c.pack_id IN (SELECT e.pack_id FROM tammarpg.shared_event e WHERE e.event_id=ANY(p_ids))
        AND (NOT p_replay OR c.expires_at IS NULL OR c.expires_at>cutoff)
        AND ((c.state='inflight' AND c.ack_due_at<=cutoff AND
                (g.max_retries=0 OR c.expires_at<=greatest(cutoff,c.ack_due_at+g.retry_delay)))
             OR (c.state='ready' AND g.required AND c.expires_at<=cutoff))
        ORDER BY c.pack_id FOR UPDATE
    LOOP
        IF NOT p_replay OR b.expires_at IS NULL OR b.expires_at>clock_timestamp() THEN
            PERFORM tammarpg._expand_delivery(g.group_id,b.pack_id);
        END IF;
    END LOOP;
    WITH locked AS MATERIALIZED (
        SELECT d.ctid AS pos,d.state,d.ack_due_at,d.attempt,d.expires_at
        FROM tammarpg.consumer_delivery d WHERE d.group_id=g.group_id AND d.event_id=ANY(p_ids)
        ORDER BY d.event_id FOR UPDATE
    ), checked AS MATERIALIZED (SELECT r.*,clock_timestamp() AS t FROM locked r)
    UPDATE tammarpg.consumer_delivery d SET
        state=CASE WHEN p_replay THEN 'ready' ELSE 'discarded' END,
        attempt=CASE WHEN p_replay THEN 0 ELSE d.attempt END,
        receipt=NULL,ack_due_at=NULL,visible_at=r.t,reason=NULL,worker=NULL,failed_at=NULL
    FROM checked r WHERE d.ctid=r.pos AND (NOT p_replay OR r.expires_at IS NULL OR r.expires_at>r.t)
      AND (r.state='dead' OR (r.state='ready' AND r.expires_at<=r.t AND (g.required OR r.attempt>0))
        OR (r.state='inflight' AND r.ack_due_at<=r.t AND (r.attempt>g.max_retries OR
          r.expires_at<=greatest(r.t,r.ack_due_at+tammarpg._consumer_retry(g.retry_delay,g.retry_max,r.attempt)))));
    GET DIAGNOSTICS n=ROW_COUNT;
    IF p_replay THEN
        PERFORM tammarpg._wake_event(p_name,m.late,clock_timestamp()) FROM (VALUES (false),(true)) m(late);
    END IF;
    RETURN n;
END
$$;
CREATE OR REPLACE FUNCTION tammarpg.redrive_events(p_lane bigint,p_name text,p_ids uuid[])
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._resolve_delivery(p_lane,p_name,p_ids,true)
$$;
CREATE OR REPLACE FUNCTION tammarpg.discard_events(p_lane bigint,p_name text,p_ids uuid[])
RETURNS integer LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._resolve_delivery(p_lane,p_name,p_ids,false)
$$;

-- Cancels one event that waits for an attempt, in one group or, with p_name NULL, in every group that still
-- waits for it. 'processing' (a worker holds it) and 'not_waiting' change nothing. The ID stays a duplicate.
CREATE OR REPLACE FUNCTION tammarpg.cancel_event(p_lane bigint,p_id uuid,p_name text DEFAULT NULL) RETURNS text
LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp SET TimeZone='UTC'
SET plan_cache_mode=force_generic_plan SET enable_seqscan=off AS $$
DECLARE t timestamptz; pack bigint; busy boolean; singles bigint[]; packed bigint[];
BEGIN
    IF p_lane IS NULL OR p_id IS NULL THEN RAISE invalid_parameter_value; END IF;
    IF p_name IS NOT NULL AND NOT EXISTS(SELECT FROM tammarpg.consumer_group g
        WHERE g.lane_id=p_lane AND g.group_name=p_name) THEN
        RAISE EXCEPTION 'unknown consumer group' USING ERRCODE='22023';
    END IF;
    FOR i IN 1..20 LOOP
        SELECT e.pack_id INTO pack FROM tammarpg.shared_event e
        WHERE e.event_id=p_id AND e.lane_id=p_lane AND e.closed_at IS NULL;
        IF NOT FOUND THEN RETURN 'not_waiting'; END IF;
        t:=clock_timestamp();
        SELECT bool_or(d.ack_due_at>t),array_agg(d.group_id) FILTER (WHERE d.waits AND NOT d.packed),
               array_agg(d.group_id) FILTER (WHERE d.waits AND d.packed) INTO busy,singles,packed
        FROM (
            SELECT r.*,(r.expires_at IS NULL OR r.expires_at>greatest(t,r.ack_due_at+
                       tammarpg._consumer_retry(g.retry_delay,g.retry_max,r.attempt)))
                   AND (r.state='ready' OR (r.ack_due_at<=t AND r.attempt<=g.max_retries)) AS waits
            FROM (
                SELECT q.group_id,q.state,q.ack_due_at,q.expires_at,q.attempt,false AS packed
                FROM tammarpg.consumer_delivery q WHERE q.event_id=p_id AND q.state IN ('ready','inflight')
                UNION ALL SELECT q.group_id,q.state,q.ack_due_at,q.expires_at,1,true
                FROM tammarpg.consumer_pack q WHERE q.pack_id=pack AND q.state IN ('ready','inflight')
            ) r JOIN tammarpg.consumer_group g ON g.group_id=r.group_id WHERE p_name IS NULL OR g.group_name=p_name
        ) d;
        IF busy THEN RETURN 'processing'; END IF;
        IF singles IS NULL AND packed IS NULL THEN RETURN 'not_waiting'; END IF;
        BEGIN
            -- A row that is locked or gone is being claimed right now. Undo the other locks and look again.
            IF (SELECT count(*) FROM (SELECT FROM tammarpg.consumer_delivery d WHERE d.event_id=p_id AND d.group_id=ANY(singles)
                    AND (d.state='ready' OR d.ack_due_at<=t) FOR UPDATE SKIP LOCKED) s)<>coalesce(cardinality(singles),0)
               OR (SELECT count(*) FROM (SELECT FROM tammarpg.consumer_pack c WHERE c.pack_id=pack AND c.group_id=ANY(packed)
                    AND (c.state='ready' OR c.ack_due_at<=t) FOR UPDATE SKIP LOCKED) s)<>coalesce(cardinality(packed),0) THEN
                RAISE lock_not_available;
            END IF;
            PERFORM tammarpg._expand_delivery(g,pack) FROM unnest(packed) g;
            UPDATE tammarpg.consumer_delivery d SET state='discarded',receipt=NULL,ack_due_at=NULL
            WHERE d.event_id=p_id AND d.group_id=ANY(singles||packed);
            RETURN 'cancelled';
        EXCEPTION WHEN lock_not_available THEN PERFORM pg_sleep(0.005);
        END;
    END LOOP;
    RETURN 'processing';
END
$$;

REVOKE ALL ON FUNCTION tammarpg.cancel_event(bigint,uuid,text),tammarpg._consumer_retry(interval,interval,integer),tammarpg._consumer_timeouts(bigint,integer),
    tammarpg.fail_events(bigint,text,uuid[],text),tammarpg.consumer_dead_letters(bigint,text,integer),
    tammarpg._resolve_delivery(bigint,text,uuid[],boolean),tammarpg.redrive_events(bigint,text,uuid[]),
    tammarpg.discard_events(bigint,text,uuid[]) FROM PUBLIC;

-- Purge closed UUIDs independently of delivery cleanup.
CREATE OR REPLACE FUNCTION tammarpg._purge_consumer_history(p_limit integer,p_hours integer)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
DECLARE t timestamptz:=clock_timestamp(); n integer; packed uuid[]; m integer;
BEGIN
    IF p_hours IS NULL OR p_hours NOT BETWEEN 24 AND 876000
        OR p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 THEN RAISE invalid_parameter_value; END IF;
    WITH old AS MATERIALIZED (
        SELECT e.ctid AS pos FROM tammarpg.shared_event e
        WHERE e.closed_at<=t-make_interval(hours=>p_hours) ORDER BY e.closed_at
        LIMIT greatest(1,p_limit/2) FOR UPDATE SKIP LOCKED
    )
    DELETE FROM tammarpg.shared_event e USING old WHERE e.ctid=old.pos;
    GET DIAGNOSTICS n=ROW_COUNT;

    -- Each slice reserves up to half its budget for single events.
    -- The last frame can exceed the remaining budget by at most 63 IDs.
    WITH candidates AS MATERIALIZED (
        SELECT frame_id,closed_at,cardinality(event_ids) AS size FROM tammarpg.closed_frame
        WHERE closed_at<=t-make_interval(hours=>p_hours) ORDER BY closed_at
        LIMIT least(1000,p_limit) FOR UPDATE SKIP LOCKED
    ), measured AS (
        SELECT frame_id,sum(size) OVER (ORDER BY closed_at,frame_id)-size AS prior FROM candidates
    ), old AS (
        DELETE FROM tammarpg.closed_frame f USING measured c
        WHERE f.frame_id=c.frame_id AND c.prior<p_limit-n RETURNING f.event_ids
    )
    SELECT array_agg(id) INTO packed FROM old CROSS JOIN LATERAL unnest(event_ids) AS item(id);
    IF packed IS NOT NULL THEN
        DELETE FROM tammarpg.shared_event WHERE event_id=ANY(packed);
        GET DIAGNOSTICS m=ROW_COUNT;
        IF m<>cardinality(packed) THEN RAISE EXCEPTION 'incomplete frame history'; END IF;
        n:=n+m;
    END IF;
    RETURN n;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._purge_consumer_history(integer,integer) FROM PUBLIC;

-- Concurrent subscription splits can both observe the other subscription.
-- Scan a bounded number of lists per slice and resume after the last one.
CREATE OR REPLACE FUNCTION tammarpg._sweep_orphan_consumer_packs(p_limit integer) RETURNS integer
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET enable_seqscan=off AS $$
DECLARE last_pack bigint; next_pack bigint; scanned integer; batch_size integer:=least(p_limit,1000);
BEGIN
    IF NOT pg_try_advisory_xact_lock(170525,111) THEN RETURN 0; END IF;
    SELECT after_pack INTO last_pack FROM tammarpg.shared_pack_sweep WHERE singleton;
    WITH candidates AS MATERIALIZED (
        SELECT s.pack_id FROM tammarpg.shared_pack s
        WHERE s.pack_id>coalesce(last_pack,0) ORDER BY s.pack_id LIMIT batch_size
    ), orphaned AS MATERIALIZED (
        SELECT s.ctid AS pos FROM tammarpg.shared_pack s WHERE s.pack_id=ANY(ARRAY(SELECT pack_id FROM candidates))
          AND NOT EXISTS (SELECT FROM tammarpg.consumer_pack c WHERE c.pack_id=s.pack_id OFFSET 0)
        FOR UPDATE OF s SKIP LOCKED
    ), removed AS (
        DELETE FROM tammarpg.shared_pack s USING orphaned o WHERE s.ctid=o.pos
    )
    SELECT max(pack_id),count(*) INTO next_pack,scanned FROM candidates;
    IF scanned=batch_size THEN
        INSERT INTO tammarpg.shared_pack_sweep(after_pack) VALUES(next_pack)
        ON CONFLICT (singleton) DO UPDATE SET after_pack=EXCLUDED.after_pack;
    ELSIF last_pack IS NOT NULL THEN
        DELETE FROM tammarpg.shared_pack_sweep WHERE singleton;
    END IF;
    RETURN scanned;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._sweep_orphan_consumer_packs(integer) FROM PUBLIC;

-- Run as the owner. Bodies up to p_bytes stay until their IDs are purged, which closes 2..64 events with
-- one row instead of rewriting each. 0, the default, clears every body as its event closes.
CREATE OR REPLACE FUNCTION tammarpg.keep_event_bodies(p_bytes integer) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_bytes IS NULL OR p_bytes<0 THEN RAISE invalid_parameter_value; END IF;
    LOCK TABLE tammarpg.kept_body IN SHARE ROW EXCLUSIVE MODE;
    DELETE FROM tammarpg.kept_body;
    INSERT INTO tammarpg.kept_body SELECT p_bytes WHERE p_bytes>0;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.keep_event_bodies(integer) FROM PUBLIC;

-- Unresolved dead letters still pin the original.
CREATE OR REPLACE FUNCTION tammarpg._maintain_consumer_events(p_limit integer,p_hours integer)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp SET TimeZone='UTC' SET enable_seqscan=off AS $$
DECLARE
    t timestamptz:=clock_timestamp();
    ids uuid[]; packed_ids uuid[]; expired_ids uuid[]; packs bigint[]; intact_packs bigint[]; b record; expanded integer:=0;
    whole_packs boolean;
    n integer:=0;
    m integer;
    keep integer;
BEGIN
    IF p_limit IS NULL OR p_limit NOT BETWEEN 1 AND 50000 OR p_hours IS NULL OR
       (p_hours<>0 AND p_hours NOT BETWEEN 24 AND 876000) OR
       current_setting('transaction_isolation')<>'read committed' THEN RAISE invalid_parameter_value; END IF;
    IF NOT pg_try_advisory_xact_lock(170525,111) THEN RETURN 0; END IF;
    n:=tammarpg._consumer_timeouts(NULL,p_limit);
    FOR b IN SELECT c.ctid AS pos,c.pack_id,c.group_id,c.item_count AS items,g.required
        FROM tammarpg.consumer_pack c JOIN tammarpg.consumer_group g ON c.group_id=g.group_id
        WHERE c.state='ready' AND c.expires_at<=t ORDER BY c.expires_at
        LIMIT p_limit FOR UPDATE OF c SKIP LOCKED
    LOOP
        IF b.required THEN
            PERFORM tammarpg._expand_delivery(b.group_id,b.pack_id);
        ELSE
            UPDATE tammarpg.consumer_pack SET state='discarded' WHERE ctid=b.pos;
        END IF;
        expanded:=expanded+b.items;
        EXIT WHEN expanded>=p_limit;
    END LOOP;
    WITH expired AS MATERIALIZED (
        SELECT d.ctid AS pos,(d.attempt>0 OR g.required) AS keep
        FROM tammarpg.consumer_delivery d JOIN tammarpg.consumer_group g ON g.group_id=d.group_id
        WHERE d.state='ready' AND d.expires_at<=t ORDER BY d.expires_at
        LIMIT p_limit FOR UPDATE OF d SKIP LOCKED
    ), retained AS (
        UPDATE tammarpg.consumer_delivery d SET state='dead',reason='expired',failed_at=d.expires_at
        FROM expired r WHERE r.keep AND d.ctid=r.pos
    ), dropped AS (
        -- Optional unissued expirations need no intermediate discarded tuple.
        DELETE FROM tammarpg.consumer_delivery d USING expired r WHERE NOT r.keep AND d.ctid=r.pos
        RETURNING d.event_id
    ) SELECT (SELECT count(*) FROM expired),array_agg(event_id) INTO m,expired_ids FROM dropped;
    n:=n+m;
    WITH settled AS MATERIALIZED (
        SELECT d.ctid AS pos FROM tammarpg.consumer_delivery d WHERE d.state IN ('acked','discarded')
        LIMIT p_limit FOR UPDATE SKIP LOCKED
    ), removed AS (
        DELETE FROM tammarpg.consumer_delivery d USING settled s WHERE d.ctid=s.pos RETURNING d.event_id
    ) SELECT array_agg(event_id) INTO ids FROM removed;
    -- Bound the number of referenced originals, not just the number of packs.
    WITH candidates AS MATERIALIZED (
        SELECT c.ctid AS pos,c.item_count AS items,c.pack_id,c.group_id
        FROM tammarpg.consumer_pack c WHERE c.state IN ('acked','discarded')
        ORDER BY c.pack_id LIMIT least(p_limit,1000) FOR UPDATE SKIP LOCKED
    ), measured AS (
        SELECT pos,sum(items) OVER (ORDER BY pack_id,group_id ROWS UNBOUNDED PRECEDING)-items AS prior
        FROM candidates
    ), removed AS (
        DELETE FROM tammarpg.consumer_pack c USING measured m WHERE c.ctid=m.pos AND m.prior<p_limit
        RETURNING c.pack_id,c.item_count
    ) SELECT coalesce(sum(item_count),0),array_agg(DISTINCT pack_id)
      INTO m,packs FROM removed;
    -- Retired packs already passed the last packed-subscriber check. Split
    -- deliveries still have to be checked by UUID.
    whole_packs:=ids IS NULL AND expired_ids IS NULL;
    IF packs IS NOT NULL THEN
        -- Recheck surviving packs in a new statement after DELETE.
        WITH retired AS (
            DELETE FROM tammarpg.shared_pack s WHERE s.pack_id=ANY(packs) AND NOT EXISTS
                (SELECT FROM tammarpg.consumer_pack c WHERE c.pack_id=s.pack_id OFFSET 0)
            RETURNING s.pack_id,s.event_ids,s.frame_type
        ), intact AS (
            -- A split subscriber can still hold any member. Check it in the same snapshot.
            INSERT INTO tammarpg.closed_frame(frame_id,closed_at,event_ids)
            SELECT r.pack_id,t,r.event_ids FROM retired r
            CROSS JOIN LATERAL (SELECT FROM tammarpg.shared_frame q WHERE q.frame_id=r.pack_id
                AND q.remaining=cardinality(r.event_ids) OFFSET 0) f
            WHERE r.frame_type IS NOT NULL AND NOT EXISTS
                (SELECT FROM tammarpg.consumer_delivery d WHERE d.event_id=ANY(r.event_ids) OFFSET 0)
            RETURNING frame_id
        ), released AS (
            DELETE FROM tammarpg.shared_frame f USING intact i WHERE f.frame_id=i.frame_id
        )
        SELECT array_agg(x.id),(SELECT array_agg(frame_id) FROM intact) INTO packed_ids,intact_packs
        FROM retired r CROSS JOIN LATERAL unnest(r.event_ids) x(id)
        WHERE NOT EXISTS(SELECT FROM intact i WHERE i.frame_id=r.pack_id);
    END IF;
    n:=n+m+coalesce(cardinality(ids),0);
    ids:=ids||packed_ids||expired_ids;
    IF cardinality(ids)>1 THEN SELECT k.max_bytes INTO keep FROM tammarpg.kept_body k; END IF;
    IF keep IS NOT NULL THEN
        -- Larger, framed and lone events go on to the statement below.
        WITH closed AS MATERIALIZED (
            SELECT r.event_id,CASE WHEN r.small AND (r.i<r.n OR r.n%64<>1) THEN (r.i-1)/64 END AS part
            FROM (
                SELECT s.event_id,s.small,row_number() OVER w AS i,count(*) OVER w AS n FROM (
                    SELECT e.event_id,e.frame_index IS NULL AND octet_length(e.payload)<=keep AS small
                    FROM tammarpg.shared_event e WHERE e.event_id=ANY(ids) AND e.closed_at IS NULL AND NOT EXISTS
                      (SELECT FROM tammarpg.consumer_delivery d WHERE d.event_id=e.event_id OFFSET 0)
                      AND (intact_packs IS NULL OR e.pack_id IS NULL OR e.pack_id<>ALL(intact_packs))
                      AND (whole_packs OR e.pack_id IS NULL OR NOT EXISTS(SELECT FROM tammarpg.consumer_pack c
                          WHERE c.pack_id=e.pack_id OFFSET 0))
                ) s WINDOW w AS (PARTITION BY s.small)
            ) r
        ), kept AS (
            INSERT INTO tammarpg.closed_frame(frame_id,closed_at,event_ids)
            SELECT nextval('tammarpg.consumer_pack_id'),t,array_agg(event_id) FROM closed
            WHERE part IS NOT NULL GROUP BY part
        )
        SELECT array_agg(event_id) FILTER (WHERE part IS NULL) INTO ids FROM closed;
    END IF;
    IF ids IS NOT NULL THEN
        -- Concurrent splits may leave shared IDs until the final event closes.
        WITH closed AS (
            UPDATE tammarpg.shared_event e SET payload=NULL,closed_at=t
            WHERE e.event_id=ANY(ids) AND e.closed_at IS NULL AND NOT EXISTS
              (SELECT FROM tammarpg.consumer_delivery d WHERE d.event_id=e.event_id OFFSET 0)
              AND (intact_packs IS NULL OR e.pack_id IS NULL OR e.pack_id<>ALL(intact_packs))
              AND (whole_packs OR e.pack_id IS NULL OR NOT EXISTS(SELECT FROM tammarpg.consumer_pack c
                  WHERE c.pack_id=e.pack_id OFFSET 0))
            RETURNING e.pack_id,e.frame_index
        ), delta AS MATERIALIZED (
            SELECT pack_id,count(*)::integer AS n,bit_or(1::bigint << frame_index::integer) AS mask
            FROM closed WHERE frame_index IS NOT NULL GROUP BY pack_id
        ), partial AS (
            UPDATE tammarpg.shared_frame f SET remaining=f.remaining-d.n,
                removed=f.removed|d.mask,pending=true
            FROM delta d WHERE f.frame_id=d.pack_id AND f.remaining>d.n
        )
        DELETE FROM tammarpg.shared_frame f USING delta d WHERE f.frame_id=d.pack_id AND f.remaining=d.n;
    END IF;
    IF p_hours>0 THEN
        m:=tammarpg._purge_consumer_history(p_limit,p_hours);
        n:=n+m;
    END IF;
    -- Leftovers are rare and the check reads up to 1000 packs, so it waits for an idle slice.
    IF n=0 THEN PERFORM tammarpg._sweep_orphan_consumer_packs(p_limit); END IF;
    RETURN n;
END
$$;
-- Never purges history, so the deduplication window stays intact.
CREATE OR REPLACE FUNCTION tammarpg.maintain_consumer_events(p_limit integer DEFAULT 5000)
RETURNS integer LANGUAGE sql SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._maintain_consumer_events(p_limit,0)
$$;
CREATE OR REPLACE PROCEDURE tammarpg.run_consumer_maintenance(p_history_hours integer DEFAULT 24)
LANGUAGE plpgsql AS $$
DECLARE stop_at timestamptz:=clock_timestamp()+interval '8 seconds'; n integer;
BEGIN
    LOOP
        n:=tammarpg._maintain_consumer_events(5000,p_history_hours);
        COMMIT;
        EXIT WHEN n=0 OR clock_timestamp()>=stop_at;
        PERFORM pg_sleep(0.002);
    END LOOP;
END
$$;
REVOKE ALL ON FUNCTION tammarpg._maintain_consumer_events(integer,integer),tammarpg.maintain_consumer_events(integer) FROM PUBLIC;
REVOKE ALL ON PROCEDURE tammarpg.run_consumer_maintenance(integer) FROM PUBLIC;
-- Dropping marks queued work 'discarded' for maintenance to delete. Each call changes at most
-- p_limit rows (a pack holds up to 1000 events) and returns events dropped; repeat until 0.

-- SKIP LOCKED leaves rows a worker holds. p_types holds LIKE patterns from _drop_types.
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

-- Filters as LIKE patterns (NULL for all), matching _consumer_route_keys: 'a.b' is that
-- type, 'a.b.*' any type under 'a.b.'. '_' is the only LIKE metacharacter filters allow.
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

-- Bounded calls; returns true once the group is gone. The first call stops filter routing.
-- A call finding less than a full batch locks the lane, waits for held rows and discards the rest.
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
    -- Count without locking; the lane is locked before any row, so two calls cannot deadlock.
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
    tammarpg.drop_subscription(text) FROM PUBLIC;
-- Delivery policies. A NULL p_max_retries retries without limit.
CREATE OR REPLACE FUNCTION tammarpg._check_consumer(p_name text,p_ack_timeout interval,p_max_retries integer,
    p_retry_delay interval,p_retry_max interval,p_required boolean) RETURNS void
LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_name IS NULL OR octet_length(p_name) NOT BETWEEN 1 AND 128 OR
       p_name COLLATE "C" ~ '^[[:space:]]|[[:space:]]$|[[:cntrl:]]' OR
       p_max_retries NOT BETWEEN 0 AND 100 OR p_required IS NULL OR
       p_ack_timeout IS NULL OR p_ack_timeout<=interval '0' OR p_ack_timeout>interval '7 days' OR
       p_retry_delay IS NULL OR p_retry_delay<interval '0' OR
       p_retry_max IS NULL OR p_retry_max<p_retry_delay OR p_retry_max>interval '7 days' OR
       EXISTS (SELECT FROM unnest(ARRAY[p_ack_timeout,p_retry_delay,p_retry_max]) v
          WHERE NOT isfinite(v) OR extract(year FROM v)<>0 OR extract(month FROM v)<>0) THEN
        RAISE EXCEPTION 'invalid consumer group, timeout or retry policy' USING ERRCODE='22023';
    END IF;
END
$$;

CREATE OR REPLACE FUNCTION tammarpg.create_consumer_group(
    p_lane bigint,p_name text,p_filters text[] DEFAULT ARRAY['*'],
    p_ack_timeout interval DEFAULT '15 minutes',p_max_retries integer DEFAULT 0,
    p_retry_delay interval DEFAULT '1 second',p_retry_max interval DEFAULT '5 minutes',
    p_required boolean DEFAULT false,p_capacity bigint DEFAULT NULL,p_window interval DEFAULT '1 second'
) RETURNS bigint LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
DECLARE
    secs integer:=tammarpg._group_seconds(p_window,p_capacity);
    patterns text[]:=tammarpg._consumer_filters(p_filters);
    g tammarpg.consumer_group%ROWTYPE;
    id bigint;
BEGIN
    PERFORM tammarpg._check_consumer(p_name,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required);
    p_max_retries:=coalesce(p_max_retries,2147483647);
    PERFORM FROM tammarpg.lane WHERE lane_id=p_lane FOR UPDATE;
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown lane' USING ERRCODE='23503'; END IF;
    SELECT * INTO g FROM tammarpg.consumer_group WHERE lane_id=p_lane AND group_name=p_name;
    IF FOUND AND g.provisional THEN
        UPDATE tammarpg.consumer_group SET filters=patterns,ack_timeout=p_ack_timeout,max_retries=p_max_retries,
            retry_delay=p_retry_delay,retry_max=p_retry_max,required=p_required,capacity=p_capacity,
            window_seconds=secs,provisional=false,paused=user_paused OR topic_paused
        WHERE group_id=g.group_id;
        RETURN g.group_id;
    ELSIF FOUND THEN
        IF (g.filters,g.ack_timeout,g.max_retries,g.retry_delay,g.retry_max,g.required,g.capacity,g.window_seconds)
           IS DISTINCT FROM (patterns,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required,p_capacity,secs) THEN
            RAISE EXCEPTION 'consumer group already has another policy' USING ERRCODE='22023';
        END IF;
        RETURN g.group_id;
    END IF;
    INSERT INTO tammarpg.consumer_group(group_id,lane_id,group_name,filters,ack_timeout,max_retries,retry_delay,
        retry_max,required,capacity,window_seconds,topic_paused,paused)
    SELECT tammarpg._group_slot(p_name)|nextval('tammarpg.consumer_group_id'),p_lane,p_name,patterns,p_ack_timeout,p_max_retries,p_retry_delay,p_retry_max,p_required,
        p_capacity,secs,h,h FROM (SELECT tammarpg._topic_held(p_lane,p_name) AS h) x
    RETURNING group_id INTO id;
    INSERT INTO tammarpg.consumer_budget(group_id) VALUES(id);
    RETURN id;
END
$$;

-- One consumer name and policy on every topic its patterns match, now or later.
-- Idempotent; returns the number of topics newly subscribed.
CREATE OR REPLACE FUNCTION tammarpg.create_subscription(p_name text,p_patterns text[],p_filters text[] DEFAULT ARRAY['*'],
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
    p_max_retries:=coalesce(p_max_retries,2147483647);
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

REVOKE ALL ON FUNCTION tammarpg._check_consumer(text,interval,integer,interval,interval,boolean),
    tammarpg.create_consumer_group(bigint,text,text[],interval,integer,interval,interval,boolean,bigint,interval),
    tammarpg.create_subscription(text,text[],text[],interval,integer,interval,interval,boolean,bigint,interval) FROM PUBLIC;
-- Only a trusted maintenance client can decode Zstandard. Keep the original
-- offsets and commit a replacement only if the same members are still live.
CREATE FUNCTION tammarpg.maintain_event_frames(p_limit integer)
RETURNS TABLE(changed integer,frame_id bigint,removed bigint,data bytea)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    changed:=tammarpg.maintain_consumer_events(p_limit);
    SELECT f.frame_id,f.removed,f.data INTO frame_id,removed,data
    FROM tammarpg.shared_frame f WHERE f.pending
    ORDER BY f.frame_id LIMIT 1 FOR UPDATE SKIP LOCKED;
    RETURN NEXT;
END
$$;

CREATE FUNCTION tammarpg.compact_event_frame(p_frame bigint,p_removed bigint,p_data bytea)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_data IS NOT NULL AND NOT tammarpg._valid_event_frame(p_data,2) THEN
        RAISE EXCEPTION 'invalid replacement frame' USING ERRCODE='22023';
    END IF;
    UPDATE tammarpg.shared_frame f
    SET data=CASE WHEN octet_length(p_data)<octet_length(f.data) THEN p_data ELSE f.data END,
        pending=false
    WHERE f.frame_id=p_frame AND f.pending AND f.removed=p_removed;
    RETURN FOUND::integer;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.maintain_event_frames(integer),
    tammarpg.compact_event_frame(bigint,bigint,bytea) FROM PUBLIC;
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

REVOKE ALL ON ALL TABLES IN SCHEMA tammarpg FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA tammarpg FROM PUBLIC;
REVOKE EXECUTE ON ALL ROUTINES IN SCHEMA tammarpg FROM PUBLIC;
SELECT set_config('search_path',current_setting('tammarpg.search_path'),true),
    set_config('TimeZone',current_setting('tammarpg.timezone'),true);
