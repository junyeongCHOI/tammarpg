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
