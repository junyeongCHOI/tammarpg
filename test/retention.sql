\set ON_ERROR_STOP on
-- Run on a fresh full install as its owner, in autocommit.
SET search_path=tammarpg,pg_catalog;
SET TIME ZONE 'UTC';
INSERT INTO lane(lane_id) SELECT generate_series(71,79);

DO $$
DECLARE j bigint; c record;
BEGIN
    PERFORM set_quota('retention-lease-test',2147483647,1);
    UPDATE lane SET quota_keys=ARRAY['retention-lease-test'] WHERE lane_id=71;
    j:=enqueue(71,'old generation',interval '5 seconds');
    SELECT * INTO STRICT c FROM claim(71,1,interval '1 millisecond');
    PERFORM pg_sleep(.015);
    IF EXISTS (SELECT FROM claim(71,1,interval '1 millisecond')) THEN
        RAISE EXCEPTION 'second claim ignored quota';
    END IF;
    IF NOT EXISTS (SELECT FROM job WHERE job_id=j AND job.lane_id=71 AND visible_at>clock_timestamp()+interval '1 year') THEN
        RAISE EXCEPTION 'test did not exercise deferred retry';
    END IF;
    IF NOT ack(71,j,c.generation) THEN RAISE EXCEPTION 'late generation ACK failed'; END IF;
    j:=enqueue(71,'unleased',interval '5 seconds');
    PERFORM claim(71,1,interval '1 millisecond');
    UPDATE job SET expires_at=clock_timestamp()-interval '1 second' WHERE job_id=j AND job.lane_id=71;
    IF prune_expired(71)<>1 THEN RAISE EXCEPTION 'unleased expiration retained'; END IF;
    UPDATE lane SET quota_keys='{}' WHERE lane_id=71;
    j:=enqueue(71,'active',interval '5 seconds');
    SELECT * INTO STRICT c FROM claim(71,1,interval '30 seconds');
    UPDATE job SET expires_at=clock_timestamp()-interval '1 second' WHERE job_id=j AND job.lane_id=71;
    IF prune_expired(71)<>0 OR NOT ack(71,j,c.generation) THEN
        RAISE EXCEPTION 'an active lease or its ACK was lost';
    END IF;
END
$$;

DO $$
DECLARE j bigint;
BEGIN
    PERFORM set_quota('retention-expired-lease-test',2147483647,1);
    UPDATE lane SET quota_keys=ARRAY['retention-expired-lease-test'] WHERE lane_id=71;
    j:=enqueue(71,'leased then quota denied',interval '5 seconds');
    PERFORM claim(71,1,interval '1 millisecond');
    PERFORM pg_sleep(.015);
    PERFORM claim(71,1,interval '1 millisecond');
    UPDATE job SET expires_at=clock_timestamp()-interval '1 second' WHERE job_id=j AND lane_id=71;
END
$$;
CALL clean_leases();
DO $$ BEGIN
    IF EXISTS (SELECT FROM job WHERE lane_id=71 AND payload='leased then quota denied') THEN
        RAISE EXCEPTION 'lease cleanup deferred an expired lease until quota retry';
    END IF;
END $$;

DO $$
DECLARE c record; j bigint; n integer;
BEGIN
    j:=enqueue_pack(72,ARRAY['one','two','three']);
    SELECT * INTO STRICT c FROM claim_pack(72,1);
    IF c.payloads<>ARRAY['one'] OR NOT ack_pack(72,j,c.generation) THEN
        RAISE EXCEPTION 'first pack range mismatch';
    END IF;
    n:=prune_pack_bodies();
    IF n<>1 OR
       (SELECT payloads FROM pack_data WHERE pack_id=j AND lane_id=72)<>ARRAY['two','three'] THEN
        RAISE EXCEPTION 'acknowledged pack prefix was retained';
    END IF;
    SELECT * INTO STRICT c FROM claim_pack(72,2);
    IF c.first_offset<>2 OR c.last_offset<>3 OR c.payloads<>ARRAY['two','three'] OR NOT ack_pack(72,j,c.generation) THEN
        RAISE EXCEPTION 'compacted pack broke offsets or ACK';
    END IF;
END
$$;

DO $$
DECLARE
    ready timestamptz:=statement_timestamp()-interval '5 minutes';
    publication_ids uuid[];
    bad_event uuid;
    c record;
    lane_no integer;
    count_pruned integer;
    body bytea;
    data bytea[]:=ARRAY[convert_to(repeat('a',4096),'UTF8'),convert_to('failure','UTF8'),
                        convert_to(repeat('b',4096),'UTF8'),convert_to('pending','UTF8')];
BEGIN
    FOR lane_no IN 73..76 LOOP
        publication_ids:=ARRAY[gen_random_uuid(),gen_random_uuid(),gen_random_uuid(),gen_random_uuid()];
        bad_event:=NULL;
        CASE lane_no
        WHEN 73 THEN
            PERFORM enqueue_block(lane_no,publication_ids[1],data);
            SELECT * INTO STRICT c FROM consume_block(lane_no,3,interval '1 millisecond');
        WHEN 74 THEN
            PERFORM enqueue_block(lane_no,publication_ids[1],data,interval '1 hour');
            SELECT * INTO STRICT c FROM consume_block(lane_no,3,interval '1 millisecond');
        WHEN 75 THEN
            PERFORM enqueue_buffered(lane_no,publication_ids,data);
            SELECT * INTO STRICT c FROM consume_buffered(lane_no,3,interval '1 millisecond');
            bad_event:=publication_ids[2];
        ELSE
            PERFORM send_at_batch(lane_no,publication_ids,data,ready);
            SELECT * INTO STRICT c FROM consume_scheduled(lane_no,3,interval '1 millisecond',true);
            bad_event:=publication_ids[2];
        END CASE;
        IF c.first_offset<>0 OR NOT ack_item(c.block_id,0,c.receipt,0)
           OR NOT fail_item(c.block_id,0,c.receipt,1,'expected') THEN
            RAISE EXCEPTION 'failed preparing sparse block variant %',lane_no;
        END IF;
        count_pruned:=prune_block_bodies();
        IF count_pruned<>1 THEN RAISE EXCEPTION 'no sparse work for lane %',lane_no; END IF;
        SELECT b.bodies[1] INTO body FROM (
            SELECT d.bodies FROM block_body d WHERE d.block_id=c.block_id
            UNION ALL SELECT d.bodies FROM ttl_payload d WHERE d.id=c.block_id AND d.is_block
            UNION ALL SELECT d.bodies FROM schedule_payload d WHERE d.block_id=c.block_id
        ) b;
        IF body IS NOT NULL OR NOT EXISTS (
            SELECT FROM block_dlq d WHERE d.block_id=c.block_id AND d.item_offset=1
            AND d.payload=data[2] AND d.event_id IS NOT DISTINCT FROM bad_event
        ) OR NOT ack_item(c.block_id,0,c.receipt,2)
          OR NOT fail_item(c.block_id,0,c.receipt,1,'expected') THEN
            RAISE EXCEPTION 'sparse payload/failed receipt mismatch in lane %',lane_no;
        END IF;
        CASE lane_no
        WHEN 73,74 THEN
            IF enqueue_block(lane_no,publication_ids[1],data) THEN RAISE EXCEPTION 'block dedup failed'; END IF;
            SELECT * INTO STRICT c FROM consume_block(lane_no,1);
        WHEN 75 THEN
            IF cardinality(enqueue_buffered(lane_no,publication_ids,data))<>0 THEN RAISE EXCEPTION 'buffered dedup failed'; END IF;
            SELECT * INTO STRICT c FROM consume_buffered(lane_no,1);
        ELSE
            IF cardinality(send_at_batch(lane_no,publication_ids,data,ready))<>0 THEN RAISE EXCEPTION 'scheduled dedup failed'; END IF;
            SELECT * INTO STRICT c FROM consume_scheduled(lane_no,1,interval '1 minute',true);
        END CASE;
        IF c.first_offset<>3 OR NOT ack_block(c.block_id,3,c.receipt) THEN
            RAISE EXCEPTION 'sparse compaction lost original offset in lane %',lane_no;
        END IF;
        PERFORM prune_block_bodies();
    END LOOP;
END
$$;

DO $$
DECLARE
    ready timestamptz:=statement_timestamp()-interval '4 hours';
    pinned uuid:=gen_random_uuid();
    expired uuid:=gen_random_uuid();
    c record;
    n integer;
BEGIN
    PERFORM send_at_block(76,expired,ARRAY['acked'::bytea,'late'::bytea,'expired'::bytea],ready,interval '10 hours');
    SELECT * INTO STRICT c FROM consume_scheduled(76,2,interval '1 minute',false);
    PERFORM ack_item(c.block_id,0,c.receipt,0);
    PERFORM send_at_block(76,pinned,ARRAY['permanent'::bytea],ready);
    UPDATE once_block SET expires_at=statement_timestamp()-interval '3 hours' WHERE block_id=expired;
    n:=prune_scheduled_ttl(1);
    IF n<>1 OR EXISTS (SELECT FROM schedule_payload WHERE block_id=expired)
       OR NOT EXISTS (SELECT FROM schedule_payload WHERE block_id=pinned)
       OR (SELECT bodies FROM block_body WHERE block_id=expired) IS DISTINCT FROM ARRAY[NULL,'late'::bytea] THEN
        RAISE EXCEPTION 'same-hour permanent work pinned unrelated expired bodies';
    END IF;
    IF NOT ack_item(c.block_id,0,c.receipt,1) THEN RAISE EXCEPTION 'archived late ACK failed'; END IF;
    IF EXISTS (SELECT FROM block_body WHERE block_id=expired) THEN RAISE EXCEPTION 'late ACK retained an archived body'; END IF;
END
$$;

DO $$
DECLARE b uuid:=gen_random_uuid(); n integer;
BEGIN
    PERFORM enqueue_once_batch(77,ARRAY(SELECT gen_random_uuid() FROM generate_series(1,20)),array_fill('expired'::text,ARRAY[20]),interval '5 days');
    PERFORM enqueue_block(77,b,ARRAY['expired'::bytea],interval '5 days');
    UPDATE once_job SET created_at=now()-interval '5 days 4 hours',expires_at=now()-interval '4 hours' WHERE lane_id=77;
    UPDATE once_block SET created_at=now()-interval '5 days 4 hours',expires_at=now()-interval '4 hours' WHERE block_id=b;
    n:=prune_inline_ttl(1,10);
    IF n<>10 OR EXISTS (SELECT FROM block_body WHERE block_id=b)
       OR NOT EXISTS (SELECT FROM once_job WHERE lane_id=77 AND payload IS NOT NULL) THEN
        RAISE EXCEPTION 'inline TTL slice did not make fair progress';
    END IF;
END
$$;

DO $$
DECLARE id uuid:='ffffffff-ffff-7000-8000-000000000001'; c record; id2 uuid:=gen_random_uuid(); n integer;
BEGIN
    IF NOT s1_put(78,id,'future'::bytea) OR s1_put(78,id,'future'::bytea) THEN
        RAISE EXCEPTION 'future ID publication failed or was duplicated';
    END IF;
    SELECT * INTO STRICT c FROM s1_turn(78,shard_for(id),false);
    IF NOT s1_ack(id,c.receipt) THEN RAISE EXCEPTION 'future ID ACK failed'; END IF;
    UPDATE s1_job SET created_at=now()-interval '27 hours',acked_at=now()-interval '26 hours' WHERE event_id=id;
    PERFORM prune_s1_cold(1);
    PERFORM compact_s1_history();
    IF (SELECT max_v7 FROM s1_floor WHERE singleton)=id OR s1_put(78,id,'future'::bytea)
       OR NOT s1_ack(id,c.receipt) THEN
        RAISE EXCEPTION 'future ID poisoned the ordered fence or lost dedup/ACK';
    END IF;
    n:=prune_s1_unordered_history(24,500);
    IF n<>1 OR EXISTS (SELECT FROM s1_job WHERE event_id=id) THEN
        RAISE EXCEPTION 'future ID history did not age normally';
    END IF;
    IF s1_put_batch(78,ARRAY[id],ARRAY['future'::bytea])<>ARRAY[true]
       OR s1_put_batch(78,ARRAY[id],ARRAY['future'::bytea])<>ARRAY[false] THEN
        RAISE EXCEPTION 'batch future ID publication failed or was duplicated';
    END IF;
    PERFORM s1_put(79,id2,'long ttl'::bytea,NULL,interval '30 days');
    SELECT * INTO STRICT c FROM s1_turn(79,shard_for(id2),false);
    IF NOT s1_ack(id2,c.receipt) THEN RAISE EXCEPTION 'long TTL ACK failed'; END IF;
    UPDATE s1_job SET created_at=now()-interval '27 hours',acked_at=now()-interval '26 hours' WHERE event_id=id2;
    PERFORM prune_s1_cold(1);
    PERFORM compact_s1_history();
    IF EXISTS (SELECT FROM s1_body WHERE event_id=id2) OR s1_put(79,id2,'long ttl'::bytea) THEN
        RAISE EXCEPTION 'long TTL retained body or lost history';
    END IF;
END
$$;

DO $$
DECLARE id uuid:=gen_random_uuid(); c record; n integer;
BEGIN
    PERFORM prepare_s1_hours(statement_timestamp()+interval '30 days',1);
    PERFORM s1_put(79,id,'prepared long ttl'::bytea,NULL,interval '30 days');
    SELECT * INTO STRICT c FROM s1_turn(79,shard_for(id),false);
    IF NOT s1_ack(id,c.receipt) THEN RAISE EXCEPTION 'prepared long TTL ACK failed'; END IF;
    UPDATE s1_job SET created_at=now()-interval '27 hours',acked_at=now()-interval '26 hours' WHERE event_id=id;
    n:=prune_s1_future_bodies(1,500);
    IF n<>1 OR EXISTS(SELECT FROM s1_body WHERE event_id=id) THEN
        RAISE EXCEPTION 'completed prepared body was retained until its expiry';
    END IF;
    PERFORM compact_s1_history();
    IF s1_put(79,id,'prepared long ttl'::bytea) OR NOT s1_ack(id,c.receipt) THEN
        RAISE EXCEPTION 'early S1 body retirement lost history or receipt';
    END IF;
END
$$;

CALL cron_groups();
SET search_path=tammarpg,pg_catalog;
CALL cron_maintenance(1,6,24,0);
