-- Grant event access to two existing, trusted service roles.
-- psql -X -v publisher=app_publisher -v worker=app_worker -f sql/grant.sql
\set ON_ERROR_STOP on
BEGIN;
GRANT USAGE ON SCHEMA tammarpg TO :"publisher", :"worker";
GRANT EXECUTE ON FUNCTION
    tammarpg.publish_event(bigint,uuid,text,bytea,timestamptz,interval,text[]),
    tammarpg.publish_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,text[]),
    tammarpg.publish_events_mask(bigint,uuid[],text[],bytea[],timestamptz[],interval,text[]),
    tammarpg.publish_encoded_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,bytea[],text[]),
    tammarpg.publish_frame(bigint,uuid[],text,bytea[],bytea,timestamptz,interval,text[]),
    tammarpg.publish_frames(bigint,uuid[],text,bytea[],bytea[],timestamptz,interval,text[]),
    tammarpg.cancel_event(bigint,uuid,text)
TO :"publisher";
-- Both roles resolve topics; a new topic inherits its subscriptions and rules, granting nothing.
GRANT EXECUTE ON FUNCTION tammarpg.ensure_topic(text) TO :"publisher", :"worker";
GRANT EXECUTE ON FUNCTION tammarpg.topic_lanes(text,text,integer) TO :"worker";
GRANT EXECUTE ON FUNCTION
    tammarpg.ready_event_lanes(text,boolean,bigint,integer),
    tammarpg.ready_event_turns(text,boolean,bigint,integer),
    tammarpg.consume_events(bigint,text,integer,boolean,text),
    tammarpg.consume_event_frames(bigint,text,integer,boolean,text),
    tammarpg.consume_events_wire(bigint,text,integer,boolean,text),
    tammarpg.event_wait_ms(bigint,text,boolean),
    tammarpg.next_events(bigint,text,integer,text,uuid[]),
    tammarpg.ack_event_frames(bigint,text,uuid[]),
    tammarpg.ack_events(bigint,text,uuid[]),
    tammarpg.fail_events(bigint,text,uuid[],text),
    tammarpg.listen_events(text,boolean),
    tammarpg.arm_event_sleep(text,boolean),
    tammarpg.check_event_sleep(text,boolean,text[]),
    tammarpg.disarm_event_sleep(text,boolean,integer)
TO :"worker";
COMMIT;
