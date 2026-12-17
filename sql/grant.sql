-- Grant event access to two existing, trusted service roles.
-- psql -X -v publisher=app_publisher -v worker=app_worker -f sql/grant.sql
\set ON_ERROR_STOP on
BEGIN;
GRANT USAGE ON SCHEMA tammarpg TO :"publisher", :"worker";
GRANT EXECUTE ON FUNCTION
    tammarpg.publish_event(bigint,uuid,text,bytea,timestamptz,interval),
    tammarpg.publish_events(bigint,uuid[],text[],bytea[],timestamptz[],interval),
    tammarpg.publish_events_mask(bigint,uuid[],text[],bytea[],timestamptz[],interval),
    tammarpg.publish_encoded_events(bigint,uuid[],text[],bytea[],timestamptz[],interval,bytea[]),
    tammarpg.publish_frame(bigint,uuid[],text,bytea[],bytea,timestamptz,interval),
    tammarpg.publish_frames(bigint,uuid[],text,bytea[],bytea[],timestamptz,interval)
TO :"publisher";
GRANT EXECUTE ON FUNCTION
    tammarpg.ready_event_lanes(text,boolean,bigint,integer),
    tammarpg.consume_events(bigint,text,integer,boolean,text),
    tammarpg.consume_event_frames(bigint,text,integer,boolean,text),
    tammarpg.consume_events_wire(bigint,text,integer,boolean,text),
    tammarpg.ack_event_frames(bigint,text,uuid[]),
    tammarpg.ack_events(bigint,text,uuid[]),
    tammarpg.fail_events(bigint,text,uuid[],text)
TO :"worker";
COMMIT;
