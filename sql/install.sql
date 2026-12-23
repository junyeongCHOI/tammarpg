-- Run once on the writer. sql/install-events.sql is the events=true install for any other client.
\set ON_ERROR_STOP on
\if :{?compact}
\else
  \set compact false
\endif
\if :{?events}
\else
  \set events false
\endif
\if :events
  \set compact true
\endif
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL TIME ZONE 'UTC';
CREATE SCHEMA tammarpg;
REVOKE ALL ON SCHEMA tammarpg FROM PUBLIC;

\ir core/lanes.sql
\if :compact
\else
  \ir leases.sql
  \ir batches/text.sql
  \ir batches/jobs.sql
  \ir batches/blocks.sql
  \ir batches/schedule.sql
  \ir batches/shards.sql
  \ir batches/retention.sql
\endif
\ir core/credits.sql
\ir core/groups.sql
\ir core/hibernation.sql
\if :events
\else
  \ir messages/storage.sql
  \ir messages/delivery.sql
  \ir messages/cleanup.sql
  \ir messages/hibernation.sql
\endif
\ir events/schema.sql
\ir events/idle.sql
\ir core/group_state.sql
\ir events/publish.sql
\ir events/consume.sql
\ir events/recovery.sql
\ir events/drop.sql
\ir events/topics.sql
\ir events/policy.sql
\ir events/compaction.sql
\ir events/caller.sql
\if :events
\else
  \ir maintenance.sql
\endif

REVOKE ALL ON ALL TABLES IN SCHEMA tammarpg FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA tammarpg FROM PUBLIC;
REVOKE EXECUTE ON ALL ROUTINES IN SCHEMA tammarpg FROM PUBLIC;
COMMIT;
