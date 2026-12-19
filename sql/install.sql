-- Run once on the writer. The schema and all grants commit together.
\set ON_ERROR_STOP on
\if :{?compact}
\else
  \set compact false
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
  \ir batches/blocks.sql
  \ir batches/schedule.sql
  \ir batches/shards.sql
  \ir batches/retention.sql
\endif
\ir core/credits.sql
\ir core/groups.sql
\ir messages/storage.sql
\ir messages/delivery.sql
\ir messages/cleanup.sql
\ir core/hibernation.sql
\ir events/schema.sql
\ir events/publish.sql
\ir events/consume.sql
\ir events/recovery.sql
\ir events/drop.sql
\ir events/topics.sql
\ir events/compaction.sql
\ir maintenance.sql

REVOKE ALL ON ALL TABLES IN SCHEMA tammarpg FROM PUBLIC;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA tammarpg FROM PUBLIC;
REVOKE EXECUTE ON ALL ROUTINES IN SCHEMA tammarpg FROM PUBLIC;
COMMIT;
