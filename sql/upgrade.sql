-- Brings a full or compact 1.5.1 install to 1.6.0. Run once on the writer as the owner.
-- Queued work, grants and running clients stay as they are.
\set ON_ERROR_STOP on
SELECT to_regclass('tammarpg.once_job') IS NOT NULL AS full_install \gset
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL TIME ZONE 'UTC';
ALTER TABLE tammarpg.shared_event SET (toast_tuple_target=8160);
\if :full_install
  \ir batches/jobs.sql
  ALTER FUNCTION tammarpg.solo_turn SET enable_seqscan=off;
  ALTER FUNCTION tammarpg.solo_scheduled SET enable_seqscan=off;
  ALTER FUNCTION tammarpg.scale_turn SET enable_seqscan=off;
  ALTER FUNCTION tammarpg.scale_block_turn SET enable_seqscan=off;
\endif
\ir messages/delivery.sql
\ir events/publish.sql
\ir events/consume.sql
\ir events/recovery.sql
\ir events/drop.sql
\ir events/caller.sql
COMMIT;
