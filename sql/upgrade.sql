-- Brings any install since 1.5.1 up to date. Run on the writer as the owner; running it again is safe.
-- Queued work, grants and running clients stay as they are.
\set ON_ERROR_STOP on
SELECT to_regclass('tammarpg.once_job') IS NOT NULL AS full_install,
    to_regclass('tammarpg.s1_job') IS NOT NULL AS messages \gset
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL TIME ZONE 'UTC';
DO $$
BEGIN
    -- 1.5.1 added this sequence.
    IF to_regclass('tammarpg.consumer_group_id') IS NULL THEN
        RAISE EXCEPTION 'upgrade.sql needs tammarpg 1.5.1 in this database';
    END IF;
END
$$;
ALTER TABLE tammarpg.shared_event SET (toast_tuple_target=8160);
CREATE TABLE IF NOT EXISTS tammarpg.kept_body (max_bytes integer NOT NULL CHECK (max_bytes>0));
REVOKE ALL ON tammarpg.kept_body FROM PUBLIC;
\if :full_install
  \ir batches/jobs.sql
  ALTER FUNCTION tammarpg.solo_turn SET enable_seqscan=off;
  ALTER FUNCTION tammarpg.solo_scheduled SET enable_seqscan=off;
  ALTER FUNCTION tammarpg.scale_turn SET enable_seqscan=off;
  ALTER FUNCTION tammarpg.scale_block_turn SET enable_seqscan=off;
\endif
\if :messages
  \ir messages/delivery.sql
\endif
\ir events/publish.sql
\ir events/consume.sql
\ir events/recovery.sql
\ir events/caller.sql
COMMIT;
