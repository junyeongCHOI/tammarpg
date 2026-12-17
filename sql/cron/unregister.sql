-- Does not drop the queue, extension, logs, procedures, or another owner's jobs.
\ir context.sql
\connect -reuse-previous=on postgres
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
SELECT pg_catalog.pg_advisory_xact_lock(170525,901);
SELECT jobname,cron.unschedule(jobid) AS removed FROM cron.job
WHERE username=current_user AND current_user=:'tammarpg_owner'
  AND ((database=:'tammarpg_db' AND jobname IN (:'tammarpg_prefix'||'groups',:'tammarpg_prefix'||'maintenance'))
       OR (database='postgres' AND jobname=:'tammarpg_prefix'||'logs'))
  AND starts_with(command,'/* tammarpg-cron '||:'tammarpg_prefix'||' */ ');
COMMIT;
