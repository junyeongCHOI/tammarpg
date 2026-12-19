-- psql -X -d queue_db -v keep_hours=1 -f cron/register.sql
-- Re-run with all desired parameters as the same owner to reconcile the jobs.
\ir context.sql

\if :{?keep_hours}
\else
  \set keep_hours 1
\endif
\if :{?ahead_hours}
\else
  \set ahead_hours 6
\endif
\if :{?history_hours}
\else
  \set history_hours 24
\endif
\if :{?history_batches}
\else
  \set history_batches 0
\endif
\if :{?history_days}
  DO $$ BEGIN RAISE EXCEPTION 'Use history_hours, not history_days'; END $$;
\endif
SELECT :'keep_hours'::int BETWEEN 0 AND 87600 AND :'ahead_hours'::int BETWEEN 1 AND 168
    AND (:'history_hours'::int=0 OR :'history_hours'::int BETWEEN 24 AND 876000)
    AND :'history_batches'::int BETWEEN 0 AND 10000 AS tammarpg_valid \gset
\if :tammarpg_valid
\else
  DO $$ BEGIN RAISE EXCEPTION 'Invalid grace, preallocation, history duration or batch count'; END $$;
\endif

\connect -reuse-previous=on postgres
BEGIN;
SET LOCAL search_path=pg_catalog,pg_temp;
SELECT pg_advisory_xact_lock(170525,901);
SELECT NOT EXISTS (SELECT FROM pg_extension WHERE extname='pg_cron') AS tammarpg_install_extension \gset
\if :tammarpg_install_extension
  CREATE EXTENSION pg_cron;
\endif
DO $preflight$
DECLARE v int[];
BEGIN
    SELECT string_to_array(extversion,'.')::int[] INTO v FROM pg_extension WHERE extname='pg_cron';
    IF v < ARRAY[1,5] OR (SELECT setting FROM pg_settings WHERE name='cron.database_name')<>'postgres'
       OR (SELECT setting FROM pg_settings WHERE name='cron.use_background_workers')='off'
       OR (SELECT setting FROM pg_settings WHERE name='cron.launch_active_jobs')='off' THEN
        RAISE EXCEPTION 'Need preloaded pg_cron 1.5+ on postgres with active jobs and background workers';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_settings WHERE name='cron.use_background_workers') THEN
        RAISE NOTICE 'Restricted visibility of pg_cron settings. Confirm background workers with the DB administrator.';
    END IF;
    IF NOT has_table_privilege('cron.job_run_details','DELETE') THEN
        RAISE EXCEPTION 'Missing permission for scoped cron log cleanup';
    END IF;
    IF current_setting('max_worker_processes')::int <= (SELECT setting::int FROM pg_settings WHERE name='cron.max_running_jobs') THEN
        RAISE WARNING 'Allow additional max_worker_processes for pg_cron and other workers';
    END IF;
END
$preflight$;
CREATE TEMP TABLE tammarpg_registration ON COMMIT DROP AS
SELECT datname AS db, :'tammarpg_prefix'::text AS prefix,
       format('CALL tammarpg.cron_maintenance(%s,%s,%s,%s)', :'keep_hours'::int, :'ahead_hours'::int,
               :'history_hours'::int, :'history_batches'::int) AS cmd
FROM pg_database WHERE oid=:'tammarpg_oid'::oid AND datname=:'tammarpg_db' AND current_user=:'tammarpg_owner';
DO $register$
DECLARE cfg record; spec record; old record; tag text; new_id bigint; cleanup text;
BEGIN
    SELECT * INTO STRICT cfg FROM pg_temp.tammarpg_registration;
    tag := '/* tammarpg-cron '||cfg.prefix||' */ ';
    -- Run records carry the registration tag even after a job is unscheduled
    -- and re-created under a new job ID. The per-second groups job alone writes
    -- 86,400 records a day: keep successes for an hour, other outcomes a week.
    cleanup := format($cleanup$DELETE FROM cron.job_run_details r
WHERE r.username=current_user AND r.database IN (%L,'postgres')
AND starts_with(r.command,%L) AND r.end_time < now()-CASE WHEN r.status='succeeded'
THEN interval '1 hour' ELSE interval '7 days' END$cleanup$,
                       cfg.db,tag);
    FOR spec IN SELECT * FROM (VALUES
       (cfg.prefix||'groups','1 second','CALL tammarpg.cron_groups()',cfg.db::text),
       (cfg.prefix||'maintenance','* * * * *',cfg.cmd,cfg.db::text),
       (cfg.prefix||'logs','17 * * * *',cleanup,'postgres')
    ) AS t(name,frequency,cmd,target) LOOP
        SELECT * INTO old FROM cron.job WHERE jobname=spec.name AND username=current_user;
        IF FOUND THEN
            IF left(old.command,length(tag))<>tag OR old.database<>spec.target THEN
                RAISE EXCEPTION 'Refusing to replace unrelated job %',spec.name;
            END IF;
            IF old.active AND old.command=tag||spec.cmd AND old.schedule=spec.frequency THEN
                CONTINUE;
            END IF;
            PERFORM cron.alter_job(old.jobid,schedule:=spec.frequency,command:=tag||spec.cmd,active:=true);
        ELSE
            new_id := cron.schedule_in_database(spec.name,spec.frequency,tag||spec.cmd,spec.target);
            IF new_id IS NULL THEN RAISE EXCEPTION 'Cannot register %',spec.name; END IF;
        END IF;
    END LOOP;
END
$register$;
COMMIT;
SELECT jobid,jobname,database,schedule,active FROM cron.job WHERE username=current_user
AND jobname IN (:'tammarpg_prefix'||'groups',:'tammarpg_prefix'||'maintenance',:'tammarpg_prefix'||'logs') ORDER BY jobid;
