-- Run from the target DB to report all managed jobs, including missing ones.
\ir context.sql
SELECT to_regclass('tammarpg.s1_compaction') IS NOT NULL AS tammarpg_has_auto \gset
\if :tammarpg_has_auto
  SELECT finished_at,elapsed_ms,batches,moved,pruned,peak_chunk,next_chunk,budget_hit
  FROM tammarpg.s1_compaction;
\endif
\connect -reuse-previous=on postgres
SELECT extversion,(SELECT setting FROM pg_settings WHERE name='cron.use_background_workers') AS background_workers,
       (SELECT setting FROM pg_settings WHERE name='cron.log_run') AS log_runs,(SELECT setting FROM pg_settings WHERE name='cron.max_running_jobs') AS job_slots,
       current_setting('max_worker_processes') AS worker_slots FROM pg_extension WHERE extname='pg_cron';
WITH wanted AS (
    SELECT :'tammarpg_prefix'||name AS jobname,CASE WHEN name='logs' THEN 'postgres' ELSE :'tammarpg_db' END AS db
    FROM unnest(ARRAY['groups','maintenance','logs']) AS t(name)
), latest AS (
    SELECT DISTINCT ON (r.jobid) r.jobid,r.status,r.start_time,r.end_time,r.return_message
    FROM cron.job_run_details r JOIN cron.job j USING (jobid) JOIN wanted w ON j.jobname=w.jobname
    WHERE j.username=current_user AND r.username=current_user AND r.end_time IS NOT NULL
    ORDER BY r.jobid,r.runid DESC
)
SELECT w.jobname,w.db,j.jobid,j.schedule,coalesce(j.active,false) AS active,
       l.status AS last_result,l.end_time,l.end_time-l.start_time AS duration,
       CASE WHEN l.status<>'succeeded' THEN l.return_message END AS error
FROM wanted w LEFT JOIN cron.job j ON j.jobname=w.jobname AND j.database=w.db AND j.username=current_user
    AND starts_with(j.command,'/* tammarpg-cron '||:'tammarpg_prefix'||' */ ')
LEFT JOIN latest l ON j.jobid=l.jobid ORDER BY w.jobname;
