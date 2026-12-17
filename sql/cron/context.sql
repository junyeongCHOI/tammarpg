-- Internal. Start in the queue database, using its installer login.
\set ON_ERROR_STOP on
\set AUTOCOMMIT on
DO $check$
BEGIN
    IF pg_catalog.pg_is_in_recovery() OR current_setting('transaction_read_only')::boolean THEN
        RAISE EXCEPTION 'Connect to the writer';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_namespace WHERE nspname='tammarpg' AND nspowner=current_user::regrole)
       OR current_user<>session_user THEN
        RAISE EXCEPTION 'Log in directly as the tammarpg schema owner in the queue database';
    END IF;
END
$check$;
SELECT current_database() AS tammarpg_db, oid AS tammarpg_oid, current_user AS tammarpg_owner,
       'tammarpg_'||oid||'_' AS tammarpg_prefix FROM pg_catalog.pg_database WHERE datname=current_database() \gset

-- Definer routines rely on the queue owner controlling the tammarpg namespace.
DO $check_owner$
DECLARE
    ns pg_catalog.pg_namespace%ROWTYPE;
BEGIN
    SET LOCAL search_path=pg_catalog,pg_temp;
    SELECT * INTO ns FROM pg_catalog.pg_namespace WHERE nspname='tammarpg';
    IF ns.nspowner IS DISTINCT FROM current_user::regrole::oid
       OR EXISTS (SELECT FROM aclexplode(ns.nspacl) a
                   WHERE a.privilege_type='CREATE' AND a.grantee<>ns.nspowner)
       OR EXISTS (SELECT FROM pg_class c WHERE c.relnamespace=ns.oid AND c.relowner<>ns.nspowner)
       OR EXISTS (SELECT FROM pg_proc p WHERE p.pronamespace=ns.oid AND p.proowner<>ns.nspowner)
       OR EXISTS (SELECT FROM pg_type t WHERE t.typnamespace=ns.oid AND t.typowner<>ns.nspowner) THEN
        RAISE EXCEPTION 'The tammarpg owner must own all queue objects and be the only role with CREATE on tammarpg'
            USING ERRCODE='42501';
    END IF;
END
$check_owner$;
