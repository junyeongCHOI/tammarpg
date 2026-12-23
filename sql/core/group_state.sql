-- Rate and state changes of a shared group. They can end a sleep, so they load after events/idle.sql.
CREATE OR REPLACE FUNCTION tammarpg.set_group_rate(p_key text,p_capacity bigint,p_window interval DEFAULT interval '1 second')
RETURNS void LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg._change_group(p_key,NULL,p_capacity,p_window);
    SELECT tammarpg._wake_all();
$$;
CREATE OR REPLACE FUNCTION tammarpg.set_group_state(p_key text,p_state text)
RETURNS void LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_state IS NULL OR p_state NOT IN ('ACTIVE','PAUSED','DRAINING','STOPPED','CANCELLED') THEN
        RAISE EXCEPTION 'invalid group state' USING ERRCODE='22023';
    END IF;
    PERFORM tammarpg._change_group(p_key,p_state,NULL,NULL);
    PERFORM tammarpg._wake_all();
END
$$;
CREATE OR REPLACE FUNCTION tammarpg.pause_group(p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg.set_group_state(p_key,'PAUSED')
$$;
CREATE OR REPLACE FUNCTION tammarpg.resume_group(p_key text) RETURNS void
LANGUAGE sql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $$
    SELECT tammarpg.set_group_state(p_key,'ACTIVE')
$$;
REVOKE ALL ON FUNCTION tammarpg.set_group_rate(text,bigint,interval),tammarpg.set_group_state(text,text),
    tammarpg.pause_group(text),tammarpg.resume_group(text) FROM PUBLIC;
