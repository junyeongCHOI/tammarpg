-- Only a trusted maintenance client can decode Zstandard. Keep the original
-- offsets and commit a replacement only if the same members are still live.
CREATE FUNCTION tammarpg.maintain_event_frames(p_limit integer)
RETURNS TABLE(changed integer,frame_id bigint,removed bigint,data bytea)
LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    changed:=tammarpg.maintain_consumer_events(p_limit);
    SELECT f.frame_id,f.removed,f.data INTO frame_id,removed,data
    FROM tammarpg.shared_frame f WHERE f.pending
    ORDER BY f.frame_id LIMIT 1 FOR UPDATE SKIP LOCKED;
    RETURN NEXT;
END
$$;

CREATE FUNCTION tammarpg.compact_event_frame(p_frame bigint,p_removed bigint,p_data bytea)
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $$
BEGIN
    IF p_data IS NOT NULL AND NOT tammarpg._valid_event_frame(p_data,2) THEN
        RAISE EXCEPTION 'invalid replacement frame' USING ERRCODE='22023';
    END IF;
    UPDATE tammarpg.shared_frame f
    SET data=CASE WHEN octet_length(p_data)<octet_length(f.data) THEN p_data ELSE f.data END,
        pending=false
    WHERE f.frame_id=p_frame AND f.pending AND f.removed=p_removed;
    RETURN FOUND::integer;
END
$$;
REVOKE ALL ON FUNCTION tammarpg.maintain_event_frames(integer),
    tammarpg.compact_event_frame(bigint,bigint,bytea) FROM PUBLIC;
