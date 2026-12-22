-- Payloads only. UUID ownership, dispatch and terminal states outlive a partition.
CREATE TABLE tammarpg.ttl_payload (
    expires_at timestamptz NOT NULL,
    id uuid NOT NULL,
    is_block boolean NOT NULL,
    payload text,
    bodies bytea[],
    PRIMARY KEY (expires_at,id,is_block),
    CHECK (CASE WHEN is_block THEN payload IS NULL AND bodies IS NOT NULL
                ELSE payload IS NOT NULL AND bodies IS NULL END)
) PARTITION BY RANGE (expires_at);
ALTER TABLE tammarpg.ttl_payload ALTER COLUMN bodies SET STORAGE EXTERNAL;

CREATE TABLE tammarpg.ttl_hour (
    starts_at timestamptz PRIMARY KEY,
    part regclass NOT NULL UNIQUE,
    retire_retry_at timestamptz NOT NULL DEFAULT '-infinity',
    CHECK (starts_at = date_trunc('hour', starts_at, 'UTC'))
);

-- Producers never run DDL: TTLs outside prepared hours fall back to inline storage.
CREATE FUNCTION tammarpg._uses_hour(p_expires timestamptz) RETURNS boolean
LANGUAGE sql STABLE SET search_path = pg_catalog,pg_temp AS $$
    SELECT CASE WHEN p_expires IS NULL THEN false ELSE EXISTS (
        SELECT FROM tammarpg.ttl_hour h WHERE h.starts_at = date_trunc('hour', p_expires, 'UTC')
    ) END
$$;

-- ATTACH an empty table: a weaker parent lock than CREATE TABLE ... PARTITION OF.
CREATE FUNCTION tammarpg.prepare_ttl_hours(
    p_start timestamptz DEFAULT clock_timestamp(), p_hours integer DEFAULT 6
) RETURNS integer LANGUAGE plpgsql SET search_path = pg_catalog,pg_temp SET TimeZone = 'UTC' AS $$
DECLARE
    lo timestamptz;
    hi timestamptz;
    tab text;
    made integer := 0;
BEGIN
    IF p_start IS NULL OR NOT isfinite(p_start) OR p_hours IS NULL OR p_hours NOT BETWEEN 1 AND 168 THEN
        RAISE EXCEPTION 'finite start and 1..168 hours required' USING ERRCODE='22023';
    END IF;
    PERFORM pg_advisory_xact_lock(170525, 101);
    lo := date_trunc('hour',p_start);
    FOR n IN 1..p_hours LOOP
        hi := lo + interval '1 hour';
        IF NOT EXISTS (SELECT FROM tammarpg.ttl_hour WHERE starts_at=lo) THEN
            tab := 'payload_h' || (extract(epoch FROM lo)::bigint / 3600)::text;
            EXECUTE format('CREATE TABLE tammarpg.%I (LIKE tammarpg.ttl_payload INCLUDING ALL, CHECK (expires_at >= %L AND expires_at < %L))', tab,lo,hi);
            EXECUTE format('ALTER TABLE tammarpg.ttl_payload ATTACH PARTITION tammarpg.%I FOR VALUES FROM (%L) TO (%L)',tab,lo,hi);
            EXECUTE format('REVOKE ALL ON TABLE tammarpg.%I FROM PUBLIC',tab);
            INSERT INTO tammarpg.ttl_hour VALUES (lo,format('tammarpg.%I',tab)::regclass);
            made := made+1;
        END IF;
        lo := hi;
    END LOOP;
    RETURN made;
END
$$;
REVOKE ALL ON TABLE tammarpg.ttl_payload,tammarpg.ttl_hour FROM PUBLIC;
REVOKE ALL ON FUNCTION tammarpg._uses_hour(timestamptz), tammarpg.prepare_ttl_hours(timestamptz,integer) FROM PUBLIC;
SELECT tammarpg.prepare_ttl_hours();

-- At-most-once dispatch. Producers supply one stable UUID per logical action across lanes;
-- workers start only after the receive transaction has committed.

CREATE TABLE tammarpg.once_job (
    event_id uuid PRIMARY KEY,
    lane_id bigint NOT NULL REFERENCES tammarpg.lane,
    payload text,
    payload_hash bytea NOT NULL,
    created_at timestamptz NOT NULL DEFAULT statement_timestamp(),
    expires_at timestamptz,
    issued_at timestamptz,
    receipt uuid,
    ack_due_at timestamptz,
    acked_at timestamptz,
    failed_at timestamptz,
    error_text text,
    CHECK ((receipt IS NULL) = (issued_at IS NULL)),
    CHECK ((receipt IS NULL) = (ack_due_at IS NULL)),
    CHECK (receipt IS NOT NULL OR (acked_at IS NULL AND failed_at IS NULL)),
    CHECK (acked_at IS NULL OR failed_at IS NULL),
    hourly boolean NOT NULL DEFAULT false,
    hibernated boolean NOT NULL DEFAULT false,
    trimmed boolean NOT NULL DEFAULT false,
    CONSTRAINT once_body_location CHECK ((payload IS NULL) = (hourly OR trimmed OR acked_at IS NOT NULL))
);

CREATE INDEX once_inline_due ON tammarpg.once_job(expires_at)
    WHERE NOT hourly AND NOT trimmed AND receipt IS NULL AND expires_at IS NOT NULL;
CREATE INDEX once_preserve ON tammarpg.once_job (expires_at)
    WHERE hourly AND receipt IS NOT NULL AND acked_at IS NULL;

-- Expired jobs stay available to operators without an ever-growing prefix in the worker scan.

CREATE INDEX once_job_sleeping ON tammarpg.once_job(lane_id) WHERE hibernated;
CREATE INDEX once_ready ON tammarpg.once_job
    (lane_id, coalesce(expires_at, 'infinity'::timestamptz), created_at, event_id)
    WHERE receipt IS NULL AND NOT hibernated;
CREATE INDEX once_timeout ON tammarpg.once_job (ack_due_at, lane_id)
    WHERE receipt IS NOT NULL AND acked_at IS NULL AND failed_at IS NULL;
CREATE INDEX once_expiry ON tammarpg.once_job (expires_at, lane_id)
    WHERE receipt IS NULL AND expires_at IS NOT NULL;
CREATE INDEX once_failure ON tammarpg.once_job (failed_at, lane_id) WHERE failed_at IS NOT NULL;

-- The durable row itself is the dead letter; an expired receipt never retries.
-- Never expose the worker's ACK capability (receipt) in this view.
CREATE VIEW tammarpg.once_dlq AS
    SELECT j.lane_id, j.event_id, coalesce(j.payload,d.payload) AS payload, j.created_at, j.expires_at, j.issued_at,
           j.ack_due_at, j.error_text, j.ack_due_at AS dead_at, 'ack_timeout'::text AS reason
    FROM tammarpg.once_job AS j
    LEFT JOIN tammarpg.ttl_payload AS d ON j.hourly AND d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.receipt IS NOT NULL AND j.acked_at IS NULL AND j.failed_at IS NULL
      AND j.ack_due_at <= statement_timestamp()
    UNION ALL
    SELECT j.lane_id, j.event_id, coalesce(j.payload,d.payload) AS payload, j.created_at, j.expires_at, j.issued_at,
           j.ack_due_at, j.error_text, j.failed_at, 'failed'
    FROM tammarpg.once_job AS j
    LEFT JOIN tammarpg.ttl_payload AS d ON j.hourly AND d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.failed_at IS NOT NULL
    UNION ALL
    SELECT j.lane_id,j.event_id,j.payload,j.created_at,j.expires_at,j.issued_at,
           j.ack_due_at,j.error_text,j.expires_at,'expired'
    FROM tammarpg.once_job j
    WHERE NOT j.hourly AND NOT j.trimmed AND j.receipt IS NULL AND j.expires_at <= statement_timestamp()
    UNION ALL
    SELECT j.lane_id,j.event_id,d.payload,j.created_at,j.expires_at,j.issued_at,
           j.ack_due_at,j.error_text,j.expires_at,'expired'
    FROM tammarpg.once_job j
    JOIN tammarpg.ttl_payload d ON d.expires_at=j.expires_at AND d.id=j.event_id AND NOT d.is_block
    WHERE j.hourly AND j.receipt IS NULL AND j.expires_at <= statement_timestamp()
      AND j.expires_at >= (SELECT min(h.starts_at) FROM tammarpg.ttl_hour h);
REVOKE ALL ON TABLE tammarpg.once_job, tammarpg.once_dlq FROM PUBLIC;
