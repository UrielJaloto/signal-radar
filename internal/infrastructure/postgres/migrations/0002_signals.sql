CREATE SCHEMA signals;
GRANT USAGE ON SCHEMA signals TO radar_index, radar_definer;

CREATE TABLE signals.signal (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id uuid NOT NULL,
    watch_ids uuid[] NOT NULL,
    fingerprint text NOT NULL,
    source text NOT NULL,
    external_id text NOT NULL,
    url text NOT NULL,
    author_handle text NOT NULL,
    language text NOT NULL,
    text text NOT NULL,
    folded_text text NOT NULL,
    topics text[] NOT NULL,
    sentiment text NOT NULL,
    is_job_posting boolean NOT NULL,
    summary text NOT NULL,
    published_at timestamptz NOT NULL,
    received_at timestamptz NOT NULL,
    classified_at timestamptz NOT NULL,
    search tsvector GENERATED ALWAYS AS (to_tsvector('simple', folded_text)) STORED,
    UNIQUE (tenant_id, fingerprint)
);
CREATE INDEX signal_search ON signals.signal USING gin (search);
CREATE INDEX signal_watch_ids ON signals.signal USING gin (watch_ids);
CREATE INDEX signal_tenant_page ON signals.signal (tenant_id, published_at DESC, fingerprint DESC);
CREATE INDEX signal_published_at ON signals.signal (published_at);

ALTER TABLE signals.signal ENABLE ROW LEVEL SECURITY;
ALTER TABLE signals.signal FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON signals.signal
    USING (tenant_id = current_setting('radar.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('radar.tenant_id')::uuid);

GRANT SELECT ON signals.signal TO radar_index;
GRANT SELECT, INSERT, DELETE ON signals.signal TO radar_definer;

CREATE FUNCTION signals.insert_signals(p_rows jsonb) RETURNS integer
    LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, signals AS $$
    WITH inserted AS (
        INSERT INTO signals.signal (
            tenant_id, watch_ids, fingerprint, source, external_id, url, author_handle, language, text, folded_text,
            topics, sentiment, is_job_posting, summary, published_at, received_at, classified_at
        )
        SELECT
            tenant_id, watch_ids, fingerprint, source, external_id, url, author_handle, language, text, folded_text,
            topics, sentiment, is_job_posting, summary, published_at, received_at, classified_at
        FROM jsonb_to_recordset(p_rows) AS row_value (
            tenant_id uuid, watch_ids uuid[], fingerprint text, source text, external_id text, url text,
            author_handle text, language text, text text, folded_text text, topics text[], sentiment text,
            is_job_posting boolean, summary text, published_at timestamptz, received_at timestamptz, classified_at timestamptz
        )
        ON CONFLICT (tenant_id, fingerprint) DO NOTHING
        RETURNING 1
    )
    SELECT count(*)::integer FROM inserted
$$;

CREATE FUNCTION signals.purge_expired(p_before timestamptz, p_limit integer) RETURNS integer
    LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, signals AS $$
    WITH purged AS (
        DELETE FROM signals.signal WHERE id IN (
            SELECT id FROM signals.signal WHERE published_at < p_before LIMIT p_limit
        ) RETURNING 1
    )
    SELECT count(*)::integer FROM purged
$$;

GRANT CREATE ON SCHEMA signals TO radar_definer;

DO $$
DECLARE
    definer text;
BEGIN
    FOREACH definer IN ARRAY ARRAY['signals.insert_signals(jsonb)', 'signals.purge_expired(timestamptz, integer)'] LOOP
        EXECUTE format('ALTER FUNCTION %s OWNER TO radar_definer', definer);
        EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', definer);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO radar_index', definer);
    END LOOP;
END
$$;

REVOKE CREATE ON SCHEMA signals FROM radar_definer;
