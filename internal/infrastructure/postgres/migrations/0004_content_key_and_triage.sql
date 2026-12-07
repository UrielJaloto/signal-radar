ALTER TABLE signals.signal
    ADD COLUMN content_key text NOT NULL DEFAULT '',
    ADD COLUMN attributes jsonb NOT NULL DEFAULT '{}'
        CONSTRAINT signal_attributes_bounded CHECK (jsonb_typeof(attributes) = 'object' AND pg_column_size(attributes) <= 16384),
    ADD COLUMN urls text[] NOT NULL DEFAULT '{}',
    ADD COLUMN sources text[] NOT NULL DEFAULT '{}',
    ADD COLUMN live_fingerprints text[] NOT NULL DEFAULT '{}',
    ADD COLUMN status text NOT NULL DEFAULT 'new'
        CONSTRAINT signal_status_known CHECK (status IN ('new', 'done', 'dismissed', 'withdrawn'));

CREATE UNIQUE INDEX signal_tenant_content_key ON signals.signal (tenant_id, content_key) WHERE content_key <> '';
CREATE INDEX signal_live_fingerprints ON signals.signal USING gin (live_fingerprints);

GRANT UPDATE (status) ON signals.signal TO radar_index;
GRANT UPDATE ON signals.signal TO radar_definer;

DROP FUNCTION signals.insert_signals(jsonb);

CREATE FUNCTION signals.insert_signals(p_rows jsonb) RETURNS integer
    LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, signals AS $$
DECLARE
    item record;
    changed integer;
    affected integer := 0;
BEGIN
    FOR item IN
        SELECT * FROM jsonb_to_recordset(p_rows) AS row_value (
            tenant_id uuid, watch_ids uuid[], fingerprint text, source text, source_identity text, external_id text, url text,
            author_handle text, language text, text text, folded_text text, topics text[], sentiment text,
            is_job_posting boolean, summary text, published_at timestamptz, received_at timestamptz, classified_at timestamptz,
            content_key text, attributes jsonb
        )
    LOOP
        IF item.content_key <> '' AND EXISTS (
            SELECT 1 FROM signals.signal WHERE tenant_id = item.tenant_id AND content_key = item.content_key
        ) THEN
            UPDATE signals.signal SET
                urls = CASE WHEN item.url = ANY (urls) THEN urls ELSE urls || item.url END,
                sources = CASE WHEN item.source_identity = ANY (sources) THEN sources ELSE sources || item.source_identity END,
                live_fingerprints = CASE WHEN item.fingerprint = ANY (live_fingerprints) THEN live_fingerprints ELSE live_fingerprints || item.fingerprint END,
                watch_ids = ARRAY(SELECT DISTINCT watch FROM unnest(watch_ids || item.watch_ids) AS watch ORDER BY watch),
                status = CASE WHEN status = 'withdrawn' THEN 'new' ELSE status END
            WHERE tenant_id = item.tenant_id AND content_key = item.content_key
                AND NOT (
                    item.url = ANY (urls) AND item.source_identity = ANY (sources)
                    AND item.fingerprint = ANY (live_fingerprints) AND watch_ids @> item.watch_ids
                );
        ELSE
            INSERT INTO signals.signal (
                tenant_id, watch_ids, fingerprint, source, external_id, url, author_handle, language, text, folded_text,
                topics, sentiment, is_job_posting, summary, published_at, received_at, classified_at,
                content_key, attributes, urls, sources, live_fingerprints
            ) VALUES (
                item.tenant_id, item.watch_ids, item.fingerprint, item.source, item.external_id, item.url, item.author_handle,
                item.language, item.text, item.folded_text, item.topics, item.sentiment, item.is_job_posting, item.summary,
                item.published_at, item.received_at, item.classified_at, item.content_key, item.attributes,
                ARRAY[item.url], ARRAY[item.source_identity], ARRAY[item.fingerprint]
            ) ON CONFLICT DO NOTHING;
        END IF;
        GET DIAGNOSTICS changed = ROW_COUNT;
        affected := affected + changed;
    END LOOP;
    RETURN affected;
END
$$;

CREATE FUNCTION signals.withdraw_signals(p_fingerprints text[]) RETURNS integer
    LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, signals AS $$
    WITH withdrawn AS (
        UPDATE signals.signal SET
            live_fingerprints = ARRAY(SELECT live FROM unnest(live_fingerprints) AS live WHERE live <> ALL (p_fingerprints)),
            status = CASE WHEN status = 'new' AND live_fingerprints <@ p_fingerprints THEN 'withdrawn' ELSE status END
        WHERE live_fingerprints && p_fingerprints
            OR (fingerprint = ANY (p_fingerprints) AND cardinality(live_fingerprints) = 0 AND status = 'new')
        RETURNING 1
    )
    SELECT count(*)::integer FROM withdrawn
$$;

GRANT CREATE ON SCHEMA signals TO radar_definer;

DO $$
DECLARE
    definer text;
BEGIN
    FOREACH definer IN ARRAY ARRAY['signals.insert_signals(jsonb)', 'signals.withdraw_signals(text[])'] LOOP
        EXECUTE format('ALTER FUNCTION %s OWNER TO radar_definer', definer);
        EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', definer);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO radar_index', definer);
    END LOOP;
END
$$;

REVOKE CREATE ON SCHEMA signals FROM radar_definer;
