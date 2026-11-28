CREATE SCHEMA alerting;
GRANT USAGE ON SCHEMA alerting TO radar_alert, radar_definer;

CREATE TABLE alerting.delivery (
    id uuid PRIMARY KEY,
    rule_id uuid NOT NULL,
    tenant_id uuid NOT NULL,
    signal_fingerprint text NOT NULL,
    status text NOT NULL CHECK (status IN ('pending', 'sending', 'succeeded', 'dead')),
    payload jsonb NOT NULL,
    attempts integer NOT NULL,
    next_attempt_at timestamptz NOT NULL,
    last_attempt_at timestamptz,
    last_error text NOT NULL DEFAULT '',
    claimed_until timestamptz,
    created_at timestamptz NOT NULL,
    UNIQUE (rule_id, signal_fingerprint)
);
CREATE INDEX delivery_due ON alerting.delivery (next_attempt_at) WHERE status = 'pending';
CREATE INDEX delivery_claimed ON alerting.delivery (claimed_until) WHERE status = 'sending';
CREATE INDEX delivery_rule_page ON alerting.delivery (tenant_id, rule_id, created_at DESC, id DESC);

ALTER TABLE alerting.delivery ENABLE ROW LEVEL SECURITY;
ALTER TABLE alerting.delivery FORCE ROW LEVEL SECURITY;
CREATE POLICY tenant_isolation ON alerting.delivery
    USING (tenant_id = current_setting('radar.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('radar.tenant_id')::uuid);

GRANT SELECT ON alerting.delivery TO radar_alert;
GRANT SELECT, INSERT, UPDATE ON alerting.delivery TO radar_definer;

CREATE FUNCTION alerting.create_deliveries(p_rows jsonb) RETURNS integer
    LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, alerting AS $$
    WITH created AS (
        INSERT INTO alerting.delivery (id, rule_id, tenant_id, signal_fingerprint, status, payload, attempts, next_attempt_at, created_at)
        SELECT id, rule_id, tenant_id, signal_fingerprint, status, payload, attempts, next_attempt_at, created_at
        FROM jsonb_to_recordset(p_rows) AS row_value (
            id uuid, rule_id uuid, tenant_id uuid, signal_fingerprint text, status text, payload jsonb,
            attempts integer, next_attempt_at timestamptz, created_at timestamptz
        )
        ON CONFLICT (rule_id, signal_fingerprint) DO NOTHING
        RETURNING 1
    )
    SELECT count(*)::integer FROM created
$$;

CREATE FUNCTION alerting.claim_due_deliveries(p_now timestamptz, p_limit integer, p_lease interval) RETURNS SETOF alerting.delivery
    LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, alerting AS $$
    UPDATE alerting.delivery SET status = 'sending', claimed_until = p_now + p_lease
    WHERE id IN (
        SELECT id FROM alerting.delivery
        WHERE (status = 'pending' AND next_attempt_at <= p_now) OR (status = 'sending' AND claimed_until < p_now)
        ORDER BY next_attempt_at
        LIMIT p_limit
        FOR UPDATE SKIP LOCKED
    )
    RETURNING *
$$;

CREATE FUNCTION alerting.save_delivery(p_row jsonb) RETURNS integer
    LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, alerting AS $$
    WITH saved AS (
        UPDATE alerting.delivery AS stored SET
            status = changed.status, attempts = changed.attempts, next_attempt_at = changed.next_attempt_at,
            last_attempt_at = changed.last_attempt_at, last_error = changed.last_error, claimed_until = NULL
        FROM jsonb_to_record(p_row) AS changed (
            id uuid, status text, attempts integer, next_attempt_at timestamptz, last_attempt_at timestamptz, last_error text
        )
        WHERE stored.id = changed.id AND stored.status = 'sending'
        RETURNING 1
    )
    SELECT count(*)::integer FROM saved
$$;

CREATE FUNCTION alerting.list_recent_statuses(p_rule_id uuid, p_limit integer) RETURNS SETOF text
    LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, alerting AS $$
    SELECT status FROM alerting.delivery WHERE rule_id = p_rule_id ORDER BY created_at DESC, id DESC LIMIT p_limit
$$;

GRANT CREATE ON SCHEMA alerting TO radar_definer;

DO $$
DECLARE
    definer text;
BEGIN
    FOREACH definer IN ARRAY ARRAY[
        'alerting.create_deliveries(jsonb)', 'alerting.claim_due_deliveries(timestamptz, integer, interval)',
        'alerting.save_delivery(jsonb)', 'alerting.list_recent_statuses(uuid, integer)'
    ] LOOP
        EXECUTE format('ALTER FUNCTION %s OWNER TO radar_definer', definer);
        EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', definer);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO radar_alert', definer);
    END LOOP;
END
$$;

REVOKE CREATE ON SCHEMA alerting FROM radar_definer;
