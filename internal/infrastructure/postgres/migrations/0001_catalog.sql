REVOKE ALL ON SCHEMA public FROM PUBLIC;

CREATE SCHEMA catalog;
GRANT USAGE ON SCHEMA catalog TO radar_api, radar_definer;

CREATE TABLE catalog.tenant (
    id uuid PRIMARY KEY,
    name text NOT NULL,
    created_at timestamptz NOT NULL
);

CREATE TABLE catalog.member (
    tenant_id uuid NOT NULL REFERENCES catalog.tenant (id) ON DELETE CASCADE,
    email text NOT NULL,
    user_id text,
    role text NOT NULL,
    status text NOT NULL CHECK (status IN ('active', 'invited')),
    created_at timestamptz NOT NULL
);
CREATE UNIQUE INDEX member_tenant_email ON catalog.member (tenant_id, lower(email));
CREATE UNIQUE INDEX member_active_user ON catalog.member (user_id) WHERE status = 'active';
CREATE INDEX member_invited_email ON catalog.member (lower(email), created_at) WHERE status = 'invited';
CREATE INDEX member_tenant_page ON catalog.member (tenant_id, created_at DESC, email DESC);

CREATE TABLE catalog.watch (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES catalog.tenant (id) ON DELETE CASCADE,
    name text NOT NULL,
    query_text text NOT NULL,
    sources text[] NOT NULL,
    languages text[] NOT NULL,
    is_enabled boolean NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);
CREATE UNIQUE INDEX watch_tenant_name ON catalog.watch (tenant_id, lower(name));
CREATE INDEX watch_tenant_page ON catalog.watch (tenant_id, created_at DESC, id DESC);

CREATE TABLE catalog.alert_rule (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES catalog.tenant (id) ON DELETE CASCADE,
    watch_id uuid NOT NULL REFERENCES catalog.watch (id) ON DELETE CASCADE,
    kind text NOT NULL,
    destination text NOT NULL,
    is_job_posting_only boolean NOT NULL,
    sentiment text NOT NULL,
    topic text NOT NULL,
    secret bytea NOT NULL,
    is_enabled boolean NOT NULL,
    created_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL
);
CREATE INDEX alert_rule_tenant_page ON catalog.alert_rule (tenant_id, created_at DESC, id DESC);

CREATE TABLE catalog.api_key (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES catalog.tenant (id) ON DELETE CASCADE,
    name text NOT NULL,
    token_hash bytea NOT NULL UNIQUE,
    scopes text[] NOT NULL,
    created_at timestamptz NOT NULL,
    last_used_at timestamptz,
    revoked_at timestamptz
);
CREATE INDEX api_key_tenant_page ON catalog.api_key (tenant_id, created_at DESC, id DESC);

CREATE TABLE catalog.audit_entry (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL REFERENCES catalog.tenant (id) ON DELETE CASCADE,
    actor_id text NOT NULL,
    action text NOT NULL,
    resource_id text NOT NULL,
    request_id text NOT NULL,
    client_address inet,
    occurred_at timestamptz NOT NULL
);
CREATE INDEX audit_entry_tenant_page ON catalog.audit_entry (tenant_id, occurred_at DESC, id DESC);

CREATE FUNCTION catalog.refuse_audit_change() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit entries are append-only';
END
$$;
CREATE TRIGGER audit_entry_append_only BEFORE UPDATE OR DELETE ON catalog.audit_entry
    FOR EACH ROW EXECUTE FUNCTION catalog.refuse_audit_change();

CREATE TABLE catalog.idempotency_record (
    tenant_id uuid NOT NULL REFERENCES catalog.tenant (id) ON DELETE CASCADE,
    scope text NOT NULL,
    fingerprint text NOT NULL,
    snapshot bytea,
    completed_at timestamptz,
    created_at timestamptz NOT NULL,
    PRIMARY KEY (tenant_id, scope)
);
CREATE INDEX idempotency_record_created_at ON catalog.idempotency_record (created_at);

CREATE TABLE catalog.outbox (
    id bigserial PRIMARY KEY,
    topic text NOT NULL,
    key text NOT NULL,
    payload jsonb,
    is_tombstone boolean NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE FUNCTION catalog.notify_outbox() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('radar_outbox', '');
    RETURN NULL;
END
$$;
CREATE TRIGGER outbox_notify AFTER INSERT ON catalog.outbox
    FOR EACH STATEMENT EXECUTE FUNCTION catalog.notify_outbox();

DO $$
DECLARE
    owned text;
BEGIN
    FOREACH owned IN ARRAY ARRAY['tenant', 'member', 'watch', 'alert_rule', 'api_key', 'audit_entry', 'idempotency_record'] LOOP
        EXECUTE format('ALTER TABLE catalog.%I ENABLE ROW LEVEL SECURITY', owned);
        EXECUTE format('ALTER TABLE catalog.%I FORCE ROW LEVEL SECURITY', owned);
    END LOOP;
END
$$;

CREATE POLICY tenant_isolation ON catalog.tenant
    USING (id = current_setting('radar.tenant_id')::uuid)
    WITH CHECK (id = current_setting('radar.tenant_id')::uuid);
CREATE POLICY tenant_isolation ON catalog.member
    USING (tenant_id = current_setting('radar.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('radar.tenant_id')::uuid);
CREATE POLICY tenant_isolation ON catalog.watch
    USING (tenant_id = current_setting('radar.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('radar.tenant_id')::uuid);
CREATE POLICY tenant_isolation ON catalog.alert_rule
    USING (tenant_id = current_setting('radar.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('radar.tenant_id')::uuid);
CREATE POLICY tenant_isolation ON catalog.api_key
    USING (tenant_id = current_setting('radar.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('radar.tenant_id')::uuid);
CREATE POLICY tenant_isolation ON catalog.audit_entry
    USING (tenant_id = current_setting('radar.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('radar.tenant_id')::uuid);
CREATE POLICY tenant_isolation ON catalog.idempotency_record
    USING (tenant_id = current_setting('radar.tenant_id')::uuid)
    WITH CHECK (tenant_id = current_setting('radar.tenant_id')::uuid);

GRANT SELECT, UPDATE ON catalog.tenant TO radar_api;
GRANT SELECT, INSERT, UPDATE, DELETE ON catalog.member, catalog.watch, catalog.alert_rule, catalog.api_key, catalog.idempotency_record TO radar_api;
GRANT SELECT, INSERT ON catalog.audit_entry TO radar_api;
GRANT INSERT ON catalog.outbox TO radar_api;
GRANT USAGE ON SEQUENCE catalog.outbox_id_seq TO radar_api;

GRANT SELECT, INSERT ON catalog.tenant, catalog.member, catalog.audit_entry TO radar_definer;
GRANT SELECT ON catalog.api_key TO radar_definer;
GRANT SELECT, DELETE ON catalog.idempotency_record, catalog.outbox TO radar_definer;

CREATE FUNCTION catalog.find_member_by_user(p_user_id text) RETURNS SETOF catalog.member
    LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, catalog AS $$
    SELECT * FROM catalog.member WHERE user_id = p_user_id AND status = 'active'
$$;

CREATE FUNCTION catalog.find_invitation_by_email(p_email text) RETURNS SETOF catalog.member
    LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, catalog AS $$
    SELECT * FROM catalog.member WHERE lower(email) = lower(p_email) AND status = 'invited' ORDER BY created_at LIMIT 1
$$;

CREATE FUNCTION catalog.find_api_key_by_hash(p_hash bytea) RETURNS SETOF catalog.api_key
    LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, catalog AS $$
    SELECT * FROM catalog.api_key WHERE token_hash = p_hash
$$;

CREATE FUNCTION catalog.create_tenant_with_owner(p_tenant jsonb, p_member jsonb, p_entry jsonb) RETURNS void
    LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, catalog AS $$
    WITH created_tenant AS (
        INSERT INTO catalog.tenant SELECT * FROM jsonb_populate_record(NULL::catalog.tenant, p_tenant) RETURNING id
    ), created_member AS (
        INSERT INTO catalog.member SELECT * FROM jsonb_populate_record(NULL::catalog.member, p_member) RETURNING tenant_id
    )
    INSERT INTO catalog.audit_entry SELECT * FROM jsonb_populate_record(NULL::catalog.audit_entry, p_entry)
$$;

CREATE FUNCTION catalog.purge_idempotency_records(p_before timestamptz, p_limit integer) RETURNS integer
    LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, catalog AS $$
    WITH purged AS (
        DELETE FROM catalog.idempotency_record WHERE ctid IN (
            SELECT ctid FROM catalog.idempotency_record WHERE created_at < p_before LIMIT p_limit
        ) RETURNING 1
    )
    SELECT count(*)::integer FROM purged
$$;

CREATE FUNCTION catalog.claim_outbox_events(p_limit integer) RETURNS SETOF catalog.outbox
    LANGUAGE sql STABLE SECURITY DEFINER SET search_path = pg_catalog, catalog AS $$
    SELECT * FROM catalog.outbox ORDER BY id LIMIT p_limit
$$;

CREATE FUNCTION catalog.delete_outbox_events(p_ids bigint[]) RETURNS void
    LANGUAGE sql SECURITY DEFINER SET search_path = pg_catalog, catalog AS $$
    DELETE FROM catalog.outbox WHERE id = ANY (p_ids)
$$;

GRANT CREATE ON SCHEMA catalog TO radar_definer;

DO $$
DECLARE
    definer text;
BEGIN
    FOREACH definer IN ARRAY ARRAY[
        'catalog.find_member_by_user(text)', 'catalog.find_invitation_by_email(text)', 'catalog.find_api_key_by_hash(bytea)',
        'catalog.create_tenant_with_owner(jsonb, jsonb, jsonb)', 'catalog.purge_idempotency_records(timestamptz, integer)',
        'catalog.claim_outbox_events(integer)', 'catalog.delete_outbox_events(bigint[])'
    ] LOOP
        EXECUTE format('ALTER FUNCTION %s OWNER TO radar_definer', definer);
        EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', definer);
        EXECUTE format('GRANT EXECUTE ON FUNCTION %s TO radar_api', definer);
    END LOOP;
END
$$;

REVOKE CREATE ON SCHEMA catalog FROM radar_definer;
