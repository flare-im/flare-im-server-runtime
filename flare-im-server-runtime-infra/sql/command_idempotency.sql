-- Include in the owning service's migration with its schema on search_path.
CREATE TABLE command_idempotency (
    app_id text NOT NULL,
    actor_kind text NOT NULL,
    actor_id text NOT NULL,
    operation text NOT NULL,
    request_key text NOT NULL,
    fingerprint bytea NOT NULL CHECK (octet_length(fingerprint) = 32),
    outcome bytea,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (app_id, actor_kind, actor_id, operation, request_key)
);
CREATE INDEX command_idempotency_expiry ON command_idempotency (expires_at);
