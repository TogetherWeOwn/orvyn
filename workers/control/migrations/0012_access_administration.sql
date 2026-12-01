CREATE TABLE api_credentials (
    scope TEXT PRIMARY KEY CHECK (scope IN ('full', 'submit')),
    digest TEXT NOT NULL,
    previous_digest TEXT,
    previous_until INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE admin_audit (
    id TEXT PRIMARY KEY,
    created_ms INTEGER NOT NULL,
    actor TEXT NOT NULL,
    action TEXT NOT NULL,
    intent_signature TEXT NOT NULL,
    outcome INTEGER,
    outcome_signature TEXT
);

CREATE INDEX admin_audit_recent ON admin_audit (created_ms DESC, id DESC);
