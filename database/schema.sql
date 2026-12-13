BEGIN IMMEDIATE;

CREATE TABLE IF NOT EXISTS bundles (
    id INTEGER PRIMARY KEY,
    component TEXT NOT NULL,
    input_hash TEXT NOT NULL,
    blob TEXT NOT NULL,
    checksum TEXT NOT NULL,
    size INTEGER NOT NULL,
    last_used REAL NOT NULL,
    UNIQUE (component, input_hash)
);

CREATE TABLE IF NOT EXISTS leases (
    deployment TEXT PRIMARY KEY,
    bundle_id INTEGER NOT NULL REFERENCES bundles(id),
    expires REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS leases_bundle ON leases(bundle_id);

COMMIT;
