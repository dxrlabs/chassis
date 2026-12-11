-- Reference Cloud Spanner DDL for github.com/dxrlabs/chassis/outbox/spanner.
-- Multi-tenant apps may interleave this table under their tenant parent table
-- and configure Store with WithTableName and WithPartitionColumn.

CREATE TABLE chassis_outbox (
    partition_key STRING(128) NOT NULL,
    outbox_id     STRING(36) NOT NULL,
    subject       STRING(256) NOT NULL,
    payload       BYTES(MAX) NOT NULL,
    attributes    STRING(MAX),
    ordering_key  STRING(256),
    created_at    TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp=true),
    published_at  TIMESTAMP OPTIONS (allow_commit_timestamp=true),
    locked_until  TIMESTAMP,
    attempts      INT64 NOT NULL DEFAULT (0)
) PRIMARY KEY (partition_key, outbox_id);

CREATE INDEX chassis_outbox_pending_idx
    ON chassis_outbox (published_at, locked_until, created_at);

CREATE TABLE chassis_inbox (
    message_id  STRING(256) NOT NULL,
    received_at TIMESTAMP NOT NULL OPTIONS (allow_commit_timestamp=true)
) PRIMARY KEY (message_id);
