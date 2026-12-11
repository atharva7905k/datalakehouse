-- Database-level lock serializes provisioning, including initial schema creation.
SELECT pg_advisory_xact_lock(73151);
CREATE SCHEMA IF NOT EXISTS construction_admin;
CREATE TABLE IF NOT EXISTS construction_admin.migrations (
    version integer PRIMARY KEY, applied_at timestamptz NOT NULL DEFAULT now()
);
SELECT NOT EXISTS (SELECT FROM construction_admin.migrations WHERE version = 1) AS apply_stage1 \gset
\if :apply_stage1
\ir roles.sql
\ir schema.sql
\ir seed.sql
INSERT INTO construction_admin.migrations(version) VALUES (1);
\endif
