CREATE ROLE construction_writer LOGIN;
CREATE ROLE construction_cdc LOGIN REPLICATION;
-- Read Docker secrets only in the privileged bootstrap session. No literal
-- password travels in the SQL file, client command line or client output.
DO $$
DECLARE role_name text;
BEGIN
    FOREACH role_name IN ARRAY ARRAY['construction_writer', 'construction_cdc'] LOOP
        EXECUTE format('ALTER ROLE %I PASSWORD %L', role_name,
            trim(trailing E'\n' from pg_read_file('/run/secrets/' || role_name)));
    END LOOP;
END $$;
REVOKE ALL ON DATABASE construction FROM PUBLIC;
REVOKE CONNECT ON DATABASE postgres, template1 FROM PUBLIC;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
GRANT CONNECT ON DATABASE construction TO construction_writer, construction_cdc;
CREATE SCHEMA construction;
GRANT USAGE ON SCHEMA construction TO construction_writer, construction_cdc;
