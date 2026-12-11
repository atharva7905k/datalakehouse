-- Run as the owner before capture. Keep DDL permissions off the CDC login.
SET LOCAL lock_timeout = '5s';
DO $$
DECLARE
    expected text[] := ARRAY['floors', 'projects', 'rate_cards'];
    target text;
BEGIN
    IF (SELECT array_agg(tablename::text ORDER BY tablename)
        FROM pg_publication_tables WHERE pubname = 'construction_pub'
          AND schemaname = 'construction') IS DISTINCT FROM expected
       OR EXISTS (SELECT FROM pg_publication_tables WHERE pubname = 'construction_pub'
                  AND schemaname <> 'construction') THEN
        RAISE EXCEPTION 'Unexpected construction publication membership';
    END IF;
    FOREACH target IN ARRAY expected LOOP
        IF (SELECT relreplident FROM pg_class
            WHERE oid = format('construction.%I', target)::regclass) <> 'f' THEN
            EXECUTE format('ALTER TABLE construction.%I REPLICA IDENTITY FULL', target);
        END IF;
    END LOOP;
END $$;
