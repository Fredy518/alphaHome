-- Laptop-only. Install once in the transaction which retires the old all-table publication.
-- No subscription, connectivity, replication identity or cluster-wide setting changes.
-- Keep the guard with mirror metadata so a shared restore never refers to an omitted schema.
CREATE FUNCTION ah_mirror.prevent_private_publication()
RETURNS event_trigger
LANGUAGE plpgsql
SET search_path = pg_catalog
AS $$
BEGIN
    IF EXISTS (SELECT FROM pg_publication WHERE puballtables)
       OR EXISTS (SELECT FROM pg_publication_namespace m
                    JOIN pg_namespace n ON n.oid=m.pnnspid
                   WHERE n.nspname IN ('overseas_local','jkp_personal')
                      OR obj_description(n.oid,'pg_namespace')='alphahome:laptop-only:v1')
       OR EXISTS (SELECT FROM pg_publication_tables t
                    JOIN pg_namespace n ON n.nspname=t.schemaname
                   WHERE n.nspname IN ('overseas_local','jkp_personal')
                      OR obj_description(n.oid,'pg_namespace')='alphahome:laptop-only:v1')
    THEN
        RAISE EXCEPTION 'AlphaHome: publication would expose laptop-only data'
            USING ERRCODE = '42501';
    END IF;
END;
$$;
REVOKE ALL ON FUNCTION ah_mirror.prevent_private_publication() FROM PUBLIC;
CREATE EVENT TRIGGER alphahome_guard_private_publications
ON ddl_command_end WHEN TAG IN ('CREATE PUBLICATION', 'ALTER PUBLICATION')
EXECUTE FUNCTION ah_mirror.prevent_private_publication();
ALTER EVENT TRIGGER alphahome_guard_private_publications ENABLE ALWAYS;
