\set ON_ERROR_STOP on
BEGIN;
GRANT USAGE ON SCHEMA :"schema" TO :"inspector";
GRANT USAGE ON SCHEMA pg_toast TO :"inspector";
SELECT format('GRANT SELECT ON TABLE %I.%I TO %I', n.nspname, r.relname, :'inspector')
FROM pg_catalog.pg_class AS t
JOIN pg_catalog.pg_namespace AS src ON src.oid = t.relnamespace
JOIN pg_catalog.pg_class AS r ON r.oid IN (t.oid, t.reltoastrelid)
JOIN pg_catalog.pg_namespace AS n ON n.oid = r.relnamespace
WHERE src.nspname = :'schema'
  AND src.nspname !~ '^pg_'
  AND src.nspname <> 'information_schema'
  AND t.relkind = 'r' AND t.relpersistence = 'p' AND NOT t.relrowsecurity
\gexec
COMMIT;
