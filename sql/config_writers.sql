\set ON_ERROR_STOP on

BEGIN READ ONLY;
SET LOCAL search_path = pg_catalog, pg_temp;
SET LOCAL statement_timeout = '2s';

WITH config_schema AS (
    SELECT oid, nspowner
    FROM pg_namespace
    WHERE oid = format('%I', :'walshadow_schema')::regnamespace
), objects AS (
    SELECT 'schema' AS object_name, oid AS schema_id, NULL::oid AS table_id, nspowner AS owner_id
    FROM config_schema
    UNION ALL
    SELECT expected.object_name, s.oid, c.oid, c.relowner
    FROM config_schema s
    CROSS JOIN (VALUES ('config_global'), ('config_namespace'), ('config_table'),
                       ('config_column'), ('tenant')) AS expected(object_name)
    LEFT JOIN pg_class c ON c.relnamespace = s.oid AND c.relname = expected.object_name
                        AND c.relkind = 'r'
), writers AS MATERIALIZED (
    SELECT o.object_name, r.oid AS role_id
    FROM objects o CROSS JOIN pg_roles r
    WHERE o.owner_id IS NOT NULL
      AND (pg_has_role(r.oid, o.owner_id, 'USAGE')
           OR CASE WHEN o.table_id IS NULL
                   THEN has_schema_privilege(r.oid, o.schema_id, 'CREATE')
                   ELSE has_table_privilege(r.oid, o.table_id, 'DELETE, TRUNCATE, TRIGGER')
                     OR has_any_column_privilege(r.oid, o.table_id, 'INSERT, UPDATE')
              END)
)
SELECT o.object_name, pg_get_userbyid(o.owner_id) AS owner,
       ARRAY(SELECT login.rolname FROM pg_roles login
             WHERE login.rolcanlogin
               AND EXISTS (SELECT FROM writers w
                           WHERE w.object_name = o.object_name
                             AND pg_has_role(login.oid, w.role_id, 'SET'))
             ORDER BY login.rolname) AS potential_writers
FROM objects o
ORDER BY o.object_name;

COMMIT;
