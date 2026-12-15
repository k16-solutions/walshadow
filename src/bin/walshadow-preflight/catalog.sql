WITH RECURSIVE domains AS (
    SELECT d.oid, d.typbasetype AS base_oid, d.typtypmod AS typmod
    FROM pg_type d JOIN pg_type t ON t.oid = d.typbasetype
    WHERE t.typbasetype = 0 AND d.typbasetype <> 0
    UNION ALL
    SELECT d.oid, b.base_oid, coalesce(nullif(d.typtypmod, -1), b.typmod)
    FROM pg_type d JOIN domains b ON b.oid = d.typbasetype
    WHERE d.typbasetype <> 0
), extensions AS (
    SELECT d.objid, e.extname
    FROM pg_depend d JOIN pg_extension e ON e.oid = d.refobjid
    WHERE d.classid = 'pg_type'::regclass AND d.refclassid = 'pg_extension'::regclass
      AND d.deptype = 'e'
)
SELECT c.oid, a.attnum, n.nspname, c.relname, c.relispartition,
       c.relkind = 'p' AS partitioned, c.relkind = 'm' AS materialized_view,
       c.relpersistence = 'u' AS unlogged,
       i.indexrelid IS NOT NULL AS has_key, i.indnatts > i.indnkeyatts AS covering,
       has_schema_privilege(c.relnamespace, 'USAGE') AND has_table_privilege(c.oid, 'SELECT')
           AND NOT row_security_active(c.oid) AS can_copy,
       CASE WHEN c.reltoastrelid <> 0 THEN
           has_schema_privilege('pg_toast'::regnamespace, 'USAGE')
           AND has_table_privilege(c.reltoastrelid, 'SELECT') IS TRUE
       END AS can_copy_toast,
       a.attname, a.attnotnull, a.attnum = ANY(i.indkey) AS key_column,
       col.collisdeterministic IS FALSE AS nonbinary,
       a.attgenerated = 'v' AS virtual, b.oid AS base_oid, coalesce(d.typmod, a.atttypmod) AS typmod,
       coalesce(ext.extname, elem.extname) AS extension
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisvalid AND i.indimmediate
    AND ((c.relreplident IN ('d', 'f') AND i.indisprimary)
         OR (c.relreplident = 'i' AND i.indisreplident))
LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
LEFT JOIN pg_collation col ON col.oid = i.indcollation[array_position(i.indkey::int2[], a.attnum)]
LEFT JOIN domains d ON d.oid = a.atttypid
LEFT JOIN pg_type b ON b.oid = coalesce(d.base_oid, a.atttypid)
LEFT JOIN domains element ON element.oid = b.typelem
LEFT JOIN extensions ext ON ext.objid = b.oid
LEFT JOIN extensions elem ON elem.objid = coalesce(element.base_oid, b.typelem)
WHERE c.relkind IN ('r', 'p', 'm') AND c.relpersistence <> 't'
  AND n.nspname NOT LIKE 'pg\_%' AND n.nspname <> 'information_schema'
