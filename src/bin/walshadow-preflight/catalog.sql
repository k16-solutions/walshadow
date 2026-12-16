WITH RECURSIVE domains AS (
    SELECT d.oid, d.typbasetype AS base_oid, d.typtypmod AS typmod
    FROM pg_type d JOIN pg_type t ON t.oid = d.typbasetype
    WHERE t.typbasetype = 0 AND d.typbasetype <> 0
    UNION ALL
    SELECT d.oid, b.base_oid, coalesce(nullif(d.typtypmod, -1), b.typmod)
    FROM pg_type d JOIN domains b ON b.oid = d.typbasetype
    WHERE d.typbasetype <> 0
), dependencies(seed, oid) AS (
    SELECT DISTINCT a.atttypid, a.atttypid
    FROM pg_attribute a
    WHERE a.attnum > 0 AND NOT a.attisdropped AND a.atttypid >= $1::oid
    UNION
    SELECT deps.seed, child.oid
    FROM dependencies deps JOIN pg_type t ON t.oid = deps.oid
    CROSS JOIN LATERAL (
        SELECT t.typelem
        UNION ALL SELECT t.typbasetype
        UNION ALL SELECT a.atttypid FROM pg_attribute a
            WHERE a.attrelid = t.typrelid AND a.attnum > 0 AND NOT a.attisdropped
        UNION ALL SELECT r.rngsubtype FROM pg_range r WHERE r.rngtypid = t.oid
        UNION ALL SELECT r.rngtypid FROM pg_range r WHERE r.rngmultitypid = t.oid
    ) child(oid)
    WHERE child.oid >= $1::oid
), extensions AS (
    SELECT deps.seed, array_agg(DISTINCT e.extname::text ORDER BY e.extname::text) AS names
    FROM dependencies deps JOIN pg_depend d ON d.objid = deps.oid
    JOIN pg_extension e ON e.oid = d.refobjid
    WHERE d.classid = 'pg_type'::regclass AND d.refclassid = 'pg_extension'::regclass
      AND d.deptype = 'e'
    GROUP BY deps.seed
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
       a.attname, a.attnotnull,
       CASE WHEN array_position(i.indkey::int2[], a.attnum) < i.indnkeyatts
            THEN cardinality(array_positions(i.indkey::int2[], a.attnum)) ELSE 0 END AS key_uses,
       CASE WHEN $2 AND a.attnum = ANY(i.indkey)
            THEN has_column_privilege(c.oid, a.attnum, 'SELECT') END AS can_read_key,
       col.collisdeterministic IS FALSE AS nonbinary,
       a.attgenerated = 'v' AS virtual, b.oid AS base_oid, coalesce(d.typmod, a.atttypmod) AS typmod,
       ext.names AS extensions
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_index i ON i.indrelid = c.oid AND i.indisvalid AND i.indimmediate
    AND ((c.relreplident IN ('d', 'f') AND i.indisprimary)
         OR (c.relreplident = 'i' AND i.indisreplident))
LEFT JOIN pg_attribute a ON a.attrelid = c.oid AND a.attnum > 0 AND NOT a.attisdropped
LEFT JOIN pg_collation col ON col.oid = i.indcollation[array_position(i.indkey::int2[], a.attnum)]
LEFT JOIN domains d ON d.oid = a.atttypid
LEFT JOIN pg_type b ON b.oid = coalesce(d.base_oid, a.atttypid)
LEFT JOIN extensions ext ON ext.seed = a.atttypid
WHERE c.relkind IN ('r', 'p', 'm') AND c.relpersistence <> 't'
  AND n.nspname NOT LIKE 'pg\_%' AND n.nspname <> 'information_schema'
