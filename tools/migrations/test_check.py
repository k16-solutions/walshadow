import io
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path

from tools.migrations import check


class MigrationChecks(unittest.TestCase):
    def test_replication_changes(self):
        for ddl, rule in [
            ("ADD CONSTRAINT custom PRIMARY KEY (id)", "key"),
            ("ADD PRIMARY KEY USING INDEX existing_key", "key"),
            ("ADD COLUMN id bigint PRIMARY KEY", "key"),
            ("DROP CONSTRAINT IF EXISTS custom CASCADE", "key"),
            ("REPLICA IDENTITY USING INDEX ix", "identity"),
            ("REPLICA IDENTITY FULL", "identity"),
            ("REPLICA IDENTITY DEFAULT", "identity"),
            ("REPLICA IDENTITY NOTHING", "identity"),
            ("ALTER COLUMN id SET DATA TYPE bigint USING id::bigint", "type"),
            ("ALTER v TYPE varchar(20)", "type"),
            ("ALTER v SET NOT NULL", "nullability"),
            ("ALTER v DROP NOT NULL", "nullability"),
            ("ADD COLUMN v text DEFAULT 'x' NOT NULL", "nullability"),
            ("ADD COLUMN v int GENERATED ALWAYS AS IDENTITY", "nullability"),
            ("ADD COLUMN v bigserial", "nullability"),
            ("RENAME TO other", "rename"),
            ("SET SCHEMA archive", "schema"),
            ("SET UNLOGGED", "unlogged"),
            ("DROP COLUMN id", "key"),
            ("RENAME id TO other", "key"),
        ]:
            with self.subTest(ddl=ddl):
                sql = f'ALTER TABLE IF EXISTS ONLY "x.y"."Orders" {ddl};'
                self.assertEqual(list(check.findings(sql, {})), [(1, rule)])

    def test_table_and_schema_operations(self):
        for sql, rule in [
            ("ALTER SCHEMA public RENAME TO new_schema;", "schema"),
            ("CREATE UNLOGGED TABLE t (id integer PRIMARY KEY)", "unlogged"),
            ("CREATE UNLOGGED TABLE t AS SELECT 1 AS id", "unlogged"),
            ("SELECT 1 AS id INTO UNLOGGED t", "unlogged"),
            ("SELECT 1 AS id INTO UNLOGGED t UNION ALL SELECT 2", "unlogged"),
            ("SELECT 1 INTO UNLOGGED t UNION SELECT 2 EXCEPT SELECT 3", "unlogged"),
            ("DROP OWNED BY CURRENT_USER;", "drop"),
            ("TRUNCATE TABLE public.a RESTART IDENTITY;", "truncate"),
            ("DROP INDEX CONCURRENTLY IF EXISTS public.ix", "identity"),
            ("DO $$ BEGIN EXECUTE 'DROP TABLE t'; END $$", "procedural"),
            ("ALTER TABLE t ADD CONSTRAINT c NOT NULL v", "nullability"),
        ]:
            with self.subTest(sql=sql):
                self.assertEqual(list(check.findings(sql, {})), [(1, rule)])

    def test_cascading_drops_can_remove_key_columns(self):
        for sql in [
            'DrOp TABLE IF EXISTS public.a, "MixedCase" CASCADE;',
            "DROP SCHEMA archive CASCADE;",
            "DROP OWNED BY app_owner CASCADE;",
            "DROP TYPE public.mood CASCADE;",
            "DROP DOMAIN public.email CASCADE;",
            "DROP EXTENSION citext CASCADE;",
            "DROP FUNCTION public.f(int) CASCADE;",
            "DROP INDEX public.ix CASCADE;",
        ]:
            with self.subTest(sql=sql):
                self.assertEqual(
                    list(check.findings(sql, {})), [(1, "drop"), (1, "key")]
                )

    def test_cascading_column_changes_ignore_key_hints(self):
        keys = {("public", "g"): {"id", "k"}}
        for sql, rule in [
            ("ALTER TABLE ONLY public.g DROP COLUMN a CASCADE", "key"),
            ("ALTER TYPE public.addr DROP ATTRIBUTE zip CASCADE", "key"),
            ("ALTER TYPE public.addr ALTER ATTRIBUTE zip TYPE text CASCADE", "type"),
            ("ALTER TYPE public.addr RENAME ATTRIBUTE zip TO z CASCADE", "key"),
        ]:
            with self.subTest(sql=sql):
                self.assertEqual(list(check.findings(sql, dict(keys))), [(1, rule)])

    def test_restricted_type_attribute_changes_pass(self):
        for sql in [
            "ALTER TYPE public.addr DROP ATTRIBUTE zip",
            "ALTER TYPE public.addr ALTER ATTRIBUTE zip TYPE text RESTRICT",
            "ALTER TYPE public.addr RENAME ATTRIBUTE zip TO z",
            "ALTER TYPE public.addr ADD ATTRIBUTE x int",
        ]:
            with self.subTest(sql=sql):
                self.assertEqual(list(check.findings(sql, {})), [])

    def test_restricted_drops_of_column_dependencies_pass(self):
        for sql in [
            "DROP TYPE public.mood;",
            "DROP DOMAIN public.email RESTRICT;",
            "DROP EXTENSION citext;",
        ]:
            with self.subTest(sql=sql):
                self.assertEqual(list(check.findings(sql, {})), [])

    def test_compatible_changes_and_quoted_text(self):
        sql = """
        -- DROP TABLE t;
        SELECT 'ALTER TABLE t SET UNLOGGED;';
        /* ALTER TABLE ONLY t DROP CONSTRAINT pk; */
        COMMENT ON TABLE t IS $$DROP TABLE t;$$;
        ALTER TABLE t ADD v text, ADD n integer DEFAULT 3;
        ALTER TABLE t ADD CONSTRAINT c CHECK (n >= 0);
        ALTER TABLE t ALTER v SET DEFAULT 'unknown';
        CREATE TABLE other (id int PRIMARY KEY);
        ALTER INDEX ix RENAME TO ix_new;
        ALTER VIEW v RENAME TO newer;
        DROP VIEW old;
        VACUUM (ANALYZE) t;
        """
        self.assertEqual(list(check.findings(sql, {})), [])

    def test_key_columns_are_scoped_to_exact_names(self):
        for ddl, expected in [
            ('"x.y"."T" RENAME COLUMN label TO title', []),
            ('"x.y"."T" DROP COLUMN label', []),
            ('"x.y"."T" DROP COLUMN id', []),
            ('"x.y"."T" DROP COLUMN "ID"', [(1, "key")]),
            ('"x.y"."T" RENAME COLUMN shard TO s', [(1, "key")]),
            ('"x.y".t DROP COLUMN label', [(1, "key")]),
            ('"T" DROP COLUMN label', [(1, "key")]),
            ('x."y.T" DROP COLUMN label', [(1, "key")]),
        ]:
            with self.subTest(ddl=ddl):
                keys = {("x.y", "T"): {"ID", "shard"}}
                self.assertEqual(
                    list(check.findings(f"ALTER TABLE ONLY {ddl}", keys)), expected
                )

    def test_parent_key_hints_do_not_cover_inherited_columns(self):
        for scope in ["public.parent", "public.parent *"]:
            for change in [
                "RENAME COLUMN external_id TO new_id",
                "DROP COLUMN external_id",
            ]:
                with self.subTest(scope=scope, change=change):
                    sql = f"ALTER TABLE {scope} {change};"
                    keys = {("public", "parent"): {"id"}}
                    self.assertEqual(list(check.findings(sql, keys)), [(1, "key")])

    def test_primary_key_exception_keeps_independent_nullability_warnings(self):
        for definition in ["bigint NOT NULL PRIMARY KEY", "bigserial PRIMARY KEY"]:
            with self.subTest(definition=definition):
                sql = f"""-- walshadow: allow key reviewed key addition
ALTER TABLE public.t ADD COLUMN id {definition};"""
                self.assertEqual(list(check.findings(sql, {})), [(2, "nullability")])

    def test_a_reviewed_key_change_invalidates_hints_for_later_statements(self):
        migration = b"""-- walshadow: allow key coordinated rebuild
ALTER TABLE public.a DROP CONSTRAINT old_key, ADD PRIMARY KEY (version);
"""
        status, report = self.run_check(
            migration,
            b"ALTER TABLE ONLY public.a DROP COLUMN version;",
            options=("--key", "public", "a", "id"),
        )
        self.assertEqual(status, 1)
        self.assertIn("1.sql:1: warning [key]", report)
        self.assertNotIn("0.sql", report)

    def test_override_is_local_to_the_rule_and_statement(self):
        sql = """/* π */
-- walshadow: allow key approved change
   ALTER TABLE t DROP CONSTRAINT pk, ADD PRIMARY KEY(id), ALTER id TYPE int;
-- walshadow: allow rename approved cutover
ALTER TABLE t RENAME TO x; DROP TABLE x;
-- walshadow: allow identity,key planned rebuild
ALTER TABLE t REPLICA IDENTITY FULL, DROP CONSTRAINT pk;
"""
        self.assertEqual(list(check.findings(sql, {})), [(3, "type"), (5, "drop")])

    def test_a_marker_outside_a_standalone_comment_cannot_waive_a_warning(self):
        for prefix in [
            "-- walshadow: allow drop   \n",
            "SELECT 1; -- walshadow: allow drop reason\n",
            "-- walshadow: allow drop reason\n\n",
            "/*\n-- walshadow: allow drop reason\n*/ ",
            "SELECT $$\n-- walshadow: allow drop reason$$;\n",
            "-- walshadow: allow drop reason\nSELECT 1;\n",
            "-- walshadow: allow drop reason\n/* preface */ ",
        ]:
            with self.subTest(prefix=prefix):
                self.assertEqual(
                    [rule for _, rule in check.findings(prefix + "DROP TABLE t", {})],
                    ["drop"],
                )

    def run_check(self, *sources, options=()):
        with (
            tempfile.TemporaryDirectory() as directory,
            redirect_stderr(io.StringIO()) as err,
        ):
            paths = []
            for i, source in enumerate(sources):
                path = Path(directory) / f"{i}.sql"
                paths.append(str(path))
                if source is not None:
                    path.write_bytes(source)
            status = check.main([*options, *paths])
            return status, err.getvalue()

    def test_cli_exit_codes_and_no_sql_echo(self):
        self.assertEqual(
            self.run_check(
                b"ALTER TABLE ONLY public.a DROP COLUMN b;",
                options=("--key", "public", "a", "id"),
            ),
            (0, ""),
        )
        status, report = self.run_check(
            b"SELECT 1;", "-- déjà\r\nDROP TABLE canary;".encode()
        )
        self.assertEqual(status, 1)
        self.assertIn("1.sql:2", report)
        self.assertIn("warning [drop]", report)
        self.assertIn("docs/snowflake.md#snowflake-migrations", report)
        self.assertNotIn("canary", report)

    def test_incomplete_checks_take_precedence_and_never_print_sql(self):
        for unreadable in [
            None,
            b"bad-canary",
            b"\xff",
            b"SELECT 1;\x00DROP TABLE canary;",
        ]:
            with self.subTest(input=unreadable):
                status, report = self.run_check(unreadable, b"DROP TABLE canary;")
                self.assertEqual(status, 2)
                self.assertIn("0.sql", report)
                self.assertIn("1.sql:1", report)
                self.assertNotIn("canary", report)
