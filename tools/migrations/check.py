import argparse
import re
import sys
from collections import defaultdict
from pathlib import Path

from pglast import Error, ast, parse_sql, scan
from pglast.enums import AlterTableType as Alter
from pglast.enums import ConstrType as Constraint
from pglast.enums import DropBehavior
from pglast.enums import ObjectType as Object

GUIDE = "https://github.com/k16-solutions/walshadow/blob/main/docs/snowflake.md#snowflake-migrations"
MESSAGES = {
    "key": "Verify the primary key and its columns. Rebuild for a key change.",
    "identity": "Verify the replica identity and plan a new baseline if it changes.",
    "type": "Rebuild before readers use the changed column type.",
    "nullability": "Rebuild for a nullability change or a new required column.",
    "rename": "Check the new table mapping and coordinate the view rename with readers.",
    "schema": "Review routing and plan a rebuild before moving the schema.",
    "unlogged": "Keep the table logged. Unlogged changes cannot replicate.",
    "drop": "Check the drop policy and move readers off retained views.",
    "truncate": "Coordinate the generation switch and verify downstream refreshes.",
    "procedural": "Review the anonymous block for DDL that static checks cannot inspect.",
}
CHANGES = {
    Alter.AT_AlterColumnType: "type",
    Alter.AT_SetNotNull: "nullability",
    Alter.AT_DropNotNull: "nullability",
    Alter.AT_DropConstraint: "key",
    Alter.AT_ReplicaIdentity: "identity",
    Alter.AT_SetUnLogged: "unlogged",
}
ALLOW = re.compile(r"-- walshadow: allow ([a-z-]+(?:,[a-z-]+)*) \S.*\n[ \t]*")


def added_column_risks(column):
    constraints = {c.contype for c in column.constraints or ()}
    if Constraint.CONSTR_PRIMARY in constraints:
        yield "key"
    if constraints & {Constraint.CONSTR_NOTNULL, Constraint.CONSTR_IDENTITY}:
        yield "nullability"
    names = column.typeName.names
    if len(names) == 1 and names[0].sval in {
        "smallserial",
        "serial",
        "bigserial",
        "serial2",
        "serial4",
        "serial8",
    }:
        yield "nullability"


def cascade_risks(stmt):
    if isinstance(stmt, ast.AlterTableStmt):
        for cmd in stmt.cmds:
            if cmd.behavior == DropBehavior.DROP_CASCADE:
                yield "type" if cmd.subtype == Alter.AT_AlterColumnType else "key"
    elif (
        isinstance(stmt, ast.RenameStmt) and stmt.behavior == DropBehavior.DROP_CASCADE
    ):
        yield "key"


def risks(stmt, keys):
    yield from cascade_risks(stmt)
    if isinstance(stmt, ast.AlterTableStmt) and stmt.objtype == Object.OBJECT_TABLE:
        for cmd in stmt.cmds:
            kind = cmd.subtype
            if kind in CHANGES:
                yield CHANGES[kind]
            elif kind == Alter.AT_DropColumn and (not keys or cmd.name in keys):
                yield "key"
            elif kind == Alter.AT_AddConstraint:
                if cmd.def_.contype == Constraint.CONSTR_PRIMARY:
                    yield "key"
                elif cmd.def_.contype == Constraint.CONSTR_NOTNULL:
                    yield "nullability"
            elif kind == Alter.AT_AddColumn:
                yield from added_column_risks(cmd.def_)
    elif isinstance(stmt, ast.RenameStmt):
        if stmt.renameType == Object.OBJECT_TABLE:
            yield "rename"
        elif stmt.renameType == Object.OBJECT_SCHEMA:
            yield "schema"
        elif (
            stmt.renameType == Object.OBJECT_COLUMN
            and stmt.relationType == Object.OBJECT_TABLE
            and (not keys or stmt.subname in keys)
        ):
            yield "key"
    elif (
        isinstance(stmt, ast.AlterObjectSchemaStmt)
        and stmt.objectType == Object.OBJECT_TABLE
    ):
        yield "schema"
    elif isinstance(stmt, (ast.DropOwnedStmt, ast.DropStmt)) and (
        stmt.behavior == DropBehavior.DROP_CASCADE
    ):
        yield from ("drop", "key")
    elif isinstance(stmt, ast.DropOwnedStmt):
        yield "drop"
    elif isinstance(stmt, ast.DropStmt):
        if stmt.removeType in {Object.OBJECT_TABLE, Object.OBJECT_SCHEMA}:
            yield "drop"
        elif stmt.removeType == Object.OBJECT_INDEX:
            yield "identity"
    elif (isinstance(stmt, ast.CreateStmt) and stmt.relation.relpersistence == "u") or (
        isinstance(stmt, ast.CreateTableAsStmt) and stmt.into.rel.relpersistence == "u"
    ):
        yield "unlogged"
    elif isinstance(stmt, ast.SelectStmt):
        while stmt.larg:
            stmt = stmt.larg
        if stmt.intoClause and stmt.intoClause.rel.relpersistence == "u":
            yield "unlogged"
    elif isinstance(stmt, ast.TruncateStmt):
        yield "truncate"
    elif isinstance(stmt, ast.DoStmt):
        yield "procedural"


def findings(sql, keys):
    if "\x00" in sql:
        raise ValueError("NUL in SQL")
    statements = parse_sql(sql)
    approvals = {}
    for token in scan(sql):
        if token.name != "SQL_COMMENT":
            continue
        start = sql.rfind("\n", 0, token.start) + 1
        if sql[start : token.start].strip():
            continue
        if match := ALLOW.match(sql, token.start):
            approvals[match.end()] = match[1].split(",")
    for raw in statements:
        relation = getattr(raw.stmt, "relation", None)
        columns = (
            keys.get((relation.schemaname, relation.relname))
            if isinstance(relation, ast.RangeVar) and not relation.inh
            else None
        )
        reasons = set(risks(raw.stmt, columns))
        if reasons & {"key", "identity", "drop", "schema", "rename", "procedural"}:
            keys.clear()
        reasons.difference_update(approvals.get(raw.stmt_location, ()))
        for rule in sorted(reasons):
            yield sql.count("\n", 0, raw.stmt_location) + 1, rule


def main(argv=None):
    parser = argparse.ArgumentParser(
        description="Check PostgreSQL migrations for Snowflake replication risks."
    )
    parser.add_argument(
        "--key",
        nargs=3,
        action="append",
        default=[],
        metavar=("SCHEMA", "TABLE", "COLUMN"),
        help="repeat for every key column to allow non-key drops and renames in ALTER TABLE ONLY",
    )
    parser.add_argument("files", nargs="+", type=Path)
    args = parser.parse_args(argv)
    keys = defaultdict(set)
    for schema, table, column in args.key:
        keys[schema, table].add(column)
    status = 0
    for path in args.files:
        try:
            for line, rule in findings(path.read_text(encoding="utf-8"), keys):
                print(
                    f"{path}:{line}: warning [{rule}] {MESSAGES[rule]}", file=sys.stderr
                )
                status = max(status, 1)
        except (OSError, ValueError, Error):
            print(
                f"{path}: cannot read or parse migration as UTF-8 PostgreSQL syntax",
                file=sys.stderr,
            )
            status = 2
    if status:
        print(GUIDE, file=sys.stderr)
    return status


if __name__ == "__main__":
    sys.exit(main())
