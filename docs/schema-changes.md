# Handle schema changes

## Snowflake migrations

Before changing a replicated PostgreSQL table, check the selected schema,
table, key and downstream readers. Wait for initial loads and pending
visibility checks to finish. Share the proposed DDL privately with the
replication owner. Check the [view contract](snowflake.md#read-replicated-views)
for the effect on readers.

### Safe for replication

- Add a nullable column with no default or a supported constant default.
  Test how existing rows project the default. A default that requires
  PostgreSQL text rendering can block the change.
- Rename or drop a non-key column after readers stop using the old name.
  Use explicit column lists. Check streams after the view changes.
- Create an ordinary secondary index that does not supply replica identity.

### Coordinate before applying

- For a table rename, check selection rules and reserve an unused target
  name in the same destination schema. Update reader queries. Snowflake
  renames the view and replaces its projection separately, so readers can
  briefly see the new name with the old columns.
- For `TRUNCATE`, agree when readers should see an empty generation and
  how to verify later inserts. A source `DROP TABLE` retains a stale view
  by default. The explicit drop policy removes the view. Move readers first.
- Schedule rewrites such as `VACUUM FULL` and `CLUSTER` with the source
  owner. They preserve rows. Budget for locks, WAL and catch-up time.
- Check the effective key before changing `REPLICA IDENTITY`, dropping
  a constraint or dropping a unique index. Verify routing before a schema
  move. Keep replicated tables logged. `SET UNLOGGED` stops WAL coverage.

### Plan a new baseline

- Rebuild for a changed key, including a key column rename or removal,
  a column type or nullability change, or a new `NOT NULL` column even
  with a default.
- Rebuild for a move across destination schemas, reuse of a prior rename
  target, or a gap in WAL coverage. Restore logged storage first.
- Send the replication owner the tenant, source relation, old and new
  definitions, proposed window, reader dependencies and rollback plan.
  Follow [reinitialization](operations.md#reinitialize-after-an-incompatible-table-change).
  Treat the prior view as stale until the owner verifies the replacement,
  grants and subsequent writes and authorizes cutover.

### Check migration SQL in CI

Use Python 3.12 and a pinned checkout of this repository at `$WALSHADOW`.
Pass the changed UTF-8 SQL files as separate arguments.

```bash
python3 -m pip install --only-binary :all: -r "$WALSHADOW/tools/migrations/requirements.txt"
python3 "$WALSHADOW/tools/migrations/check.py" -- migrations/012_orders.sql
```

The checker parses top-level PostgreSQL 18 SQL offline. It treats every
table in the input as replicated. It cannot inspect stored code or dynamic
SQL. Review those separately. It warns on anonymous blocks and possible
key changes, including constraint and index drops. Review `DROP OWNED`
like a table drop.

For `ALTER TABLE ONLY` on a qualified table, repeat `--key public orders id`
before `--` for every primary and replica identity column. Use exact catalog
names without SQL quotes. These hints allow non-key column drops and
renames. Recursive changes still warn because a child may use a different
key. The checker discards all hints after a possible key, identity or
routing change, a drop or an anonymous block, even with an exception.

Exit 0 means no outstanding warnings. Exit 1 requires review. Exit 2 means
the check could not finish. For a planned change, put the reviewed rule
and reason on the line immediately before the statement. The exception
covers only that statement and the named rule. Separate multiple rule
names with commas.

```sql
-- walshadow: allow rename Readers switch during the agreed maintenance window
ALTER TABLE public.orders RENAME TO purchases;
```

## Behavior matrix

The remaining sections cover ClickHouse. walshadow orders ClickHouse
schema changes after earlier rows and before later rows.

| PostgreSQL change | ClickHouse behavior |
|---|---|
| `CREATE TABLE` | creates destination when table matches active scope |
| `ADD COLUMN` | adds mapped column automatically |
| `ADD COLUMN ... DEFAULT ...` | adds column and carries supported default |
| `RENAME COLUMN` | renames destination column unless config pins another target name |
| `DROP COLUMN` | drops mapped destination column, including one with a configured target name |
| `ALTER COLUMN ... TYPE` | updates destination type unless config states one; `USING` is eventually consistent |
| `DROP NOT NULL` | makes automatically derived destination type `Nullable` |
| `SET NOT NULL` | preserves existing destination `Nullable` type |
| `TRUNCATE` | clears destination rows in source order unless `truncate_strategy` keeps them |
| `TRUNCATE` of a partition | removes that partition's rows from root's destination unless `truncate_strategy` keeps them |
| `DROP TABLE` | retains, warns, or drops destination based on policy |
| `DROP TABLE` of a partition | retains or removes that partition's rows based on `drop_table_strategy` |
| `ATTACH PARTITION` | loads attached table's rows into root's destination |
| `DETACH PARTITION` | retains or removes partition's rows based on `detach_strategy`; detached table then replicates on its own |
| `VACUUM FULL`, `CLUSTER`, rewriting `ALTER` | continues with rewritten source relation |

Table renames, schema moves, replica-identity changes, and switching to unlogged
storage are not automatically reconciled with destination routing and keys
Coordinate these changes with an explicit destination and mapping migration
None are rejected. Rows written after a table rename or schema move are
discarded unless a mapping already names new relation

Rewriting type changes log every live row with its new value. These rows
supersede stored versions through `_lsn` deduplication. Until they arrive,
values reflect what ClickHouse `MODIFY COLUMN` casts to. Conversions without
cast drop and re-add destination column, eventually filled as rows arrive

ClickHouse can reject key column type changes, including changes to replica
identity columns used in destination sort keys. It also refuses to drop or
rename sort key columns. With `REPLICA IDENTITY FULL` and no primary key, this
applies to every column used for sorting. Rejection stops replication
before column renames, additions, and drops from that schema event. Earlier
retypes from same event may already have succeeded

## Configure source table drops

Destination retention is default

```toml
[ch]
drop_table_strategy = "retain"
```

Accepted values:

- `retain`, keep destination silently
- `warn`, keep destination and emit warning
- `drop`, remove destination with `DROP TABLE IF EXISTS`

Override per source schema:

```toml
[namespace.staging]
drop_table_strategy = "drop"
```

Choose `drop` only when source owns destination lifecycle. ClickHouse
dependencies and downstream consumers remain operator responsibility

## Keep ClickHouse rows after `TRUNCATE`

By default, a source `TRUNCATE` clears rows from its destination and any tee tables

```toml
[ch]
truncate_strategy = "drop"
```

Set `truncate_strategy` to `retain` to keep existing rows, or `warn` to keep
them and log a warning. This also applies to partition truncates. With
`ReplacingMergeTree`, new rows with matching keys still replace rows you keep

## Configure partition changes

A partition routed to its root has no separate destination. Its schema
changes apply to root's destination. `ALTER TABLE` on root updates that
destination once

walshadow uses `_leaf_oid` to find a partition's rows and source position to
limit removal to earlier rows. With default `ReplacingMergeTree`, it inserts
delete markers at removal position. Other MergeTree engines and tees use a
lightweight `DELETE`. If `leaf` is disabled, replication stops when a
partition `TRUNCATE`, detach, or drop needs to remove rows

By default, `DETACH PARTITION` keeps existing rows in root's destination:

```toml
[ch]
detach_strategy = "retain"
```

Accepted values match `drop_table_strategy`. Use `drop` to remove detached
partition's rows, or `warn` to keep them and log a warning. Dropping a
partition follows `drop_table_strategy`; `drop` removes its rows and keeps
root's destination. Configure either policy in root's namespace:

```toml
[namespace.archive]
detach_strategy = "drop"
```

A detached table becomes an independent table. With `replicate_all`, it gets
its own destination for changes after `DETACH`

`ATTACH PARTITION` loads attached table's existing rows with `COPY` at source
position of attach, unless root sets `initial_load = "none"`. Any destination
it had before attaching remains but receives no further writes

Attaching a partitioned table under another root leaves its existing
partitions routed to previous root until their next schema change

## Migrate a rejected key type change

When ClickHouse rejects a key type change, coordinate manual migration:

1. Pause walshadow
2. Wait until `drain` and `emitter_ack` converge in `ctl status`
3. Alter or replace ClickHouse destination column
4. Add matching column type override when automatic mapping differs
5. Resume walshadow

```bash
walshadow-stream ctl pause
walshadow-stream ctl status
walshadow-stream ctl resume
```

Use staging table and swap when ClickHouse cannot alter existing type safely

## Pinned projections

Name-based column rules preserve automatic evolution. `attnum` rules pin full
projection, so newly added source columns stay excluded until config changes

Prefer name-based rules unless stable fixed projection is required
