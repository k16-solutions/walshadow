# Keeping fork code out of upstream's files

This repository is k16-solutions' fork of
[ClickHouse/walshadow](https://github.com/ClickHouse/walshadow). We merge
upstream's `main` regularly (see [docs/branching.md](docs/branching.md)). Every
line we change in a file upstream also changes is a merge conflict waiting to
happen, so fork code lives in files upstream never touches. Upstream's files
carry only short hooks that call into that code.

## The fork's features

Each feature the fork adds has one directory under `src/` holding all of its
code:

| Feature | Directory | What it holds |
|---------|-----------|---------------|
| Snowflake destination | `src/snowflake/` | Delivery, staging, durable state, recovery, destination selection (`snowflake::config`); the Snowflake branches of the tail, planner, WAL replay, DDL, COPY loads, pending visibility, snapshot generations and greenfield bootstrap |
| Tenants | `src/tenant/` | The tenant registry, the WAL router (`tenant::router`), the `ctl tenant` handlers (`tenant::ctl`) and the config checks behind them (`tenant::check`), the stream binary's tenant half; tenant activation, reserved destinations and `tenant=` metrics |
| Standby reads | `src/standby/` | Bulk loads read from a standby (`[source] replica_host`): the backup window's WAL leg and standby COPY reads |
| Source credentials file | `src/source_credentials/` | `[source] credentials_file`: reading the source login at each connect, the `[source]` rules for it and the CLI login yielding to it (see [below](#how-the-source-login-reaches-a-connection)) |

Two pieces in `src/tenant/` apply to every opt-in, not only to tenants:
deferred opt-in backfills and the `[bootstrap] copy_concurrency` cap. They came
with tenant activation, which opts in hundreds of tables at once, so they live
with it.

## Who owns which file

Fork-owned files are ours. Edit them freely; upstream has no copy of them.

| Path | What it holds |
|------|---------------|
| `src/snowflake/**`, `src/tenant/**`, `src/standby/**`, `src/source_credentials/**` | The fork's features (see [above](#the-forks-features)) |
| `tests/snowflake_*.rs`, `tests/tenant_*.rs`, `tests/standby_*.rs`, `tests/source_credentials_*.rs` | Fork integration tests |
| `tests/container_entrypoint.rs` | Tests of the fork's `docker/entrypoint.sh` options |
| `bench/src/snowflake.rs`, `bench/src/qualification.rs`, `bench/src/bin/snowflake_qualify.rs` | Snowflake benchmarks |
| `charts/walshadow/**`, `.github/workflows/chart.yml` | Helm chart |
| `.github/dependabot.yml` | Digest and SHA bumps for the image's base images and builder workflow |
| `config/snowflake.toml`, `docs/snowflake.md`, `docs/tenants.md`, `docs/source-credentials.md`, `docs/branching.md`, `plans/snowflake*.md`, `FORK.md` | Fork config examples and docs |

Every other file is upstream-owned. Change it only to add a hook, and keep the
hook as small as you can.

## Inside a feature directory

```
src/<feature>/                 crate::<feature>: the feature's own modules
src/<feature>/ext/<path>.rs    extends the upstream module at src/<path>.rs
src/<feature>/bin/<bin>/*.rs   the feature's own modules of a binary
```

- **`src/<feature>/` itself** is an ordinary module, declared in `src/lib.rs`
  under the `k16 fork` comment. Code that needs no private access to an
  upstream module goes here.
- **`ext/`** holds code that does need that access (see
  [below](#ext-extending-an-upstream-module)). Its files are not part of
  `crate::<feature>`.
- **`bin/`** holds a binary's modules that belong to the feature. The binary's
  `main.rs` declares each one with `#[path]`, as `src/bin/stream/main.rs` does
  with `src/tenant/bin/stream/tenant.rs`.

A feature with no modules of its own, like `standby`, has only `ext/`.

To add a feature, create `src/<feature>/`, add `pub mod <feature>;` to the
`k16 fork` block in `src/lib.rs` if it has modules of its own, and list it in
the tables above.

## `ext/`: extending an upstream module

A file under `src/<feature>/ext/` mirrors the upstream module it extends. For
example, `src/snowflake/ext/emit/ch_ddl.rs` extends `src/emit/ch_ddl.rs`. The
upstream file declares it as a child module named after the feature, in one
place, at the end of the file:

```rust
// k16 fork: Snowflake DDL and tenant destination scopes (see FORK.md)
#[path = "../snowflake/ext/emit/ch_ddl.rs"]
mod snowflake;
#[path = "../tenant/ext/emit/ch_ddl.rs"]
mod tenant;
```

`#[path]` is relative to the declaring file's directory. When two features
extend the same module, each gets its own child, declared together. Because the
fork file is a child module, it can use the parent's private items. It starts
with `use super::*;` and can hold:

- **Inherent methods**: `impl DdlApplicator { ... }` works from the child and can
  read private fields. A method the parent calls needs `pub(super)`; a method
  that was already `pub` stays `pub`. `pub(super)` also reaches the other
  features' children of the same module: `tenant::copy_in_slot` calls the
  standby retry in `copy_backfill`'s `standby` child.
- **Free functions and types**: the parent calls them as
  `snowflake::name(...)`. When code outside the module used the old path,
  re-export the item with `pub use snowflake::Name;` next to the `mod`
  line.
- **Unit tests**: put them in the child's own `#[cfg(test)] mod tests`. Shared
  relation fixtures are in `crate::snowflake::test_support`, because upstream
  test modules keep theirs private. If a test needs an upstream test module's
  private fixtures, `include!` it from inside that module, as `src/config.rs`
  does with `src/<feature>/ext/config/tests.rs`. rustfmt skips included files,
  so run `rustfmt --edition 2024` on those by hand.

## Writing hooks

- **One call per branch point.** Write
  `if let Some(tail) = snowflake::snowflake_tail(...) { return Ok(tail); }`,
  not the whole Snowflake branch inline.
- **Run the hook's condition inside the fork file.** A hook that checks
  `emitter.snowflake` from the fork file runs on every path, so the fork file
  gets line coverage even in CI without Snowflake. Upstream requires 100% line
  coverage; this fork caps missed lines instead (`MAX_MISSED_LINES` in
  `ci.yml`), and untested fork code spends that budget.
- **Don't add positional parameters to upstream functions.** A new `bool`
  argument means editing every upstream call site and test, now and after every
  sync. For example, the fork's `neutral_values` argument to
  `emit::pipeline::bootstrap::drain` touched 18 test calls until the
  2026-11-30 sync dropped it. Add a new fork function instead, or carry the
  setting in a struct the function already takes.
- **Don't change upstream signatures.** Making `MappingHandle::publish` and
  `mutate` `async` added `.await` to upstream code and tests that upstream keeps
  editing.
- **Don't fix upstream bugs locally.** Fix them upstream and merge, or
  cherry-pick upstream's exact commit. Our own Rust 1.100 fix, `f05f956`, did
  the same job as upstream's `6ab7b59` in different words. That one duplicate
  makes 13 test files conflict on the next sync.
- **New struct fields on upstream types** are a hook too. Put them at the end of
  the struct. Where it reads cleanly, group several in one fork-owned struct.
- **Keep `ci/module_cycles.awk` passing.** Upstream's lint rejects cycles
  between `src/` files, and fork files count. A file depends on what it names
  through a path, not on methods it calls. So a low-layer upstream type that
  carries a fork object can't name the object's type:
  `EmitterConfig.snowflake` holds the runtime as `snowflake::slot::RuntimeSlot`,
  typed by an `impl` in `snowflake::runtime`. An upstream file that calls fork
  code built on it calls methods: `ops::control` runs the tenant verbs as
  `SharedCtx` methods that `tenant::ctl` defines.

## Integration tests

Add fork tests in new `tests/<feature>_<topic>.rs` files, not at the end of an
upstream test file. Upstream appends tests there too, so both sides edit the
same lines. Copy the few fixtures you need (`make_cluster`, `StopOnDrop`, …).
Duplicated fixtures cost less than a conflict on every sync.

## Resolving a conflict on a hook

Hooks are short on purpose, so most conflicts on them are "upstream changed the
lines around our call". Take upstream's version of the surrounding code and
re-add the hook. When upstream appends something at the end of a file and
that clashes with the `mod <feature>;` declarations, keep both.

## Known hot spots

Moving code doesn't fix these. Each needs a design change:

- **`src/bin/stream/session.rs`**: tenants replaced upstream's per-database
  setup with `tenant::SessionShared` and code in
  `src/tenant/bin/stream/tenant.rs`. Every upstream change to that setup must
  be ported there by hand. It is the largest conflict in every sync. Fix it by
  building tenants on upstream's setup functions instead of copies of them, or
  by upstreaming the tenant layer.
- **Snowflake branches inside upstream logic** (`reorder.rs`, `opt_in.rs`,
  `copy_backfill.rs`, `wal_replay.rs`): a few lines each, but they sit inside
  code upstream rewrites often.
- **Snowflake's hooks on the insert pipeline** (`BatcherMsg::Pending`,
  `PendingRows`' `commit_lsn`, `Outbox`'s `snowflake` flag,
  `Planner::keep_resident` and `PlanWriter`'s `resident_only`,
  `RowPolicy::keeps_deletes`): see [How Snowflake reads rows](#how-snowflake-reads-rows).
  Upstream reshapes planning and encoding often; check these first when a
  sync touches `plan_spool.rs`, `planner.rs`, `encode.rs` or `batcher.rs`.

## How Snowflake reads rows

Upstream carries rows as PostgreSQL bytes (`decode::datum::DatumRef`) until
the ClickHouse encoder writes them into column chunks. Snowflake reads the
same bytes before any ClickHouse encoding, so its values never depend on the
ClickHouse type mapping:

| Rows | Path to the Snowflake tail |
|------|----------------------------|
| Live WAL | The planner keeps a Snowflake plan's records resident, up to the memory budget's admission share, and fails past it (`Planner::keep_resident`; a spilled plan would hold column chunks). `reorder`'s outbox ships deferred segments as `BatcherMsg::Pending` instead of an encode job, stamped with their commit LSN |
| Backup-window WAL replay | `wal_replay`'s `snowflake` child stages whole records with their resolved TOAST values, also as `BatcherMsg::Pending` |
| Bootstrap, backup page walk | Upstream's `BatcherMsg::Load` slabs |
| COPY initial loads | `copy_backfill`'s `snowflake` child converts its own COPY stream |
| Pending visibility | `visibility_pending`'s `snowflake` child captures rows to RocksDB |

`src/snowflake/changes.rs` turns either input into tuple images, and
`src/snowflake/types.rs` reads each `DatumRef` into a `SnowflakeValue`. Types
without a local reader, plus `money` and `pg_lsn`, render through the shadow's
typoutput (`Oracle::render_text_cells`, the pgext's `render_text` op).
Snowflake routes keep every DELETE (`RowPolicy::keeps_deletes`), even where a
table's rules drop the delete marker. Ack counts follow the planner's: one row per image, a moved key's delete marker
included, so a Snowflake key change still writes its tombstone and new row
against the seq's planned total.

## How the source login reaches a connection

`[source] credentials_file` names a JSON file with `username` and `password`
that every new source connection reads again, so a rotated secret needs no
restart ([source credentials file](docs/source-credentials.md)). Upstream
passes the source endpoint around as wal-rus's `PgConfig`, which has no field
for a file, so the login travels in `PgConfig.user` instead of changing
upstream signatures:

- `SourceConn::to_pg_config` writes `credentials_file:<path>` as the user and
  no password (`source_credentials::file_login`). Copies of that config, cached for
  hours in the feed, the backfiller or a bootstrap, hold only the path.
- The three connect primitives call `source_credentials::resolve` just before
  they dial, which reads the file and swaps in its login:
  `SourceFeed::connect`, `source_feed::open_sql_client` and
  `DirectSource`'s BASE_BACKUP. Every other source connection goes through
  one of them.
- `[source]` refuses a `user` or `replica_user` starting with
  `credentials_file:`, so only `credentials_file` makes one.

When a sync adds a source connection that bypasses those three, call
`source_credentials::resolve` on its config first. A missed one fails closed:
PostgreSQL rejects the login as role `credentials_file:<path>`, naming the
path and nothing secret.
