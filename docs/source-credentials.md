# Source credentials file

In production, keep the source PostgreSQL username and password in a file.
walshadow reads it for every new connection. Rotating the file needs no reload
or restart and leaves the replication feed open.

Keep `WALSHADOW_PG_URL` and `[source] password` for development. The URL is
visible in the process environment and can appear in the pod spec. Changing it
requires a restart. To change `[source] password`, reload the config or use
`ctl apply`. Either way, walshadow swaps the replication feed.

## Configure

Name the file in `[source]`, and leave `user` and `password` out:

```toml
[source]
host = "source.internal"
dbname = "app"
sslmode = "verify-full"
slot = "walshadow"
credentials_file = "/run/secrets/walshadow/source.json"
```

The file is a JSON object with `username` and `password`:

```json
{"username": "walshadow_repl", "password": "..."}
```

That is the shape AWS Secrets Manager stores database secrets in, so External
Secrets can project the secret into the pod unchanged. Other keys, such as
`engine`, `host` or `port`, are ignored: the endpoint comes from `[source]`.

On Kubernetes, mount the secret as a volume under `/run/secrets/walshadow/`, the
directory the Snowflake keys use. Never mount it with `subPath`: a `subPath`
mount never receives updates. The file can't be a config fragment either,
because walshadow writes its own fragments into `<config>.d/`, so that
directory can't be a read-only Secret volume.

## Rotate

walshadow reads the file every time it opens a source connection: the
replication stream and its SQL sidecar, BASE_BACKUP, COPY initial loads,
pre-flight checks and `ctl` catalog queries. To rotate:

1. Make the new login valid on the source. With two roles that take turns, as
   on PlanetScale, this is the role not in use.
2. Replace the file whole, as a Secret volume update does. Every connection
   opened after that uses the new username and password.
3. Keep the old login valid until the connections opened with it close. A
   connection already open, such as the replication stream, keeps the login it
   started with. Terminate it on the source to make walshadow reconnect with the
   new login.

Check `source_replication_role` in `walshadow-stream ctl status` or
`walshadow_source_replication_role_info{role="…"}` after reconnect. Both
show the last role the replication feed accepted. A failed dial or a new SQL
sidecar leaves that value unchanged. Check `walshadow_source_mode` in metrics for
connection health.

A change to the file's contents is not a `[source]` change, so it never swaps
the replication feed. Pointing `credentials_file` at another file is a
`[source]` change.

## Rules

- A config that sets `credentials_file` together with `user`, `password` or
  a fixed `replica_user` is refused, from any config file, fragment, `ctl apply` or
  `ctl source`.
- `credentials_file` replaces a user or password from command-line flags or
  `WALSHADOW_PG_URL`.
- The standby endpoint (`replica_host`) authenticates with the same file, since
  a physical standby replays the primary's roles and passwords. For PlanetScale
  set `replica_user = "|replica"` and store the bare username in the file.
  Each standby connection appends the suffix after reading the current login.
  Primary connections use the bare username.
- walshadow logs the active replication role at INFO on first use and change.
  It never logs the password. A missing or malformed file fails the connection.
  Login errors name the file and include the PostgreSQL error code when available.
- `ctl show` prints the path, never the contents.
- Config log lines that name the source user show `credentials_file:<path>` or
  `replica_credentials_file:<path>`.
