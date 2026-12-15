# Health probes and `/status`

The port that `--metrics-bind` opens serves the Prometheus scrape at
`/metrics`, and also answers liveness and readiness probes, such as
Kubernetes `httpGet` probes. With `--metrics-status` it also serves the
daemon's status as JSON.

| Path | 200 when | Otherwise |
|---|---|---|
| `/metrics` | always: the OpenMetrics scrape | |
| `/healthz` | the daemon's runtime answers requests | no answer |
| `/readyz` | bootstrap is done, the pump is streaming, and the managed shadow postmaster is up | 503, with the first unmet condition in the body |
| `/status` | `--metrics-status` is set: what `ctl status` prints, as JSON | 404 |

Every other path answers 404, and methods other than `GET` and `HEAD` answer
405. The port has no authentication.

## Liveness

Use `/healthz` for liveness. It stays 200 through a long bootstrap, an
initial load, a paused pump, a source reconnect and a destination outage. A
restart fixes none of those, and a restart during bootstrap starts it over.
A TCP check is weaker: the kernel completes the handshake even when the
process has stopped answering.

## Readiness

Use `/readyz` for readiness and for rollout status. It is 503 until
bootstrap finishes, which can take hours on a large source, so don't make a
deploy wait on it with a short timeout.

While the pump streams, the daemon probes the shadow postmaster every 2
seconds, the pace of the supervisor that restarts it. `/readyz` drops to 503
on the first probe that finds no postmaster. It returns to 200 after two
probes in a row find one, because a start whose postmaster dies during
startup runs for a moment, and a single probe can land then.

A destination outage, a paused pump or an unreachable source leaves it 200.
Alert on those from metrics instead.

## Status as JSON

With `--metrics-status`, `GET /status` serves the same document as
`ctl status`, as JSON, for tools that cannot reach the control socket.
`source_system_id` stays a string, as in `ctl status`, so no JSON reader
rounds it.

It is off by default: the metrics port has no authentication, and status
names databases, tables and destinations. It needs `--metrics-bind` and
`--config`.
