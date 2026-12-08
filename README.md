# fleetpulse

Telemetry and health monitoring for a fleet of mobile robots, built as Python
**gRPC** microservices on **Kafka** and **Kubernetes**.

Robots stream health samples (battery, motor temperature, fault codes, pose) over
a long-lived bidirectional gRPC stream. A rule engine watches the stream, raises
alerts, and sends **directives** back down to the robot on the same stream (return
to dock, reduce speed, safe stop, resume). Critical alerts become maintenance
**work orders** that technicians close through a gRPC API.

![fleetpulse dashboard: live floor map, robot health, alerts and work orders](docs/dashboard.png)

```
            bidi gRPC stream                         Kafka (6 partitions, key = robot_id)
 ┌────────┐  samples ▲ / directives ▼  ┌─────────┐  fleet.telemetry   ┌──────────────┐
 │ robots │ ◀────────────────────────▶ │ ingest  │ ─────────────────▶ │ monitor (x2) │
 │  (sim) │                            │  (x2)   │                    │ rule engine  │
 └────────┘                            └────▲────┘                    └──┬────────┬──┘
                                            │ fleet.directives           │        │
                                            └────────────────────────────┘        │ fleet.alerts
                                                                                  ▼
 ┌──────────────┐  gRPC: ListAlerts, WatchAlerts (stream),   ┌──────────────────────────┐
 │ technician / │ ─────────────────────────────────────────▶ │ maintenance (x2)         │
 │ dashboard    │  ListWorkOrders, CloseWorkOrder            │ view rebuilt from Kafka  │
 └──────────────┘                                            └────────────┬─────────────┘
                                                                          │ fleet.workorders
                                                                          ▼ (technician actions)
```

## Services

| Service | Port | Role | Scaling model |
|---|---|---|---|
| `ingest` | 50061 | Gateway for robots. `StreamTelemetry` is bidirectional: samples go to `fleet.telemetry`, and directives from `fleet.directives` come back to the robot. | **Stateless.** Every replica reads every directive and forwards only those for robots connected to it. |
| `monitor` | 50062 (health only) | Rule engine over telemetry. Publishes alerts and directives. | **Partitioned.** Consumer group keyed by robot, so each robot's samples are evaluated in order by exactly one replica. Up to 6 replicas. |
| `maintenance` | 50063 | Alerts and work orders: `ListAlerts`, `WatchAlerts` (server stream), `ListWorkOrders`, `CloseWorkOrder`. | **Replicated view.** Each replica replays `fleet.alerts` and `fleet.workorders` from the start and stays unready until caught up. |
| `dashboard` | 8080 (HTTP) | Live web view: floor map, robot health, event feed, work orders with a Close button. Browsers can't speak gRPC or Kafka, so it bridges both: Kafka → Server-Sent Events, and HTTP → gRPC calls to maintenance. | Stateless; reads Kafka with broadcast consumers. |
| `tools.robots` | – | Robot simulator with real-ish behavior: battery drain and charging, motor heating, faults, a network dropout. Robots obey directives. | – |
| `tools.watch_alerts` | – | Live alert feed using the `WatchAlerts` stream. | – |

### Health rules ([`monitor/rules.py`](src/fleetpulse/monitor/rules.py))

| Rule | Fires when | Resolves when | Directive (fire / resolve) |
|---|---|---|---|
| `battery_low` (warning) | battery < 20 % | battery ≥ 35 % | RETURN_TO_DOCK / – |
| `motor_overheat` (critical) | > 85 °C for 3 samples in a row | < 70 °C | REDUCE_SPEED / RESUME |
| `fault_active` (critical) | any fault code reported | fault list empty | SAFE_STOP / RESUME |
| `heartbeat_lost` (critical) | no sample for 10 s | next sample | – / – |

Each rule fires once and resolves once. Resolve thresholds differ from fire
thresholds (hysteresis), so a value hovering near a limit doesn't flap.

The single contract file, [`proto/fleetpulse/v1/fleet.proto`](proto/fleetpulse/v1/fleet.proto),
defines both the gRPC services and the Kafka payloads, so every message on every
path is typed protobuf.

## Run it with Docker Compose

The quickest way to see everything is one command:

```bash
make demo      # clean stack + dashboard at http://localhost:8080 + 5 robots for 5 minutes
make demo-reset
```

A 5-minute presenter script lives in [DEMO.md](DEMO.md). To run the pieces separately:

```bash
make up        # kafka + ingest + monitor + maintenance
make watch     # (terminal 2) live alerts via gRPC server streaming
make robots    # (terminal 3) 5 simulated robots for 5 minutes
make logs
make down
```

What you'll see: each robot patrols its own lane and has one job in the story, and the incidents
are staggered so you can follow them one at a time:

| Robot | Role | Around | What happens |
|---|---|---|---|
| AMR-004 | low battery | 0:20 | `battery_low` → `RETURN_TO_DOCK`; drives to its charger, charges, heads back out |
| AMR-002 | weak motor | 0:30 | `motor_overheat` → `REDUCE_SPEED`, cools, `RESUME`, and repeats (bumping its work order) |
| AMR-003 | flaky | 0:45 | `fault_active` → `SAFE_STOP`; `RESUME` once the fault clears |
| AMR-001 | network dropout | 1:10 | 15 s of silence → `heartbeat_lost`, resolved when telemetry resumes |
| AMR-005 | healthy | – | the baseline |

`make demo ROBOTS=10` adds more; roles repeat every five robots.

Use the API with [grpcurl](https://github.com/fullstorydev/grpcurl) (server reflection is on):

```bash
grpcurl -plaintext localhost:50063 list
grpcurl -plaintext -d '{"firing_only": true}' localhost:50063 fleetpulse.v1.MaintenanceService/ListAlerts
grpcurl -plaintext -d '{"open_only": true}'   localhost:50063 fleetpulse.v1.MaintenanceService/ListWorkOrders
grpcurl -plaintext -d '{"work_order_id": "WO-xxxxxxxx", "resolution": "replaced motor"}' \
  localhost:50063 fleetpulse.v1.MaintenanceService/CloseWorkOrder
grpcurl -plaintext localhost:50061 grpc.health.v1.Health/Check
```

## Run it on Kubernetes (kind)

```bash
brew install kind
make kind-up        # local cluster
make kind-load      # build fleetpulse:latest and load it into the cluster
make k8s-apply      # namespace, configmap, kafka statefulset, 3 deployments
kubectl -n fleetpulse get pods -w
make k8s-robots     # 24 robots as a Job; follows its output
```

Things to try:

```bash
# Scale the rule engine: partitions rebalance; revoked robots' state is dropped
kubectl -n fleetpulse scale deploy/monitor --replicas=4
kubectl -n fleetpulse logs -l app=monitor | grep partitions_

# Restart a maintenance replica and watch it replay, then turn ready
kubectl -n fleetpulse rollout restart deploy/maintenance
kubectl -n fleetpulse logs -l app=maintenance -f | grep view_ready

kubectl -n fleetpulse port-forward svc/maintenance 50063:50063
```

On Docker Desktop's built-in Kubernetes, skip `kind-*`: run `make image && make k8s-apply`.

## Local development

```bash
python3 -m venv .venv && . .venv/bin/activate
make install   # pip install -e '.[dev]' + generate stubs
make test      # rule engine, store, and in-process gRPC tests (no broker needed)
```

## Design notes

**Durability fits the data.** Telemetry is high-volume and superseded every few
hundred ms. It uses a fire-and-forget producer (`acks=1`, batching, lz4), and drops
samples rather than block a robot's stream on back-pressure. Directives, alerts and
work-order actions are rare and matter, so they use an idempotent producer with
`acks=all` and wait for the broker ack.

**Ordering and state follow the key.** Telemetry is keyed by `robot_id`, so all of
one robot's samples land on one partition and reach one monitor replica in order.
That's what makes in-memory, per-robot rule state (streaks, firing alerts) correct
while still scaling out. On rebalance, the monitor drops state for revoked partitions
so it doesn't raise false `heartbeat_lost` alerts for robots it no longer sees.

**At-least-once, made safe.** The monitor commits offsets only after publishing its
outputs. Replays are dropped by per-robot sequence number (`seq == 1` means the robot
rebooted). The maintenance store dedupes on `alert_id`, and work-order ids come from
the alert that opened them, so replaying the log always rebuilds the same state.

**Event-sourced read model.** Maintenance has no database. Its state is a pure
function of `fleet.alerts` and `fleet.workorders`. Each replica replays both topics
on startup and reports `NOT_SERVING` until it reaches the high watermarks it saw at
startup. `CloseWorkOrder` is published before it's applied, so other replicas
converge on it. Topics replay independently, so a close can arrive before the alert
that opened its work order; it's held until that alert shows up.

**Bidirectional streaming in sync gRPC.** The ingest handler reads the request
stream on a helper thread while the handler thread yields directives from a queue.
A reconnecting robot replaces its stale session. Liveness for `heartbeat_lost` uses
the monitor's own clock, not the robot's timestamps, so clock skew can't hide an outage.

**Kubernetes.**
- Native gRPC probes. Readiness uses overall health; liveness checks a separate
  `liveness` entry, so a replica that is still replaying isn't killed.
- On `SIGTERM`, a service turns `NOT_SERVING`, drains in-flight RPCs, and closes its
  Kafka consumer for a quick rebalance. If a background loop crashes, the process exits.
- Containers run as non-root with a read-only root filesystem. Config comes from a ConfigMap.
- Kafka runs in KRaft mode (no ZooKeeper) with `enableServiceLinks: false`, so injected
  `KAFKA_*` variables don't become broker settings.

**Known limitations / next steps**
- gRPC load balancing: HTTP/2 pins a robot's stream to one ingest pod. That's fine for
  streams, but rebalancing after a scale-up needs a max-connection-age setting or a
  mesh. Unary clients would want client-side `round_robin` through a headless Service.
- The monitor's rule state is in memory. If it restarts while an alert is firing, that alert is never
  resolved (the dashboard works around this for `heartbeat_lost`). Rebuilding firing state from
  `fleet.alerts` on partition assignment would fix it properly.
- Directives sent while a robot is disconnected are lost. Robots should re-sync state on
  reconnect, or the monitor should re-issue the current directive.
- Log compaction or snapshots for `fleet.alerts`, so maintenance replay time stays bounded.
- Metrics (consumer lag, samples/s, alert rates) and OpenTelemetry traces through gRPC
  metadata and Kafka headers. mTLS between robots and ingest.

## Layout

```
proto/fleetpulse/v1/fleet.proto   # contract: gRPC services + Kafka payloads
src/fleetpulse/
  ingest/        server.py   bidi stream gateway, directive router
  monitor/       rules.py    pure rule engine      server.py  consumer-group loop
  maintenance/   store.py    event-sourced view    server.py  gRPC API + log replayer
  dashboard/     hub.py      fleet view + SSE fan-out   server.py  HTTP, Kafka readers, gRPC client
  dashboard/static/index.html   the page (vanilla JS, no build step)
  tools/         robots.py   watch_alerts.py
  kafka.py  grpc_server.py  config.py  logs.py
tests/           rules, store, dashboard hub, in-process gRPC (ingest stream, maintenance API)
k8s/             kustomize: namespace, configmap, kafka, 4 deployments, robots job
```
