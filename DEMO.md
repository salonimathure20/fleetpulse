# fleetpulse: 5-minute live demo

## Before the call (10 minutes ahead)

1. Open **Docker Desktop** and wait until it says "Engine running".
2. In a terminal, in the `fleetpulse` folder, warm the build cache so the demo starts fast:
   ```bash
   docker compose build
   ```
3. Close everything else you don't want on screen. Have these ready:
   - one **terminal**, font size bumped up (Cmd + a few times)
   - a **browser** window (it will open http://localhost:8080 for you)
   - optional: the GitHub repo page in a second tab
4. If you start screen sharing early, share the **browser window** and switch to the terminal only when you need it.

## The demo

### 0:00 – 0:45 · Set the scene (no screen yet, or the README architecture diagram)

> "fleetpulse is a health-monitoring platform for a fleet of warehouse robots. Every robot keeps a two-way gRPC
> stream open: health data flows up, and commands flow back down the same connection. Behind that there are three
> Python microservices connected by Kafka, and it all runs in Docker or on Kubernetes. Let me show you it running."

### 0:45 – 1:15 · Start it

In the terminal:

```bash
make demo
```

> "This starts Kafka, the three services and a dashboard from a clean slate, then launches 12 simulated robots."

The browser opens the dashboard automatically. Switch to it.

### 1:15 – 3:00 · Walk the dashboard (point at each area as you go)

- **Floor map:** "Each dot is a robot, positioned from its live telemetry. Green is working."
- **Top counters:** "About 24 telemetry messages a second flowing through Kafka."
- **An overheating robot turns red** (AMR-002, 007 or 012 within ~10 s):
  > "This robot's motor crossed 85 °C for three samples in a row. The rule engine raised a critical alert and sent it a
  > REDUCE SPEED command (you can see it pop up on the map). When it cools below 70 °C it gets RESUME. The fire and
  > clear thresholds are different on purpose, so it doesn't flap."
- **Live events panel:** "Every alert and every command, as they happen."
- **Robots turn blue and drive to the left wall** (low battery, ~30 s in):
  > "Battery under 20% sends RETURN TO DOCK. They physically drive to their charger, turn teal, recharge and head back out."
- **AMR-001 turns gray (OFFLINE)** about 30 s in:
  > "I simulate a network dropout on this robot. After 10 seconds without telemetry, the monitor raises heartbeat lost.
  > It uses its own clock, not the robot's, so clock skew can't hide an outage. When the robot reconnects, it clears."

### 3:00 – 3:45 · Work orders (the gRPC API)

> "Critical alerts automatically open maintenance work orders. Repeat incidents bump the count instead of creating
> duplicates. This table is served by the maintenance service's gRPC API."

Click **Close** on one, type a resolution (e.g. `replaced motor`), press **Enter**. It shows ✓ with your text.

### 3:45 – 4:30 · Resilience (the moment that impresses engineers)

> "The maintenance service has no database. Its state is rebuilt from the Kafka event log. Let me kill it."

In the terminal (a second tab, since `make demo` is running in the first):

```bash
docker compose restart maintenance
```

On the dashboard the work orders panel says **"maintenance warming up…"** for a few seconds, then comes back with
every work order intact, including the one you just closed.

> "It replayed the log and rebuilt the exact same state. While it's replaying, it refuses requests instead of serving
> a half-built view. That's the same signal Kubernetes uses for readiness."

### 4:30 – 5:00 · Wrap up

> "So: bidirectional gRPC streaming, a Kafka-partitioned rule engine that scales out because each robot's data always
> goes to one instance in order, an event-sourced read model, and Kubernetes manifests with proper health probes.
> Running it against real Kafka also caught a startup race my unit tests missed, which I fixed. Happy to go into any part."

## Likely questions

| They ask | You say |
|---|---|
| How does it scale? | Ingest is stateless; add replicas. The monitor is a Kafka consumer group keyed by robot, so up to 6 instances (one per partition) each own a slice of the fleet. Maintenance replicas are full read copies. |
| What if Kafka delivers a message twice? | Every consumer is idempotent: samples by per-robot sequence number, alerts by alert ID, work-order IDs derived from the alert. Replaying the log always gives the same result. |
| Why gRPC and not REST? | One long-lived bidirectional stream per robot: low overhead, typed contract from a single `.proto`, and the server can push commands without the robot polling. |
| Why is telemetry fire-and-forget? | It's replaced every half second, so losing one sample is fine and blocking a robot on Kafka back-pressure would be worse. Commands and alerts are rare and important, so they wait for Kafka's acknowledgement. |
| What would you do next? | Re-send current commands when a robot reconnects (offline commands are lost today), metrics and tracing, mTLS between robots and ingest, log compaction so replay time stays bounded. |
| Is it deployed? | It runs end to end in Docker against real Kafka. The Kubernetes manifests are written and validated, but I haven't run them on a cluster yet. |

## If something goes wrong

| Problem | Fix |
|---|---|
| `Cannot connect to the Docker daemon` | Docker Desktop isn't running: open it, wait for "Engine running", rerun `make demo`. |
| `port is already allocated` (8080, 50061, 50063) | Something from an earlier run is still up: `make demo-reset`, then `make demo`. |
| Dashboard is blank or says "reconnecting…" | Refresh the page. If robots finished, rerun `make demo`. |
| Everything is gray / offline | The robot run ended (5 minutes). Rerun `make demo`, or `make robots` for another round. |
| Need it longer | `make demo DURATION=600` |

When you're done: `make demo-reset` stops everything and deletes the Kafka data.
