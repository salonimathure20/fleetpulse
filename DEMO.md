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

> "This starts Kafka, the three services and a dashboard from a clean slate, then launches five simulated robots."

The browser opens the dashboard automatically. Switch to it.

### 1:15 – 3:00 · Walk the dashboard

Each robot drives back and forth on its own lane and has its own charger at the left wall. Each one has one
"problem", and the problems happen one at a time. Times below are **after the robots start**; you'll see each
one appear in the Live events panel on the right as it happens.

| When | Robot | What you see | What you say |
|---|---|---|---|
| right away | all | five green dots driving along their lanes | "Each dot is a robot, positioned from its live telemetry: about 10 messages a second flowing through Kafka." |
| ~0:20 | **AMR-004** | turns **blue**, drives straight to its dock, turns **teal** and charges, then heads back out | "Its battery hit 20%, so the monitor sent RETURN TO DOCK down the same gRPC stream. The robot obeyed." |
| ~0:30 | **AMR-002** | turns **red** with a pulsing ring and "▼ SLOW" above it; visibly slows down | "Its motor was over 85 °C for three samples in a row: a critical alert and a REDUCE SPEED command. When it cools below 70 °C it gets RESUME. Different fire and clear thresholds, so it doesn't flap." |
| ~0:45 | **AMR-003** | turns **red**, "■ STOP", stops in place for a few seconds, then "▶ RESUME" | "It reported a drive fault, so it was safe-stopped. When the fault cleared, it was sent RESUME." |
| ~1:10 | **AMR-001** | turns **gray (OFFLINE)** and freezes, then comes back about 5 s later | "I cut its network. After 10 seconds without telemetry the monitor raises heartbeat lost, using its own clock, so a robot's clock skew can't hide an outage." |
| — | **AMR-005** | stays green | "And this one is healthy: the baseline." |

After the first ~1:15 the cycle repeats more calmly (AMR-002 overheats again, others run low on battery), so you
can take questions without missing anything.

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
| Want more robots on screen | `make demo ROBOTS=10` (roles repeat: every fifth robot gets the same problem) |
| Need it longer | `make demo DURATION=600` |

When you're done: `make demo-reset` stops everything and deletes the Kafka data.
