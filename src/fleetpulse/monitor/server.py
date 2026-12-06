"""Monitor: evaluates health rules over the telemetry stream.

Consumes fleet.telemetry in the `monitor` consumer group. Telemetry is keyed by
robot_id, so each robot's samples land on one partition and are evaluated, in
order, by exactly one replica. That makes per-robot rule state safe to keep in
memory and lets the monitor scale out to as many replicas as there are partitions.

Outputs go to fleet.alerts and fleet.directives. Offsets are committed after
outputs are published (at-least-once); the rule engine drops replayed samples
by sequence number.
"""
from __future__ import annotations

import threading
import time
from collections import defaultdict

from fleetpulse import config, grpc_server, kafka, logs
from fleetpulse.monitor.rules import Outputs, RuleEngine, Thresholds
from fleetpulse.v1 import fleet_pb2 as pb

log = logs.setup("monitor")


class Monitor:
    def __init__(self, engine: RuleEngine, publisher: kafka.Publisher) -> None:
        self.engine = engine
        self._publisher = publisher
        self._robots_by_partition: dict[int, set[str]] = defaultdict(set)

    def handle(self, partition: int, sample: pb.TelemetrySample) -> None:
        self._robots_by_partition[partition].add(sample.robot_id)
        self.emit(self.engine.observe(sample))

    def emit(self, out: Outputs) -> None:
        for a in out.alerts:
            self._publisher.publish(config.ALERTS_TOPIC, a.robot_id, a.SerializeToString())
            log.info("event=alert_%s robot=%s rule=%s severity=%s msg=%r",
                     pb.AlertState.Name(a.state).removeprefix("ALERT_STATE_").lower(), a.robot_id, a.rule,
                     pb.Severity.Name(a.severity).removeprefix("SEVERITY_"), a.message)
        for d in out.directives:
            self._publisher.publish(config.DIRECTIVES_TOPIC, d.robot_id, d.SerializeToString())

    def on_revoke(self, _consumer, partitions) -> None:
        # Another replica now owns these robots; drop their state so we don't
        # raise false heartbeat_lost alerts for robots we no longer see.
        for p in partitions:
            self.engine.forget(self._robots_by_partition.pop(p.partition, set()))
        log.info("event=partitions_revoked partitions=%s", [p.partition for p in partitions])

    def on_assign(self, _consumer, partitions) -> None:
        log.info("event=partitions_assigned partitions=%s", [p.partition for p in partitions])


def run(monitor: Monitor, stop: threading.Event) -> None:
    consumer = kafka.make_consumer("monitor", offset_reset="latest", auto_commit=False)
    consumer.subscribe([config.TELEMETRY_TOPIC], on_assign=monitor.on_assign, on_revoke=monitor.on_revoke)
    last_heartbeat_check = time.monotonic()
    try:
        while not stop.is_set():
            msgs = consumer.consume(num_messages=500, timeout=0.5)
            for m in msgs:
                if m.error():
                    log.warning("event=consume_error error=%s", m.error())
                    continue
                monitor.handle(m.partition(), pb.TelemetrySample.FromString(m.value()))
            if time.monotonic() - last_heartbeat_check >= 1.0:
                monitor.emit(monitor.engine.check_heartbeats())
                last_heartbeat_check = time.monotonic()
            if msgs:
                consumer.commit(asynchronous=False)
    finally:
        consumer.close()


def main() -> None:
    stop = grpc_server.shutdown_event()
    kafka.ensure_topics()
    publisher = kafka.KafkaPublisher()
    monitor = Monitor(
        RuleEngine(Thresholds(heartbeat_timeout_s=config.env_float("HEARTBEAT_TIMEOUT_S", 10.0))), publisher
    )

    # No business API: the gRPC server exists for Kubernetes health probes.
    server = grpc_server.create_server(max_workers=4)
    health = grpc_server.start(server, config.env_int("GRPC_PORT", 50062), [])

    def run_or_exit() -> None:
        try:
            run(monitor, stop)
        except Exception:
            log.exception("event=monitor_loop_crashed")
            stop.set()  # exit so Kubernetes restarts the pod

    loop = threading.Thread(target=run_or_exit, name="monitor-loop")
    loop.start()
    stop.wait()
    loop.join(timeout=10)
    grpc_server.graceful_stop(server, health)
    publisher.close()


if __name__ == "__main__":
    main()
