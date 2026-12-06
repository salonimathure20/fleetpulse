"""Ingest service: the gateway robots connect to.

Each robot holds one bidirectional StreamTelemetry call:
  upstream   TelemetrySample -> Kafka fleet.telemetry (key = robot_id)
  downstream Directive       <- Kafka fleet.directives, routed to the stream
                                that this replica holds for that robot

Ingest replicas are stateless apart from their open streams, so they scale
horizontally. Every replica reads every directive (broadcast consumer) and
forwards only those for robots connected to it.
"""
from __future__ import annotations

import queue
import threading
from collections.abc import Iterator

import grpc

from fleetpulse import config, grpc_server, kafka, logs
from fleetpulse.v1 import fleet_pb2 as pb
from fleetpulse.v1 import fleet_pb2_grpc as pb_grpc

log = logs.setup("ingest")

_END = object()


class SessionRegistry:
    """robot_id -> outbound directive queue for robots connected to this replica."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._sessions: dict[str, queue.Queue] = {}

    def attach(self, robot_id: str, outbox: queue.Queue) -> None:
        with self._lock:
            old = self._sessions.get(robot_id)
            self._sessions[robot_id] = outbox
        if old is not None and old is not outbox:
            old.put(_END)  # a reconnect replaces the stale stream
        log.info("event=robot_connected robot=%s", robot_id)

    def detach(self, robot_id: str, outbox: queue.Queue) -> None:
        with self._lock:
            if self._sessions.get(robot_id) is outbox:
                del self._sessions[robot_id]
                log.info("event=robot_disconnected robot=%s", robot_id)

    def deliver(self, directive: pb.Directive) -> bool:
        with self._lock:
            outbox = self._sessions.get(directive.robot_id)
        if outbox is None:
            return False  # robot is connected to another replica (or offline)
        outbox.put(directive)
        return True

    def connected(self) -> list[str]:
        with self._lock:
            return sorted(self._sessions)


class TelemetryServicer(pb_grpc.TelemetryServiceServicer):
    def __init__(self, registry: SessionRegistry, publisher: kafka.Publisher,
                 telemetry_topic: str = config.TELEMETRY_TOPIC) -> None:
        self._registry = registry
        self._publisher = publisher
        self._topic = telemetry_topic

    def StreamTelemetry(self, request_iterator: Iterator[pb.TelemetrySample], context) -> Iterator[pb.Directive]:
        outbox: queue.Queue = queue.Queue()
        session: dict[str, str] = {}
        context.add_callback(lambda: outbox.put(_END))  # client went away

        def read_upstream() -> None:
            # Sync gRPC: read the request stream on its own thread so this
            # handler can keep yielding directives at the same time.
            try:
                for sample in request_iterator:
                    if not sample.robot_id:
                        continue
                    if "robot_id" not in session:
                        session["robot_id"] = sample.robot_id
                        self._registry.attach(sample.robot_id, outbox)
                    elif sample.robot_id != session["robot_id"]:
                        log.warning("event=robot_id_mismatch stream=%s got=%s", session["robot_id"], sample.robot_id)
                        continue
                    self._publisher.publish(self._topic, sample.robot_id, sample.SerializeToString())
            except grpc.RpcError:
                pass  # stream cancelled by the client
            finally:
                outbox.put(_END)

        threading.Thread(target=read_upstream, name="stream-reader", daemon=True).start()
        try:
            while True:
                item = outbox.get()
                if item is _END:
                    return
                yield item
        finally:
            if "robot_id" in session:
                self._registry.detach(session["robot_id"], outbox)


class DirectiveRouter(threading.Thread):
    def __init__(self, registry: SessionRegistry, stop: threading.Event) -> None:
        super().__init__(name="directive-router", daemon=True)
        self._registry = registry
        self._stop = stop

    def run(self) -> None:
        try:
            consumer = kafka.broadcast_consumer([config.DIRECTIVES_TOPIC], from_beginning=False)
            try:
                while not self._stop.is_set():
                    msg = consumer.poll(0.5)
                    if msg is None or msg.error():
                        continue
                    d = pb.Directive.FromString(msg.value())
                    if self._registry.deliver(d):
                        log.info("event=directive_sent robot=%s type=%s reason=%r",
                                 d.robot_id, pb.DirectiveType.Name(d.type), d.reason)
            finally:
                consumer.close()
        except Exception:
            log.exception("event=directive_router_crashed")
            self._stop.set()


def main() -> None:
    stop = grpc_server.shutdown_event()
    kafka.ensure_topics()
    publisher = kafka.TelemetryPublisher()
    registry = SessionRegistry()
    router = DirectiveRouter(registry, stop)
    router.start()

    # One worker thread per open stream: size above the robots per replica.
    server = grpc_server.create_server(max_workers=config.env_int("GRPC_MAX_WORKERS", 200))
    pb_grpc.add_TelemetryServiceServicer_to_server(TelemetryServicer(registry, publisher), server)
    health = grpc_server.start(
        server, config.env_int("GRPC_PORT", 50061), [pb.DESCRIPTOR.services_by_name["TelemetryService"].full_name]
    )
    while not stop.wait(30):
        log.info("event=stats connected=%d dropped=%d failed=%d",
                 len(registry.connected()), publisher.dropped, publisher.failed)
    grpc_server.graceful_stop(server, health)
    publisher.close()


if __name__ == "__main__":
    main()
