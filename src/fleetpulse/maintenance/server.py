"""Maintenance service: query API for alerts and work orders.

State is a materialized view of fleet.alerts + fleet.workorders. On startup each
replica replays both topics from the beginning and reports NOT_SERVING until it
has caught up to the high watermarks it saw at startup, so Kubernetes routes no
traffic to a replica with a half-built view.

Writes (CloseWorkOrder) are published to fleet.workorders first, then applied
locally. Other replicas apply the same event when they read it, so reads across
replicas are eventually consistent.
"""
from __future__ import annotations

import queue
import threading
import time

import grpc
from confluent_kafka import KafkaException

from fleetpulse import config, grpc_server, kafka, logs
from fleetpulse.maintenance.store import MaintenanceStore, WorkOrderError
from fleetpulse.v1 import fleet_pb2 as pb
from fleetpulse.v1 import fleet_pb2_grpc as pb_grpc

log = logs.setup("maintenance")
SERVICE = pb.DESCRIPTOR.services_by_name["MaintenanceService"].full_name


class MaintenanceServicer(pb_grpc.MaintenanceServiceServicer):
    def __init__(self, store: MaintenanceStore, publisher: kafka.Publisher,
                 ready: threading.Event | None = None) -> None:
        self._store = store
        self._publisher = publisher
        self._ready = ready  # None = serve immediately (tests)

    def _require_ready(self, context) -> None:
        # Kubernetes keeps traffic off an unready pod, but other callers (Docker
        # Compose, port-forwards) can still reach it. Refuse instead of answering
        # from a half-replayed view, so nobody mistakes "warming up" for "empty".
        if self._ready is not None and not self._ready.is_set():
            context.abort(grpc.StatusCode.UNAVAILABLE, "warming up: replaying event log")

    def ListAlerts(self, request, context):
        self._require_ready(context)
        return pb.ListAlertsResponse(alerts=self._store.alerts(request.firing_only, request.robot_id))

    def ListWorkOrders(self, request, context):
        self._require_ready(context)
        return pb.ListWorkOrdersResponse(work_orders=self._store.work_orders(request.open_only))

    def CloseWorkOrder(self, request, context):
        self._require_ready(context)
        try:
            evt = self._store.prepare_close(request.work_order_id, request.resolution or "closed")
        except WorkOrderError as exc:
            code = grpc.StatusCode.NOT_FOUND if "unknown" in str(exc) else grpc.StatusCode.FAILED_PRECONDITION
            context.abort(code, str(exc))
        try:
            self._publisher.publish(config.WORKORDERS_TOPIC, evt.work_order_id, evt.SerializeToString())
        except Exception as exc:
            context.abort(grpc.StatusCode.UNAVAILABLE, f"could not record close: {exc}")
        self._store.apply_close(evt)  # read-your-writes on this replica
        log.info("event=work_order_closed id=%s resolution=%r", evt.work_order_id, evt.resolution)
        return self._store.work_order(evt.work_order_id)

    def WatchAlerts(self, request, context):
        q = self._store.subscribe()
        try:
            while context.is_active():
                try:
                    alert = q.get(timeout=1.0)
                except queue.Empty:
                    continue
                if not request.robot_id or alert.robot_id == request.robot_id:
                    yield alert
        finally:
            self._store.unsubscribe(q)


def _watermarks(consumer, tp, attempts: int = 20) -> tuple[int, int]:
    """get_watermark_offsets with retries.

    On a freshly created topic the broker can advertise a leader a moment
    before that leader serves requests, which fails with a retriable
    NOT_LEADER_FOR_PARTITION. Retry those instead of crashing the replayer.
    """
    for attempt in range(attempts):
        try:
            return consumer.get_watermark_offsets(tp, timeout=10)
        except KafkaException as exc:
            if not exc.args[0].retriable() or attempt == attempts - 1:
                raise
            time.sleep(0.5)
    raise AssertionError("unreachable")


class LogReplayer(threading.Thread):
    def __init__(self, store: MaintenanceStore, on_caught_up, stop: threading.Event) -> None:
        super().__init__(name="log-replayer", daemon=True)
        self._store = store
        self._on_caught_up = on_caught_up
        self._stop = stop

    def run(self) -> None:
        try:
            self._replay()
        except Exception:
            log.exception("event=replayer_crashed")
            self._stop.set()

    def _replay(self) -> None:
        topics = [config.ALERTS_TOPIC, config.WORKORDERS_TOPIC]
        consumer = kafka.broadcast_consumer(topics, from_beginning=True)
        # Offsets we must reach before the view counts as current.
        remaining: dict[tuple[str, int], int] = {}
        for tp in consumer.assignment():
            low, high = _watermarks(consumer, tp)
            if high > low:
                remaining[(tp.topic, tp.partition)] = high - 1
        caught_up = not remaining
        applied = 0
        if caught_up:
            self._on_caught_up(applied)
        try:
            while not self._stop.is_set():
                msg = consumer.poll(0.5)
                if msg is None or msg.error():
                    continue
                if msg.topic() == config.ALERTS_TOPIC:
                    self._store.apply_alert(pb.Alert.FromString(msg.value()))
                else:
                    self._store.apply_close(pb.WorkOrderClosed.FromString(msg.value()))
                applied += 1
                if not caught_up:
                    key = (msg.topic(), msg.partition())
                    if key in remaining and msg.offset() >= remaining[key]:
                        del remaining[key]
                    if not remaining:
                        caught_up = True
                        self._on_caught_up(applied)
        finally:
            consumer.close()


def main() -> None:
    stop = grpc_server.shutdown_event()
    kafka.ensure_topics()
    store = MaintenanceStore()
    publisher = kafka.KafkaPublisher()

    server = grpc_server.create_server(max_workers=config.env_int("GRPC_MAX_WORKERS", 32))
    ready = threading.Event()
    pb_grpc.add_MaintenanceServiceServicer_to_server(MaintenanceServicer(store, publisher, ready), server)
    health = grpc_server.start(server, config.env_int("GRPC_PORT", 50063), [SERVICE], serving=False)

    def caught_up(n: int) -> None:
        ready.set()
        grpc_server.set_serving(health, [SERVICE], True)
        log.info("event=view_ready replayed=%d", n)

    replayer = LogReplayer(store, caught_up, stop)
    replayer.start()
    stop.wait()
    grpc_server.graceful_stop(server, health)
    publisher.close()


if __name__ == "__main__":
    main()
