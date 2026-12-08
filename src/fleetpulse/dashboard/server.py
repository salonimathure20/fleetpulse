"""Dashboard: a live web view of the fleet.

A browser can't speak gRPC or Kafka directly, so this small service sits in
between and is a client of both:
  - reads fleet.telemetry, fleet.alerts and fleet.directives from Kafka
    (broadcast consumers: every replica sees everything) and streams changes
    to browsers over Server-Sent Events
  - calls MaintenanceService over gRPC to list and close work orders

    GET  /                       the page
    GET  /events                 SSE stream: snapshot, robots, feed
    GET  /api/workorders         -> MaintenanceService.ListWorkOrders
    POST /api/workorders/close   -> MaintenanceService.CloseWorkOrder
    GET  /healthz
"""
from __future__ import annotations

import json
import queue
import threading
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import grpc

from fleetpulse import config, grpc_server, kafka, logs
from fleetpulse.dashboard.hub import FleetHub
from fleetpulse.v1 import fleet_pb2 as pb
from fleetpulse.v1 import fleet_pb2_grpc as pb_grpc

log = logs.setup("dashboard")
INDEX = (Path(__file__).parent / "static" / "index.html").read_bytes()


def work_order_json(wo: pb.WorkOrder) -> dict:
    return {
        "id": wo.work_order_id, "robot": wo.robot_id, "rule": wo.rule,
        "status": pb.WorkOrderStatus.Name(wo.status).removeprefix("WORK_ORDER_STATUS_"),
        "summary": wo.summary, "occurrences": wo.occurrences, "resolution": wo.resolution,
        "opened_at": wo.opened_at.ToMilliseconds(),
    }


def make_handler(hub: FleetHub, maintenance: pb_grpc.MaintenanceServiceStub, stop: threading.Event):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, *_args) -> None:  # keep logs to our own events
            pass

        def _json(self, status: int, body: dict) -> None:
            data = json.dumps(body).encode()
            self.send_response(status)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:
            if self.path == "/":
                self.send_response(HTTPStatus.OK)
                self.send_header("Content-Type", "text/html; charset=utf-8")
                self.send_header("Content-Length", str(len(INDEX)))
                self.end_headers()
                self.wfile.write(INDEX)
            elif self.path == "/healthz":
                self._json(HTTPStatus.OK, {"ok": True})
            elif self.path == "/api/workorders":
                try:
                    resp = maintenance.ListWorkOrders(pb.ListWorkOrdersRequest(), timeout=3)
                except grpc.RpcError as exc:
                    self._json(HTTPStatus.BAD_GATEWAY, {"error": exc.details() or exc.code().name})
                    return
                self._json(HTTPStatus.OK, {"work_orders": [work_order_json(w) for w in resp.work_orders]})
            elif self.path == "/events":
                self._stream_events()
            else:
                self._json(HTTPStatus.NOT_FOUND, {"error": "not found"})

        def do_POST(self) -> None:
            if self.path != "/api/workorders/close":
                self._json(HTTPStatus.NOT_FOUND, {"error": "not found"})
                return
            try:
                body = json.loads(self.rfile.read(int(self.headers.get("Content-Length", 0))) or b"{}")
                req = pb.CloseWorkOrderRequest(work_order_id=str(body["id"]),
                                               resolution=str(body.get("resolution") or "resolved"))
            except (ValueError, KeyError):
                self._json(HTTPStatus.BAD_REQUEST, {"error": "expected JSON {id, resolution}"})
                return
            try:
                wo = maintenance.CloseWorkOrder(req, timeout=5)
            except grpc.RpcError as exc:
                status = HTTPStatus.CONFLICT if exc.code() == grpc.StatusCode.FAILED_PRECONDITION else HTTPStatus.BAD_GATEWAY
                self._json(status, {"error": exc.details() or exc.code().name})
                return
            log.info("event=work_order_closed_via_dashboard id=%s", wo.work_order_id)
            self._json(HTTPStatus.OK, work_order_json(wo))

        def _stream_events(self) -> None:
            self.send_response(HTTPStatus.OK)
            self.send_header("Content-Type", "text/event-stream")
            self.send_header("Cache-Control", "no-cache")
            self.send_header("Connection", "keep-alive")
            self.end_headers()
            q = hub.subscribe()
            try:
                self.wfile.write(f"event: snapshot\ndata: {json.dumps(hub.snapshot())}\n\n".encode())
                self.wfile.flush()
                while not stop.is_set():
                    try:
                        msg = q.get(timeout=15)
                    except queue.Empty:
                        msg = ": keep-alive\n\n"
                    self.wfile.write(msg.encode())
                    self.wfile.flush()
            except (BrokenPipeError, ConnectionResetError):
                pass  # tab closed
            finally:
                hub.unsubscribe(q)
                self.close_connection = True

    return Handler


def consume(hub: FleetHub, topics: list[str], from_beginning: bool, stop: threading.Event) -> None:
    try:
        consumer = kafka.broadcast_consumer(topics, from_beginning=from_beginning)
        try:
            while not stop.is_set():
                for m in consumer.consume(num_messages=500, timeout=0.25):
                    if m.error():
                        continue
                    if m.topic() == config.TELEMETRY_TOPIC:
                        hub.on_sample(pb.TelemetrySample.FromString(m.value()))
                    elif m.topic() == config.ALERTS_TOPIC:
                        hub.on_alert(pb.Alert.FromString(m.value()))
                    elif m.topic() == config.DIRECTIVES_TOPIC:
                        hub.on_directive(pb.Directive.FromString(m.value()))
        finally:
            consumer.close()
    except Exception:
        log.exception("event=consumer_crashed topics=%s", topics)
        stop.set()  # exit so the orchestrator restarts us


def main() -> None:
    stop = grpc_server.shutdown_event()
    kafka.ensure_topics()
    hub = FleetHub()

    # Alerts replay from the start so "what's firing" is right even if the
    # dashboard starts mid-run; telemetry and commands only need to be live.
    threading.Thread(target=consume, args=(hub, [config.ALERTS_TOPIC], True, stop), daemon=True).start()
    threading.Thread(target=consume, args=(hub, [config.TELEMETRY_TOPIC, config.DIRECTIVES_TOPIC], False, stop),
                     daemon=True).start()

    def flush_loop() -> None:
        while not stop.wait(0.25):
            hub.flush()
    threading.Thread(target=flush_loop, daemon=True).start()

    channel = grpc.insecure_channel(config.env("MAINTENANCE_TARGET", "localhost:50063"))
    handler = make_handler(hub, pb_grpc.MaintenanceServiceStub(channel), stop)
    port = config.env_int("HTTP_PORT", 8080)
    httpd = ThreadingHTTPServer(("0.0.0.0", port), handler)
    httpd.daemon_threads = True
    threading.Thread(target=httpd.serve_forever, daemon=True).start()
    log.info("event=http_started port=%d", port)

    stop.wait()
    httpd.shutdown()
    channel.close()


if __name__ == "__main__":
    main()
