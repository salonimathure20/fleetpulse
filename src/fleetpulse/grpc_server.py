"""gRPC server bootstrap shared by every service: health checks, reflection, graceful stop."""
from __future__ import annotations

import logging
import signal
import threading
from concurrent import futures

import grpc
from grpc_health.v1 import health, health_pb2, health_pb2_grpc
from grpc_reflection.v1alpha import reflection

log = logging.getLogger(__name__)


def create_server(max_workers: int = 32) -> grpc.Server:
    # Sync gRPC uses one thread per in-flight RPC, and a bidi stream holds its
    # thread for the whole stream, so size this above the number of stations.
    return grpc.server(futures.ThreadPoolExecutor(max_workers=max_workers))


def start(server: grpc.Server, port: int, service_names: list[str], *, serving: bool = True) -> health.HealthServicer:
    """Start the server. Pass serving=False to stay out of rotation until set_serving()."""
    health_servicer = health.HealthServicer()
    health_pb2_grpc.add_HealthServicer_to_server(health_servicer, server)
    set_serving(health_servicer, service_names, serving)
    # Liveness answers "is the process alive?", which is separate from readiness
    # ("should it get traffic?"). Kubernetes liveness probes check this name, so
    # a replica that is still warming up is not killed.
    health_servicer.set("liveness", health_pb2.HealthCheckResponse.SERVING)

    # Reflection lets grpcurl / Postman discover the API without the .proto file.
    reflection.enable_server_reflection(
        [*service_names, health_pb2.DESCRIPTOR.services_by_name["Health"].full_name, reflection.SERVICE_NAME],
        server,
    )
    server.add_insecure_port(f"[::]:{port}")
    server.start()
    log.info("event=grpc_started port=%d services=%s", port, ",".join(service_names))
    return health_servicer


def set_serving(health_servicer: health.HealthServicer, service_names: list[str], serving: bool) -> None:
    status = health_pb2.HealthCheckResponse.SERVING if serving else health_pb2.HealthCheckResponse.NOT_SERVING
    for name in ["", *service_names]:
        health_servicer.set(name, status)


def shutdown_event() -> threading.Event:
    """An Event that is set on SIGTERM (Kubernetes pod stop) or SIGINT (Ctrl-C)."""
    stop = threading.Event()

    def handler(signum, _frame):
        log.info("event=signal_received signal=%s", signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, handler)
    signal.signal(signal.SIGINT, handler)
    return stop


def graceful_stop(server: grpc.Server, health_servicer: health.HealthServicer, grace_s: float = 10.0) -> None:
    # Fail readiness first so the Service stops sending traffic, then drain.
    health_servicer.enter_graceful_shutdown()
    server.stop(grace_s).wait()
    log.info("event=grpc_stopped")
