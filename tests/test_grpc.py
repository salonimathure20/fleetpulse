"""Real in-process gRPC servers; Kafka replaced by fakes."""
import queue
import threading
import time
from concurrent import futures

import grpc
import pytest

from fleetpulse.ingest.server import SessionRegistry, TelemetryServicer
from fleetpulse.maintenance.server import MaintenanceServicer
from fleetpulse.maintenance.store import MaintenanceStore
from fleetpulse.v1 import fleet_pb2 as pb
from fleetpulse.v1 import fleet_pb2_grpc as pb_grpc


class FakePublisher:
    def __init__(self):
        self.records = queue.Queue()

    def publish(self, topic, key, value):
        self.records.put((topic, key, value))


@pytest.fixture
def serve():
    servers, channels = [], []

    def start(add_fn, servicer):
        server = grpc.server(futures.ThreadPoolExecutor(max_workers=8))
        add_fn(servicer, server)
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        ch = grpc.insecure_channel(f"127.0.0.1:{port}")
        servers.append(server)
        channels.append(ch)
        return ch

    yield start
    for c in channels:
        c.close()
    for s in servers:
        s.stop(0)


def test_ingest_publishes_samples_and_pushes_directives_down_the_stream(serve):
    pub, registry = FakePublisher(), SessionRegistry()
    ch = serve(pb_grpc.add_TelemetryServiceServicer_to_server, TelemetryServicer(registry, pub, telemetry_topic="tel"))
    stub = pb_grpc.TelemetryServiceStub(ch)
    release = threading.Event()

    def samples():
        yield pb.TelemetrySample(robot_id="AMR-001", seq=1, battery_pct=50)
        release.wait(5)

    stream = stub.StreamTelemetry(samples())
    topic, key, value = pub.records.get(timeout=5)
    assert (topic, key, pb.TelemetrySample.FromString(value).seq) == ("tel", "AMR-001", 1)
    assert registry.connected() == ["AMR-001"]

    assert registry.deliver(pb.Directive(robot_id="AMR-001", type=pb.DIRECTIVE_TYPE_RETURN_TO_DOCK))
    assert not registry.deliver(pb.Directive(robot_id="AMR-999"))  # not connected here
    assert next(stream).type == pb.DIRECTIVE_TYPE_RETURN_TO_DOCK

    release.set()
    assert list(stream) == []
    deadline = time.time() + 2
    while registry.connected() and time.time() < deadline:
        time.sleep(0.01)
    assert registry.connected() == []


def test_maintenance_close_and_watch(serve):
    store, pub = MaintenanceStore(), FakePublisher()
    ch = serve(pb_grpc.add_MaintenanceServiceServicer_to_server, MaintenanceServicer(store, pub))
    stub = pb_grpc.MaintenanceServiceStub(ch)

    watch = stub.WatchAlerts(pb.WatchAlertsRequest(robot_id="R1"))
    time.sleep(0.2)  # let the watch subscribe
    store.apply_alert(pb.Alert(alert_id="abcdef1234", robot_id="R2", rule="fault_active",
                               state=pb.ALERT_STATE_FIRING, severity=pb.SEVERITY_CRITICAL))
    store.apply_alert(pb.Alert(alert_id="1234abcdef", robot_id="R1", rule="fault_active",
                               state=pb.ALERT_STATE_FIRING, severity=pb.SEVERITY_CRITICAL))
    assert next(watch).robot_id == "R1"  # filter skipped R2
    watch.cancel()

    assert len(stub.ListWorkOrders(pb.ListWorkOrdersRequest(open_only=True)).work_orders) == 2
    wo = stub.CloseWorkOrder(pb.CloseWorkOrderRequest(work_order_id="WO-1234abcd", resolution="cleaned lidar"))
    assert wo.status == pb.WORK_ORDER_STATUS_CLOSED and wo.resolution == "cleaned lidar"
    topic, key, _ = pub.records.get(timeout=1)
    assert (topic, key) == ("fleet.workorders", "WO-1234abcd")

    with pytest.raises(grpc.RpcError) as err:
        stub.CloseWorkOrder(pb.CloseWorkOrderRequest(work_order_id="WO-1234abcd"))
    assert err.value.code() == grpc.StatusCode.FAILED_PRECONDITION
    with pytest.raises(grpc.RpcError) as err:
        stub.CloseWorkOrder(pb.CloseWorkOrderRequest(work_order_id="WO-nope"))
    assert err.value.code() == grpc.StatusCode.NOT_FOUND


def test_maintenance_refuses_reads_until_replay_is_done(serve):
    ready = threading.Event()
    ch = serve(pb_grpc.add_MaintenanceServiceServicer_to_server, MaintenanceServicer(MaintenanceStore(), FakePublisher(), ready))
    stub = pb_grpc.MaintenanceServiceStub(ch)
    with pytest.raises(grpc.RpcError) as err:
        stub.ListWorkOrders(pb.ListWorkOrdersRequest())
    assert err.value.code() == grpc.StatusCode.UNAVAILABLE
    ready.set()
    assert stub.ListWorkOrders(pb.ListWorkOrdersRequest()).work_orders == []
