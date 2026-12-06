from fleetpulse.maintenance.store import MaintenanceStore, WorkOrderError
from fleetpulse.v1 import fleet_pb2 as pb
import pytest


def alert(alert_id, rule="fault_active", state=pb.ALERT_STATE_FIRING, severity=pb.SEVERITY_CRITICAL, robot="R1"):
    a = pb.Alert(alert_id=alert_id, robot_id=robot, rule=rule, state=state, severity=severity, message=f"{rule} {alert_id}")
    a.at.FromSeconds(int(alert_id.removeprefix("a") or 0) + 1000)
    return a


def close_evt(wo_id, resolution="replaced encoder"):
    return pb.WorkOrderClosed(work_order_id=wo_id, resolution=resolution)


def test_critical_alert_opens_work_order_and_repeats_bump_it():
    s = MaintenanceStore()
    s.apply_alert(alert("a1"))
    s.apply_alert(alert("a1", state=pb.ALERT_STATE_RESOLVED))
    s.apply_alert(alert("a2"))
    s.apply_alert(alert("a2"))  # duplicate delivery
    [wo] = s.work_orders()
    assert wo.work_order_id == "WO-a1" and wo.status == pb.WORK_ORDER_STATUS_OPEN and wo.occurrences == 2


def test_warnings_do_not_open_work_orders():
    s = MaintenanceStore()
    s.apply_alert(alert("a1", rule="battery_low", severity=pb.SEVERITY_WARNING))
    assert s.work_orders() == []
    assert len(s.alerts(firing_only=True)) == 1


def test_close_then_new_incident_opens_new_order():
    s = MaintenanceStore()
    s.apply_alert(alert("a1"))
    s.apply_close(s.prepare_close("WO-a1", "fixed"))
    with pytest.raises(WorkOrderError):
        s.prepare_close("WO-a1", "again")
    s.apply_alert(alert("a3"))
    assert [(w.work_order_id, w.status) for w in s.work_orders()] == [
        ("WO-a3", pb.WORK_ORDER_STATUS_OPEN), ("WO-a1", pb.WORK_ORDER_STATUS_CLOSED)]


def test_close_arriving_before_open_is_applied_later():
    s = MaintenanceStore()
    s.apply_close(close_evt("WO-a1"))
    s.apply_alert(alert("a1"))
    assert s.work_order("WO-a1").status == pb.WORK_ORDER_STATUS_CLOSED


def test_replay_is_deterministic():
    events = [alert("a1"), alert("a2", rule="motor_overheat"), close_evt("WO-a1"), alert("a4"), alert("a2", rule="motor_overheat")]

    def build():
        s = MaintenanceStore()
        for e in events:
            (s.apply_alert if isinstance(e, pb.Alert) else s.apply_close)(e)
        return [w.SerializeToString() for w in s.work_orders()]

    assert build() == build()
