"""Maintenance view: alerts and work orders, built purely from Kafka events.

The store is a deterministic function of two logs, fleet.alerts and
fleet.workorders. Replaying them from the beginning always rebuilds the same
state, so it needs no database and every replica can serve reads.

Rules:
- every CRITICAL alert that fires opens a work order for (robot, rule), or bumps
  the occurrence count of the one already open
- work orders close only through a technician action (WorkOrderClosed event),
  never automatically: a fault that cleared on its own still needs a look
"""
from __future__ import annotations

import queue
import threading
from collections import OrderedDict

from google.protobuf.timestamp_pb2 import Timestamp

from fleetpulse.v1 import fleet_pb2 as pb

MAX_ALERTS = 5000


def _copy(msg):
    # Hand out copies: stored messages are mutated under the lock, while
    # gRPC serializes responses outside it.
    out = type(msg)()
    out.CopyFrom(msg)
    return out


class WorkOrderError(Exception):
    pass


class MaintenanceStore:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._alerts: OrderedDict[str, pb.Alert] = OrderedDict()   # alert_id -> latest state
        self._orders: dict[str, pb.WorkOrder] = {}
        self._open_by_key: dict[tuple[str, str], str] = {}
        self._counted: dict[str, set[str]] = {}                     # work_order_id -> alert ids
        self._pending_closes: dict[str, pb.WorkOrderClosed] = {}
        self._subscribers: list[queue.Queue] = []

    # -- apply events (idempotent) ----------------------------------------

    def apply_alert(self, a: pb.Alert) -> None:
        with self._lock:
            self._alerts[a.alert_id] = a
            self._alerts.move_to_end(a.alert_id)
            while len(self._alerts) > MAX_ALERTS:
                self._alerts.popitem(last=False)
            if a.state == pb.ALERT_STATE_FIRING and a.severity == pb.SEVERITY_CRITICAL:
                self._open_or_bump(a)
            subscribers = list(self._subscribers)
        for q in subscribers:
            try:
                q.put_nowait(_copy(a))
            except queue.Full:
                pass  # a slow watcher must never stall event processing

    def apply_close(self, evt: pb.WorkOrderClosed) -> None:
        with self._lock:
            wo = self._orders.get(evt.work_order_id)
            if wo is None:
                # Topics replay independently, so a close can arrive before the
                # alert that opened its work order. Hold it until then.
                self._pending_closes[evt.work_order_id] = evt
                return
            self._close_locked(wo, evt)

    def _open_or_bump(self, a: pb.Alert) -> None:
        key = (a.robot_id, a.rule)
        wo_id = self._open_by_key.get(key)
        if wo_id is not None:
            if a.alert_id not in self._counted[wo_id]:  # ignore duplicate deliveries
                self._counted[wo_id].add(a.alert_id)
                self._orders[wo_id].occurrences += 1
            return
        wo_id = f"WO-{a.alert_id[:8]}"  # derived from the event, so a replay yields the same id
        if wo_id in self._orders:
            return  # duplicate of an alert whose work order is already closed
        wo = pb.WorkOrder(work_order_id=wo_id, robot_id=a.robot_id, rule=a.rule, status=pb.WORK_ORDER_STATUS_OPEN,
                          summary=a.message, occurrences=1, opened_at=a.at)
        self._orders[wo_id] = wo
        self._open_by_key[key] = wo_id
        self._counted[wo_id] = {a.alert_id}
        if (pending := self._pending_closes.pop(wo_id, None)) is not None:
            self._close_locked(wo, pending)

    def _close_locked(self, wo: pb.WorkOrder, evt: pb.WorkOrderClosed) -> None:
        if wo.status == pb.WORK_ORDER_STATUS_CLOSED:
            return
        wo.status = pb.WORK_ORDER_STATUS_CLOSED
        wo.resolution = evt.resolution
        wo.closed_at.CopyFrom(evt.at)
        self._open_by_key.pop((wo.robot_id, wo.rule), None)

    # -- commands ------------------------------------------------------------

    def prepare_close(self, work_order_id: str, resolution: str) -> pb.WorkOrderClosed:
        """Validate a close request and build the event to publish."""
        with self._lock:
            wo = self._orders.get(work_order_id)
            if wo is None:
                raise WorkOrderError(f"unknown work order {work_order_id}")
            if wo.status == pb.WORK_ORDER_STATUS_CLOSED:
                raise WorkOrderError(f"{work_order_id} is already closed")
        at = Timestamp()
        at.GetCurrentTime()
        return pb.WorkOrderClosed(work_order_id=work_order_id, resolution=resolution, at=at)

    # -- queries ---------------------------------------------------------------

    def alerts(self, firing_only: bool = False, robot_id: str = "") -> list[pb.Alert]:
        with self._lock:
            return [
                _copy(a)
                for a in reversed(self._alerts.values())
                if (not firing_only or a.state == pb.ALERT_STATE_FIRING) and (not robot_id or a.robot_id == robot_id)
            ]

    def work_orders(self, open_only: bool = False) -> list[pb.WorkOrder]:
        with self._lock:
            return [
                _copy(wo) for wo in sorted(self._orders.values(), key=lambda w: w.opened_at.ToNanoseconds(), reverse=True)
                if not open_only or wo.status == pb.WORK_ORDER_STATUS_OPEN
            ]

    def work_order(self, work_order_id: str) -> pb.WorkOrder | None:
        with self._lock:
            wo = self._orders.get(work_order_id)
            return _copy(wo) if wo else None

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=1000)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self._lock:
            self._subscribers.remove(q)
