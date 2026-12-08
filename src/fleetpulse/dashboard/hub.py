"""In-memory fleet view for the dashboard (pure logic, no I/O).

Folds the three Kafka streams into one picture of the fleet and fans changes
out to every connected browser:
  fleet.telemetry   -> latest state per robot (batched, sent every flush)
  fleet.alerts      -> which rules are firing per robot, plus the event feed
  fleet.directives  -> the event feed (commands sent back to robots)
"""
from __future__ import annotations

import json
import queue
import threading
import time
from collections import deque

from fleetpulse.v1 import fleet_pb2 as pb


def _enum(enum, value: int, prefix: str) -> str:
    return enum.Name(value).removeprefix(prefix)


def _ms(ts) -> int:
    return ts.seconds * 1000 + ts.nanos // 1_000_000 if ts.seconds else int(time.time() * 1000)


class FleetHub:
    def __init__(self, feed_size: int = 60) -> None:
        self._lock = threading.Lock()
        self._robots: dict[str, dict] = {}
        self._firing: dict[str, dict[str, str]] = {}   # robot -> rule -> severity
        self._lost_at: dict[str, int] = {}              # robot -> heartbeat_lost time (ms)
        self._feed: deque[dict] = deque(maxlen=feed_size)
        self._dirty: set[str] = set()
        self._subscribers: list[queue.Queue] = []
        self._samples = 0
        self._rate_window_start = time.monotonic()
        self.rate = 0.0

    # -- inputs ------------------------------------------------------------

    def on_sample(self, s: pb.TelemetrySample) -> None:
        sampled_ms = _ms(s.sampled_at)
        with self._lock:
            self._samples += 1
            # Fresh telemetry proves the robot is online, even if the matching
            # RESOLVED was never published (e.g. the monitor restarted in between).
            lost = self._lost_at.get(s.robot_id)
            if lost is not None and sampled_ms > lost:
                self._firing.get(s.robot_id, {}).pop("heartbeat_lost", None)
                del self._lost_at[s.robot_id]
            self._robots[s.robot_id] = {
                "id": s.robot_id,
                "x": round(s.pose.x_m, 2), "y": round(s.pose.y_m, 2), "heading": round(s.pose.heading_deg),
                "battery": round(s.battery_pct, 1), "temp": round(s.motor_temp_c, 1),
                "speed": round(s.speed_mps, 2), "mode": _enum(pb.RobotMode, s.mode, "ROBOT_MODE_"),
                "faults": list(s.fault_codes), "seq": s.seq,
            }
            self._dirty.add(s.robot_id)

    def on_alert(self, a: pb.Alert) -> None:
        severity = _enum(pb.Severity, a.severity, "SEVERITY_")
        state = _enum(pb.AlertState, a.state, "ALERT_STATE_")
        with self._lock:
            rules = self._firing.setdefault(a.robot_id, {})
            if a.state == pb.ALERT_STATE_FIRING:
                rules[a.rule] = severity
                if a.rule == "heartbeat_lost":
                    self._lost_at[a.robot_id] = _ms(a.at)
            else:
                rules.pop(a.rule, None)
                if a.rule == "heartbeat_lost":
                    self._lost_at.pop(a.robot_id, None)
            self._dirty.add(a.robot_id)
            entry = {"kind": "alert", "at": _ms(a.at), "robot": a.robot_id, "rule": a.rule,
                     "state": state, "severity": severity, "message": a.message}
            self._feed.appendleft(entry)
        self._broadcast("feed", entry)

    def on_directive(self, d: pb.Directive) -> None:
        entry = {"kind": "directive", "at": _ms(d.issued_at), "robot": d.robot_id,
                 "type": _enum(pb.DirectiveType, d.type, "DIRECTIVE_TYPE_"), "reason": d.reason}
        with self._lock:
            self._feed.appendleft(entry)
        self._broadcast("feed", entry)

    # -- outputs -----------------------------------------------------------

    def _robot_view(self, robot_id: str) -> dict:
        view = dict(self._robots.get(robot_id) or {"id": robot_id})
        view["firing"] = dict(self._firing.get(robot_id, {}))
        return view

    def flush(self) -> None:
        """Send robots that changed since the last flush (called a few times a second)."""
        with self._lock:
            now = time.monotonic()
            if now - self._rate_window_start >= 1.0:
                self.rate = self._samples / (now - self._rate_window_start)
                self._samples, self._rate_window_start = 0, now
            changed = [self._robot_view(r) for r in sorted(self._dirty)]
            self._dirty.clear()
        self._broadcast("robots", {"robots": changed, "rate": round(self.rate, 1)})

    def snapshot(self) -> dict:
        with self._lock:
            ids = sorted(set(self._robots) | set(self._firing))
            return {"robots": [self._robot_view(r) for r in ids], "feed": list(self._feed), "rate": round(self.rate, 1)}

    # -- subscribers (one per browser tab) -----------------------------------

    def subscribe(self) -> queue.Queue:
        q: queue.Queue = queue.Queue(maxsize=500)
        with self._lock:
            self._subscribers.append(q)
        return q

    def unsubscribe(self, q: queue.Queue) -> None:
        with self._lock:
            if q in self._subscribers:
                self._subscribers.remove(q)

    def _broadcast(self, event: str, data: dict) -> None:
        msg = f"event: {event}\ndata: {json.dumps(data, separators=(',', ':'))}\n\n"
        with self._lock:
            subscribers = list(self._subscribers)
        for q in subscribers:
            try:
                q.put_nowait(msg)
            except queue.Full:
                pass  # a stalled browser tab must not slow the others
