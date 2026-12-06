"""Health rules evaluated per robot (pure logic, no I/O).

Each rule is a small state machine: it FIRES once when a condition holds and
RESOLVES once when it clears. Resolution uses a different threshold than firing
(hysteresis), so a value hovering at the limit doesn't flap.

| rule            | fires when                         | resolves when        | directive on fire / resolve |
|-----------------|------------------------------------|----------------------|-----------------------------|
| battery_low     | battery < 20 %                     | battery >= 35 %      | RETURN_TO_DOCK / -          |
| motor_overheat  | temp > 85 C for 3 samples in a row | temp < 70 C          | REDUCE_SPEED / RESUME       |
| fault_active    | robot reports any fault code       | fault list is empty  | SAFE_STOP / RESUME          |
| heartbeat_lost  | no sample for 10 s                 | next sample arrives  | - / -                       |
"""
from __future__ import annotations

import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass, field

from google.protobuf.timestamp_pb2 import Timestamp

from fleetpulse.v1 import fleet_pb2 as pb


@dataclass(frozen=True)
class Thresholds:
    battery_low_pct: float = 20.0
    battery_ok_pct: float = 35.0
    overheat_c: float = 85.0
    overheat_samples: int = 3
    cooled_c: float = 70.0
    heartbeat_timeout_s: float = 10.0


@dataclass
class Outputs:
    alerts: list[pb.Alert] = field(default_factory=list)
    directives: list[pb.Directive] = field(default_factory=list)

    def extend(self, other: Outputs) -> None:
        self.alerts += other.alerts
        self.directives += other.directives


@dataclass
class _RobotState:
    last_seq: int = 0
    last_seen: float = 0.0
    hot_streak: int = 0
    firing: dict[str, str] = field(default_factory=dict)  # rule -> alert_id


def _now_ts() -> Timestamp:
    ts = Timestamp()
    ts.GetCurrentTime()
    return ts


class RuleEngine:
    def __init__(
        self,
        thresholds: Thresholds = Thresholds(),
        clock: Callable[[], float] = time.monotonic,
        new_id: Callable[[], str] = lambda: uuid.uuid4().hex,
    ) -> None:
        self.t = thresholds
        self._clock = clock
        self._new_id = new_id
        self._robots: dict[str, _RobotState] = {}

    # -- inputs ----------------------------------------------------------

    def observe(self, s: pb.TelemetrySample) -> Outputs:
        st = self._robots.setdefault(s.robot_id, _RobotState())
        # Kafka delivery is at-least-once: drop replays. seq 1 means the robot rebooted.
        if s.seq <= st.last_seq and s.seq != 1:
            return Outputs()
        st.last_seq = s.seq
        # Liveness uses our own clock, not the robot's, so robot clock skew can't hide an outage.
        st.last_seen = self._clock()

        out = Outputs()
        out.extend(self._resolve(s.robot_id, st, "heartbeat_lost", "telemetry resumed"))

        if s.battery_pct < self.t.battery_low_pct:
            out.extend(self._fire(s.robot_id, st, "battery_low", pb.SEVERITY_WARNING, s.battery_pct,
                                  f"battery at {s.battery_pct:.0f}%", pb.DIRECTIVE_TYPE_RETURN_TO_DOCK))
        elif s.battery_pct >= self.t.battery_ok_pct:
            out.extend(self._resolve(s.robot_id, st, "battery_low", f"battery recovered to {s.battery_pct:.0f}%"))

        st.hot_streak = st.hot_streak + 1 if s.motor_temp_c > self.t.overheat_c else 0
        if st.hot_streak >= self.t.overheat_samples:
            out.extend(self._fire(s.robot_id, st, "motor_overheat", pb.SEVERITY_CRITICAL, s.motor_temp_c,
                                  f"motor at {s.motor_temp_c:.0f}C for {st.hot_streak} samples",
                                  pb.DIRECTIVE_TYPE_REDUCE_SPEED))
        elif s.motor_temp_c < self.t.cooled_c:
            out.extend(self._resolve(s.robot_id, st, "motor_overheat", f"motor cooled to {s.motor_temp_c:.0f}C",
                                     pb.DIRECTIVE_TYPE_RESUME))

        if s.fault_codes:
            out.extend(self._fire(s.robot_id, st, "fault_active", pb.SEVERITY_CRITICAL, len(s.fault_codes),
                                  "faults: " + ",".join(s.fault_codes), pb.DIRECTIVE_TYPE_SAFE_STOP))
        else:
            out.extend(self._resolve(s.robot_id, st, "fault_active", "faults cleared", pb.DIRECTIVE_TYPE_RESUME))
        return out

    def check_heartbeats(self) -> Outputs:
        out = Outputs()
        now = self._clock()
        for robot_id, st in self._robots.items():
            silent = now - st.last_seen
            if silent > self.t.heartbeat_timeout_s:
                out.extend(self._fire(robot_id, st, "heartbeat_lost", pb.SEVERITY_CRITICAL, silent,
                                      f"no telemetry for {silent:.0f}s"))
        return out

    def forget(self, robot_ids: set[str]) -> None:
        """Drop robots whose partitions moved to another replica after a rebalance."""
        for r in robot_ids:
            self._robots.pop(r, None)

    def firing(self, robot_id: str) -> dict[str, str]:
        st = self._robots.get(robot_id)
        return dict(st.firing) if st else {}

    # -- transitions -----------------------------------------------------

    def _fire(self, robot_id: str, st: _RobotState, rule: str, severity: int, value: float,
              message: str, directive: int | None = None) -> Outputs:
        if rule in st.firing:
            return Outputs()
        alert_id = self._new_id()
        st.firing[rule] = alert_id
        out = Outputs(alerts=[pb.Alert(alert_id=alert_id, robot_id=robot_id, rule=rule, severity=severity,
                                       state=pb.ALERT_STATE_FIRING, message=message, value=value, at=_now_ts())])
        if directive:
            out.directives.append(self._directive(robot_id, directive, f"{rule}: {message}"))
        return out

    def _resolve(self, robot_id: str, st: _RobotState, rule: str, message: str,
                 directive: int | None = None) -> Outputs:
        alert_id = st.firing.pop(rule, None)
        if alert_id is None:
            return Outputs()
        out = Outputs(alerts=[pb.Alert(alert_id=alert_id, robot_id=robot_id, rule=rule,
                                       state=pb.ALERT_STATE_RESOLVED, message=message, at=_now_ts())])
        if directive:
            out.directives.append(self._directive(robot_id, directive, f"{rule} resolved"))
        return out

    def _directive(self, robot_id: str, kind: int, reason: str) -> pb.Directive:
        return pb.Directive(directive_id=self._new_id(), robot_id=robot_id, type=kind, reason=reason, issued_at=_now_ts())
