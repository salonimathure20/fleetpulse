"""Simulate a fleet of mobile robots streaming telemetry and obeying directives.

Each robot patrols its own straight lane across the warehouse floor, holds one
bidirectional StreamTelemetry call, and reconnects with backoff if it drops.
Robots get roles (assigned in order, repeating) so every rule fires, spread out
enough to follow live:

  AMR-001  dropout   network dropout ~60 s in, 15 s of silence      -> heartbeat_lost
  AMR-002  hot motor motor slowly overheats at full speed            -> motor_overheat, REDUCE_SPEED / RESUME
  AMR-003  flaky     occasional drive faults (robot stops itself)    -> fault_active, SAFE_STOP / RESUME
  AMR-004  battery   starts low, so it is sent to charge early       -> battery_low, RETURN_TO_DOCK
  AMR-005  healthy   the baseline; drains slowly like everyone else

    python -m fleetpulse.tools.robots --target localhost:50061 --robots 5 --duration 300
"""
from __future__ import annotations

import argparse
import random
import threading
import time
from collections import Counter

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

from fleetpulse.v1 import fleet_pb2 as pb
from fleetpulse.v1 import fleet_pb2_grpc as pb_grpc

FAULTS = ["E-DRIVE-STALL", "E-LIDAR-TIMEOUT", "E-BUMPER-HIT", "E-ENCODER-SLIP"]
MODE = {m: pb.RobotMode.Name(m).removeprefix("ROBOT_MODE_") for m in pb.RobotMode.values()}
ROLES = ["dropout", "hot motor", "flaky", "battery", "healthy"]
# Starting charge is chosen so each robot runs low at a different time (~0.5 %/s drain):
# AMR-004 ~20 s, AMR-005 ~100 s, AMR-001 ~150 s, AMR-003 ~3:15, AMR-002 ~3:30.
START_BATTERY = {"dropout": 88.0, "hot motor": 100.0, "flaky": 100.0, "battery": 30.0, "healthy": 70.0}

# Physics per tick (one sample, 0.5 s by default). Deliberately slow so a
# person watching the dashboard can follow each incident.
CRUISE_MPS = 1.5          # patrol speed; REDUCE_SPEED halves it
RETURN_MPS = 3.0          # driving back to the dock
DRAIN_PER_TICK = 0.25     # % battery while working at full speed (~0.5 %/s)
CHARGE_PER_TICK = 2.0     # % battery while docked (~4 %/s)
HEAT_RATE = 0.03          # how fast motor temp approaches its target
FIRST_FAULT_S = 45.0      # flaky robot's first fault, then one every 45-65 s


class Robot:
    FLOOR_W, FLOOR_H, DOCK_X = 80.0, 40.0, 4.0   # metres; chargers line the left wall
    LANE_MIN_X, LANE_MAX_X = 14.0, 76.0

    def __init__(self, robot_id: str, rng: random.Random, *, role: str, lane_y: float, start_x: float,
                 dropout_at: float | None = None, interval: float = 0.5):
        self.id, self.rng, self.role = robot_id, rng, role
        self.hot, self.flaky = role == "hot motor", role == "flaky"
        self.dropout_at = dropout_at
        self.dt = interval
        self.lock = threading.Lock()
        self.seq = 0
        self.battery = START_BATTERY.get(role, 90.0)
        self.temp = 45.0
        self.mode = pb.ROBOT_MODE_WORKING
        self.speed_factor = 1.0
        self.faults: list[str] = []
        self.fault_ticks = 0
        self.ticks = 0
        self.next_fault_tick = int(FIRST_FAULT_S / interval)
        self.lane_y = lane_y
        self.dock = (self.DOCK_X, lane_y)          # each lane ends at its own charger
        self.x, self.y = start_x, lane_y
        self.heading = 0.0 if rng.random() < 0.5 else 180.0
        self.directives: Counter = Counter()

    # -- physics ----------------------------------------------------------

    def tick(self) -> pb.TelemetrySample:
        r = self.rng
        with self.lock:
            speed = 0.0
            if self.mode == pb.ROBOT_MODE_WORKING:
                speed = CRUISE_MPS * self.speed_factor
                self.battery -= DRAIN_PER_TICK * self.speed_factor
                target = 40 + ((95 if self.hot else 58) - 40) * self.speed_factor
                self._patrol(speed)
                if self.flaky and self.ticks >= self.next_fault_tick:
                    self.faults, self.fault_ticks = [r.choice(FAULTS)], r.randint(12, 18)  # 6-9 s
                    self.next_fault_tick = self.ticks + int(r.uniform(45, 65) / self.dt)
                    self.mode = pb.ROBOT_MODE_SAFE_STOP  # robots stop themselves on a fault
            elif self.mode == pb.ROBOT_MODE_RETURNING:
                speed = RETURN_MPS
                self.battery -= DRAIN_PER_TICK / 2
                target = 50
                if self._drive_to_dock(speed):
                    self.mode = pb.ROBOT_MODE_CHARGING
            elif self.mode == pb.ROBOT_MODE_CHARGING:
                self.battery += CHARGE_PER_TICK
                target = 35
                if self.battery >= 95:
                    self.mode = pb.ROBOT_MODE_WORKING
                    self.heading = 0.0  # back out along the lane
            else:  # SAFE_STOP
                target = 35
            if self.fault_ticks > 0:
                self.fault_ticks -= 1
                if self.fault_ticks == 0:
                    self.faults = []

            self.battery = max(0.0, min(100.0, self.battery))
            self.temp += (target - self.temp) * HEAT_RATE + r.gauss(0, 0.3)
            self.seq += 1
            self.ticks += 1
            ts = Timestamp()
            ts.GetCurrentTime()
            return pb.TelemetrySample(
                robot_id=self.id, seq=self.seq, sampled_at=ts, battery_pct=round(self.battery, 1),
                motor_temp_c=round(self.temp, 1), speed_mps=round(speed, 2), mode=self.mode,
                fault_codes=self.faults, pose=pb.Pose(x_m=self.x, y_m=self.y, heading_deg=self.heading),
            )

    def _patrol(self, speed: float) -> None:
        """Drive straight along the lane, turning around at each end."""
        step = speed * self.dt
        if self.x < self.LANE_MIN_X:      # just left the dock: head out first
            self.heading = 0.0
        self.x += step if self.heading == 0.0 else -step
        if self.x >= self.LANE_MAX_X:
            self.x, self.heading = self.LANE_MAX_X, 180.0
        elif self.x <= self.LANE_MIN_X and self.heading == 180.0:
            self.x, self.heading = self.LANE_MIN_X, 0.0

    def _drive_to_dock(self, speed: float) -> bool:
        """Straight back along the lane to this robot's charger."""
        self.heading = 180.0
        self.x -= speed * self.dt
        if self.x <= self.dock[0]:
            self.x = self.dock[0]
            return True
        return False

    def apply(self, d: pb.Directive) -> None:
        with self.lock:
            self.directives[pb.DirectiveType.Name(d.type).removeprefix("DIRECTIVE_TYPE_")] += 1
            if d.type == pb.DIRECTIVE_TYPE_RETURN_TO_DOCK and self.mode == pb.ROBOT_MODE_WORKING:
                self.mode = pb.ROBOT_MODE_RETURNING
            elif d.type == pb.DIRECTIVE_TYPE_REDUCE_SPEED:
                self.speed_factor = 0.5
            elif d.type == pb.DIRECTIVE_TYPE_SAFE_STOP:
                self.mode = pb.ROBOT_MODE_SAFE_STOP
            elif d.type == pb.DIRECTIVE_TYPE_RESUME:
                self.speed_factor = 1.0
                if self.mode == pb.ROBOT_MODE_SAFE_STOP and not self.faults:
                    self.mode = pb.ROBOT_MODE_WORKING
            mode = MODE[self.mode]
        print(f"  <- {self.id} {pb.DirectiveType.Name(d.type).removeprefix('DIRECTIVE_TYPE_'):<15} "
              f"({d.reason}) now {mode}", flush=True)


def run_robot(robot: Robot, target: str, interval: float, start: float, deadline: float) -> None:
    channel = grpc.insecure_channel(target)
    stub = pb_grpc.TelemetryServiceStub(channel)
    backoff = 0.5

    def samples():
        dropped = False
        while time.monotonic() < deadline:
            if robot.dropout_at and not dropped and time.monotonic() - start > robot.dropout_at:
                dropped = True
                print(f"  !! {robot.id} network dropout (15s of silence)", flush=True)
                time.sleep(15)
            yield robot.tick()
            time.sleep(interval)

    while time.monotonic() < deadline:
        try:
            for directive in stub.StreamTelemetry(samples()):
                robot.apply(directive)
            backoff = 0.5
        except grpc.RpcError as exc:
            if time.monotonic() >= deadline:
                break
            print(f"  !! {robot.id} stream error {exc.code().name}, reconnecting in {backoff:.1f}s", flush=True)
            time.sleep(backoff)
            backoff = min(backoff * 2, 8)
    channel.close()


def build_fleet(n: int, seed: int, interval: float, dropout_at: float) -> list[Robot]:
    rng = random.Random(seed)
    margin = 6.0
    gap = (Robot.FLOOR_H - 2 * margin) / max(1, n - 1)
    span = Robot.LANE_MAX_X - Robot.LANE_MIN_X
    robots = []
    for i in range(1, n + 1):
        role = ROLES[(i - 1) % len(ROLES)]
        robots.append(Robot(
            f"AMR-{i:03d}", random.Random(rng.random()), role=role,
            lane_y=round(margin + (i - 1) * gap, 2) if n > 1 else Robot.FLOOR_H / 2,
            start_x=Robot.LANE_MIN_X + span * ((i * 0.37) % 1.0),   # spread starting points
            dropout_at=dropout_at if role == "dropout" else None, interval=interval,
        ))
    return robots


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--target", default="localhost:50061", help="ingest service address")
    ap.add_argument("--robots", type=int, default=5)
    ap.add_argument("--duration", type=float, default=300, help="seconds to run")
    ap.add_argument("--interval", type=float, default=0.5, help="seconds between samples")
    ap.add_argument("--dropout-at", type=float, default=60, help="seconds until the dropout robot goes silent")
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()

    robots = build_fleet(args.robots, args.seed, args.interval, args.dropout_at)
    print(f"{len(robots)} robots -> {args.target} for {args.duration:.0f}s", flush=True)
    for r in robots:
        print(f"  {r.id}  lane y={r.lane_y:>4.1f} m  role: {r.role}", flush=True)

    start = time.monotonic()
    deadline = start + args.duration
    threads = [threading.Thread(target=run_robot, args=(r, args.target, args.interval, start, deadline)) for r in robots]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    print("\n=== fleet summary ===")
    print(f"{'robot':<9} {'role':<10} {'samples':>7} {'battery':>8} {'temp':>6}  mode        directives")
    for r in robots:
        print(f"{r.id:<9} {r.role:<10} {r.seq:>7} {r.battery:>7.0f}% {r.temp:>5.0f}C  {MODE[r.mode]:<11} "
              f"{dict(r.directives) or '-'}")


if __name__ == "__main__":
    main()
