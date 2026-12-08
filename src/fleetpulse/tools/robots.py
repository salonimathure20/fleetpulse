"""Simulate a fleet of mobile robots streaming telemetry and obeying directives.

Each robot holds one bidirectional StreamTelemetry call and reconnects with
backoff if it drops. Some robots are given problems so every rule fires:
  - a few have a degrading motor that overheats at full speed
  - a few are "flaky" and occasionally report drive faults
  - one goes silent for 15 s partway through (network dropout)
  - batteries drain while working, so robots get sent to charge

    python -m fleetpulse.tools.robots --target localhost:50061 --robots 12 --duration 120
"""
from __future__ import annotations

import argparse
import math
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


class Robot:
    FLOOR_W, FLOOR_H, DOCK_X = 80.0, 40.0, 4.0   # metres; chargers line the left wall

    def __init__(self, robot_id: str, rng: random.Random, *, hot: bool, flaky: bool, dropout_at: float | None,
                 dock_y: float = 20.0):
        self.id = robot_id
        self.rng = rng
        self.hot, self.flaky, self.dropout_at = hot, flaky, dropout_at
        self.lock = threading.Lock()
        self.seq = 0
        self.battery = rng.uniform(35, 100)
        self.temp = rng.uniform(40, 50)
        self.mode = pb.ROBOT_MODE_WORKING
        self.speed_factor = 1.0
        self.faults: list[str] = []
        self.fault_ticks = 0
        self.dock = (self.DOCK_X, dock_y)
        self.x, self.y, self.heading = rng.uniform(14, 76), rng.uniform(3, 37), rng.uniform(0, 360)
        self.directives: Counter = Counter()

    # -- physics ----------------------------------------------------------

    def tick(self) -> pb.TelemetrySample:
        r = self.rng
        with self.lock:
            speed = 0.0
            if self.mode == pb.ROBOT_MODE_WORKING:
                speed = 1.5 * self.speed_factor
                self.battery -= 0.6 * self.speed_factor
                target = 40 + ((95 if self.hot else 58) - 40) * self.speed_factor
                if self.flaky and r.random() < 0.03:
                    self.faults, self.fault_ticks = [r.choice(FAULTS)], r.randint(4, 8)
                    self.mode = pb.ROBOT_MODE_SAFE_STOP  # robots stop themselves on a fault
            elif self.mode == pb.ROBOT_MODE_RETURNING:
                speed = 3.0
                self.battery -= 0.3
                target = 50
                if self._drive_to_dock(speed):
                    self.mode = pb.ROBOT_MODE_CHARGING
            elif self.mode == pb.ROBOT_MODE_CHARGING:
                self.battery += 4.0
                target = 35
                if self.battery >= 95:
                    self.mode = pb.ROBOT_MODE_WORKING
                    self.heading = r.uniform(-60, 60)  # drive back out onto the floor
            else:  # SAFE_STOP
                target = 35
            if self.fault_ticks > 0:
                self.fault_ticks -= 1
                if self.fault_ticks == 0:
                    self.faults = []

            self.battery = max(0.0, min(100.0, self.battery))
            self.temp += (target - self.temp) * 0.2 + r.gauss(0, 0.8)
            if self.mode == pb.ROBOT_MODE_WORKING:
                self._wander(speed, r)
            self.seq += 1
            ts = Timestamp()
            ts.GetCurrentTime()
            return pb.TelemetrySample(
                robot_id=self.id, seq=self.seq, sampled_at=ts, battery_pct=round(self.battery, 1),
                motor_temp_c=round(self.temp, 1), speed_mps=round(speed, 2), mode=self.mode,
                fault_codes=self.faults, pose=pb.Pose(x_m=self.x, y_m=self.y, heading_deg=self.heading),
            )

    def _wander(self, speed: float, r: random.Random) -> None:
        """Drive the aisles: mostly straight, gentle turns, bounce off walls and the dock zone."""
        self.heading = (self.heading + r.gauss(0, 10)) % 360
        step = speed * 0.5
        nx = self.x + step * math.cos(math.radians(self.heading))
        ny = self.y + step * math.sin(math.radians(self.heading))
        if not 12 <= nx <= self.FLOOR_W - 2:
            self.heading = (180 - self.heading) % 360
            nx = min(max(nx, 12), self.FLOOR_W - 2)
        if not 2 <= ny <= self.FLOOR_H - 2:
            self.heading = (-self.heading) % 360
            ny = min(max(ny, 2), self.FLOOR_H - 2)
        self.x, self.y = nx, ny

    def _drive_to_dock(self, speed: float) -> bool:
        dx, dy = self.dock[0] - self.x, self.dock[1] - self.y
        dist = math.hypot(dx, dy)
        step = speed * 0.5
        self.heading = math.degrees(math.atan2(dy, dx)) % 360
        if dist <= step:
            self.x, self.y = self.dock
            return True
        self.x += dx / dist * step
        self.y += dy / dist * step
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
              f"({d.reason}) now {mode}")


def run_robot(robot: Robot, target: str, interval: float, start: float, deadline: float) -> None:
    channel = grpc.insecure_channel(target)
    stub = pb_grpc.TelemetryServiceStub(channel)
    backoff = 0.5

    def samples():
        dropped = False
        while time.monotonic() < deadline:
            if robot.dropout_at and not dropped and time.monotonic() - start > robot.dropout_at:
                dropped = True
                print(f"  !! {robot.id} network dropout (15s of silence)")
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
            print(f"  !! {robot.id} stream error {exc.code().name}, reconnecting in {backoff:.1f}s")
            time.sleep(backoff)
            backoff = min(backoff * 2, 8)
    channel.close()


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--target", default="localhost:50061", help="ingest service address")
    ap.add_argument("--robots", type=int, default=12)
    ap.add_argument("--duration", type=float, default=120, help="seconds to run")
    ap.add_argument("--interval", type=float, default=0.5, help="seconds between samples")
    ap.add_argument("--seed", type=int, default=7)
    args = ap.parse_args()

    rng = random.Random(args.seed)
    robots = [
        Robot(f"AMR-{i:03d}", random.Random(rng.random()), hot=(i % 5 == 2), flaky=(i % 4 == 3),
              dropout_at=20.0 if i == 1 else None,
              dock_y=2 + (i - 1) * 36 / max(1, args.robots - 1))
        for i in range(1, args.robots + 1)
    ]
    print(f"{len(robots)} robots -> {args.target} for {args.duration:.0f}s "
          f"(hot motors: {[r.id for r in robots if r.hot]}, flaky: {[r.id for r in robots if r.flaky]})")

    start = time.monotonic()
    deadline = start + args.duration
    threads = [threading.Thread(target=run_robot, args=(r, args.target, args.interval, start, deadline)) for r in robots]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    print("\n=== fleet summary ===")
    print(f"{'robot':<9} {'samples':>7} {'battery':>8} {'temp':>6}  mode        directives")
    for r in robots:
        print(f"{r.id:<9} {r.seq:>7} {r.battery:>7.0f}% {r.temp:>5.0f}C  {MODE[r.mode]:<11} {dict(r.directives) or '-'}")


if __name__ == "__main__":
    main()
