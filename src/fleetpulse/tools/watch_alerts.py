"""Live alert feed via the MaintenanceService.WatchAlerts server stream.

    python -m fleetpulse.tools.watch_alerts --target localhost:50063 [--robot AMR-002]
"""
from __future__ import annotations

import argparse

import grpc

from fleetpulse.v1 import fleet_pb2 as pb
from fleetpulse.v1 import fleet_pb2_grpc as pb_grpc


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--target", default="localhost:50063", help="maintenance service address")
    ap.add_argument("--robot", default="", help="only show this robot")
    args = ap.parse_args()

    channel = grpc.insecure_channel(args.target)
    grpc.channel_ready_future(channel).result(timeout=30)
    stub = pb_grpc.MaintenanceServiceStub(channel)
    print(f"watching alerts on {args.target} (Ctrl-C to stop)")
    try:
        for a in stub.WatchAlerts(pb.WatchAlertsRequest(robot_id=args.robot)):
            state = pb.AlertState.Name(a.state).removeprefix("ALERT_STATE_")
            sev = pb.Severity.Name(a.severity).removeprefix("SEVERITY_") if a.state == pb.ALERT_STATE_FIRING else ""
            print(f"{a.at.ToDatetime():%H:%M:%S} {state:<8} {sev:<8} {a.robot_id:<8} {a.rule:<15} {a.message}")
    except KeyboardInterrupt:
        pass
    finally:
        open_orders = stub.ListWorkOrders(pb.ListWorkOrdersRequest(open_only=True)).work_orders
        print(f"\nopen work orders: {len(open_orders)}")
        for wo in open_orders:
            print(f"  {wo.work_order_id}  {wo.robot_id:<8} {wo.rule:<15} x{wo.occurrences}  {wo.summary}")
        channel.close()


if __name__ == "__main__":
    main()
