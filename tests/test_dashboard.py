import json

from fleetpulse.dashboard.hub import FleetHub
from fleetpulse.v1 import fleet_pb2 as pb


def events(q):
    out = []
    while not q.empty():
        raw = q.get_nowait()
        name = raw.split("\n")[0].removeprefix("event: ")
        out.append((name, json.loads(raw.split("data: ", 1)[1])))
    return out


def test_hub_tracks_robots_firing_rules_and_feed():
    hub = FleetHub()
    q = hub.subscribe()
    hub.on_sample(pb.TelemetrySample(robot_id="R1", seq=1, battery_pct=15, motor_temp_c=50,
                                     mode=pb.ROBOT_MODE_WORKING, pose=pb.Pose(x_m=10, y_m=5)))
    hub.on_alert(pb.Alert(alert_id="a1", robot_id="R1", rule="battery_low", state=pb.ALERT_STATE_FIRING,
                          severity=pb.SEVERITY_WARNING, message="battery at 15%"))
    hub.on_directive(pb.Directive(robot_id="R1", type=pb.DIRECTIVE_TYPE_RETURN_TO_DOCK, reason="battery_low"))
    hub.flush()

    got = events(q)
    assert [n for n, _ in got] == ["feed", "feed", "robots"]
    assert got[0][1]["severity"] == "WARNING" and got[1][1]["type"] == "RETURN_TO_DOCK"
    [robot] = got[2][1]["robots"]
    assert robot["mode"] == "WORKING" and robot["x"] == 10 and robot["firing"] == {"battery_low": "WARNING"}

    hub.on_alert(pb.Alert(alert_id="a1", robot_id="R1", rule="battery_low", state=pb.ALERT_STATE_RESOLVED))
    snap = hub.snapshot()
    assert snap["robots"][0]["firing"] == {} and len(snap["feed"]) == 3
    hub.flush()
    events(q)
    hub.flush()
    assert events(q)[0][1]["robots"] == []  # nothing changed since the last flush


def test_unsubscribed_or_full_queues_never_block():
    hub = FleetHub()
    q = hub.subscribe()
    for i in range(600):
        hub.on_directive(pb.Directive(robot_id="R1", type=pb.DIRECTIVE_TYPE_RESUME))
    assert q.qsize() == 500
    hub.unsubscribe(q)
    hub.on_directive(pb.Directive(robot_id="R1", type=pb.DIRECTIVE_TYPE_RESUME))
    assert q.qsize() == 500


def test_newer_telemetry_clears_a_stale_heartbeat_lost():
    hub = FleetHub()
    lost = pb.Alert(alert_id="h1", robot_id="R1", rule="heartbeat_lost", state=pb.ALERT_STATE_FIRING,
                    severity=pb.SEVERITY_CRITICAL)
    lost.at.FromMilliseconds(10_000)
    hub.on_alert(lost)
    old = pb.TelemetrySample(robot_id="R1", seq=1)
    old.sampled_at.FromMilliseconds(9_000)       # from before the outage: still offline
    hub.on_sample(old)
    assert hub.snapshot()["robots"][0]["firing"] == {"heartbeat_lost": "CRITICAL"}
    new = pb.TelemetrySample(robot_id="R1", seq=2)
    new.sampled_at.FromMilliseconds(11_000)      # robot is back
    hub.on_sample(new)
    assert hub.snapshot()["robots"][0]["firing"] == {}
