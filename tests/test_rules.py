from fleetpulse.monitor.rules import RuleEngine, Thresholds
from fleetpulse.v1 import fleet_pb2 as pb


class Clock:
    def __init__(self):
        self.t = 0.0

    def __call__(self):
        return self.t


def sample(seq, battery=80.0, temp=50.0, faults=(), robot="R1"):
    return pb.TelemetrySample(robot_id=robot, seq=seq, battery_pct=battery, motor_temp_c=temp, fault_codes=list(faults))


def engine(clock=None):
    ids = iter(f"id{n}" for n in range(1000))
    return RuleEngine(Thresholds(), clock=clock or Clock(), new_id=lambda: next(ids))


def test_healthy_robot_produces_nothing():
    out = engine().observe(sample(1))
    assert out.alerts == [] and out.directives == []


def test_battery_low_fires_once_and_uses_hysteresis():
    e = engine()
    out = e.observe(sample(1, battery=18))
    assert [(a.rule, a.state) for a in out.alerts] == [("battery_low", pb.ALERT_STATE_FIRING)]
    assert [d.type for d in out.directives] == [pb.DIRECTIVE_TYPE_RETURN_TO_DOCK]
    assert e.observe(sample(2, battery=15)).alerts == []        # still low: no duplicate
    assert e.observe(sample(3, battery=25)).alerts == []        # between thresholds: still firing
    resolved = e.observe(sample(4, battery=40)).alerts
    assert [(a.rule, a.state, a.alert_id) for a in resolved] == [("battery_low", pb.ALERT_STATE_RESOLVED, out.alerts[0].alert_id)]


def test_overheat_needs_consecutive_samples():
    e = engine()
    assert e.observe(sample(1, temp=90)).alerts == []
    assert e.observe(sample(2, temp=60)).alerts == []           # streak broken
    e.observe(sample(3, temp=90))
    e.observe(sample(4, temp=91))
    out = e.observe(sample(5, temp=92))
    assert out.alerts[0].rule == "motor_overheat" and out.alerts[0].severity == pb.SEVERITY_CRITICAL
    assert out.directives[0].type == pb.DIRECTIVE_TYPE_REDUCE_SPEED
    assert e.observe(sample(6, temp=75)).alerts == []           # not cool enough yet
    out = e.observe(sample(7, temp=65))
    assert out.alerts[0].state == pb.ALERT_STATE_RESOLVED and out.directives[0].type == pb.DIRECTIVE_TYPE_RESUME


def test_fault_triggers_safe_stop_then_resume():
    e = engine()
    out = e.observe(sample(1, faults=["E-DRIVE-STALL"]))
    assert out.directives[0].type == pb.DIRECTIVE_TYPE_SAFE_STOP and "E-DRIVE-STALL" in out.alerts[0].message
    out = e.observe(sample(2))
    assert out.directives[0].type == pb.DIRECTIVE_TYPE_RESUME


def test_heartbeat_lost_and_recovered():
    clock = Clock()
    e = engine(clock)
    e.observe(sample(1))
    clock.t = 5
    assert e.check_heartbeats().alerts == []
    clock.t = 12
    lost = e.check_heartbeats().alerts
    assert lost[0].rule == "heartbeat_lost" and lost[0].state == pb.ALERT_STATE_FIRING
    assert e.check_heartbeats().alerts == []                    # fires once
    back = e.observe(sample(2)).alerts
    assert back[0].rule == "heartbeat_lost" and back[0].state == pb.ALERT_STATE_RESOLVED


def test_replayed_samples_are_ignored_but_reboot_is_accepted():
    e = engine()
    e.observe(sample(5))
    assert e.observe(sample(5, battery=10)).alerts == []        # duplicate delivery
    assert e.observe(sample(3, battery=10)).alerts == []        # stale
    assert e.observe(sample(1, battery=10)).alerts[0].rule == "battery_low"  # robot rebooted


def test_forget_drops_state_after_rebalance():
    clock = Clock()
    e = engine(clock)
    e.observe(sample(1, robot="R1"))
    e.forget({"R1"})
    clock.t = 60
    assert e.check_heartbeats().alerts == []
