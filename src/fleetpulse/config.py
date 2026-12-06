"""Environment-driven configuration shared by all services (12-factor style)."""
from __future__ import annotations

import os
import socket


def env(name: str, default: str) -> str:
    return os.environ.get(name, default)


def env_int(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


def env_float(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:9092")
TELEMETRY_TOPIC = env("TELEMETRY_TOPIC", "fleet.telemetry")
DIRECTIVES_TOPIC = env("DIRECTIVES_TOPIC", "fleet.directives")
ALERTS_TOPIC = env("ALERTS_TOPIC", "fleet.alerts")
WORKORDERS_TOPIC = env("WORKORDERS_TOPIC", "fleet.workorders")
ALL_TOPICS = [TELEMETRY_TOPIC, DIRECTIVES_TOPIC, ALERTS_TOPIC, WORKORDERS_TOPIC]
TOPIC_PARTITIONS = env_int("TOPIC_PARTITIONS", 6)

# In Kubernetes HOSTNAME is the pod name, which makes a good instance id.
INSTANCE_ID = env("HOSTNAME", socket.gethostname())
