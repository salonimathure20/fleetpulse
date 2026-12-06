"""Single-line, key=value logging that is easy to grep in `kubectl logs`."""
from __future__ import annotations

import logging
import os


def setup(service: str) -> logging.Logger:
    logging.basicConfig(
        level=os.environ.get("LOG_LEVEL", "INFO"),
        format=f"%(asctime)s level=%(levelname)s service={service} %(message)s",
    )
    return logging.getLogger(service)
