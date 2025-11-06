#!/usr/bin/env python3
import os
import json
import sys
from datetime import datetime, timezone
from kafka import KafkaProducer

"""
Nagios event handler
- Reads Nagios-provided environment vars for host/service alerts
- Pushes a normalized alarm event to Kafka topic 'alarms'
- Includes suppression_hint when parent host is DOWN (for downstream use)
"""


def get_env(var, default=""):
    return os.environ.get(var, default)


def build_event():
    now_iso = datetime.now(timezone.utc).isoformat()
    event = {
        "source": "nagios",
        "timestamp": now_iso,
        "host": get_env("NAGIOS_HOSTNAME") or get_env("NAGIOS_HOSTALIAS") or "unknown",
        "service": get_env("NAGIOS_SERVICEDESC") or None,
        "state": get_env("NAGIOS_SERVICESTATE") or get_env("NAGIOS_HOSTSTATE") or "UNKNOWN",
        "state_type": get_env("NAGIOS_STATETYPE") or "HARD",
        "output": get_env("NAGIOS_SERVICEOUTPUT") or get_env("NAGIOS_HOSTOUTPUT") or "",
        "attempt": int(get_env("NAGIOS_SERVICEATTEMPT", "1")),
        "max_attempts": int(get_env("NAGIOS_MAXSERVICEATTEMPTS", get_env("NAGIOS_MAXHOSTATTEMPTS", "1"))),
        "host_state": get_env("NAGIOS_HOSTSTATE") or None,
        "host_address": get_env("NAGIOS_HOSTADDRESS") or None,
        "suppression_hint": True if (get_env("NAGIOS_HOSTSTATE") == "DOWN") else False,
    }
    nagios_to_sev = {
        "CRITICAL": "major",
        "DOWN": "major",
        "WARNING": "minor",
        "UNKNOWN": "warning",
        "OK": "clear",
        "UP": "clear",
    }
    state = event["state"]
    event["severity"] = nagios_to_sev.get(state, "warning")
    return event


def main():
    try:
        producer = KafkaProducer(
            bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
            retries=3,
            linger_ms=10,
        )
        evt = build_event()
        producer.send("alarms", evt)
        producer.flush(5)
    except Exception as e:
        print(f"handler_error={e}", file=sys.stderr)
        sys.exit(2)


if __name__ == "__main__":
    main()


