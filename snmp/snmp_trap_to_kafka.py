#!/usr/bin/env python3
import sys
import json
import re
from datetime import datetime, timezone
from kafka import KafkaProducer

"""
snmptrapd handler (traphandle default ...)
Reads trap lines from stdin (format provided by net-snmp), parses common fields:
- host (sender), severity (if available via enterprise-specific OIDs; fallback 'warning')
- timestamp (ingest time), varbinds
Publishes normalized event to Kafka topic 'alarms'
"""


def parse_trap(stdin_text: str):
    lines = [ln.strip() for ln in stdin_text.splitlines() if ln.strip()]
    sender = "unknown"
    varbinds = {}
    for ln in lines:
        if ln.lower().startswith("received trap from"):
            m = re.search(r"from\s+([0-9a-fA-F\.:]+)", ln)
            if m:
                sender = m.group(1)
        else:
            if "=" in ln:
                k, v = ln.split("=", 1)
                varbinds[k.strip()] = v.strip()

    sev = "warning"
    for k, v in varbinds.items():
        if re.search(r"severity", k, re.I) or re.search(r"severity", v, re.I):
            if re.search(r"critical|major", v, re.I):
                sev = "major"
            elif re.search(r"minor|warning", v, re.I):
                sev = "minor" if "minor" in v.lower() else "warning"
            elif re.search(r"clear|ok", v, re.I):
                sev = "clear"

    event = {
        "source": "snmp",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "host": sender,
        "service": None,
        "state": "TRAP",
        "severity": sev,
        "output": json.dumps(varbinds)[:2048],
        "attempt": 1,
        "max_attempts": 1,
        "suppression_hint": False,
    }
    return event


def main():
    data = sys.stdin.read()
    evt = parse_trap(data)
    producer = KafkaProducer(
        bootstrap_servers="localhost:9092",
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=3,
        linger_ms=10,
    )
    producer.send("alarms", evt)
    producer.flush(5)


if __name__ == "__main__":
    main()


