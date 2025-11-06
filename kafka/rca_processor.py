#!/usr/bin/env python3
import json
import time
import signal
import os
from datetime import datetime, timezone, timedelta
from kafka import KafkaConsumer, KafkaProducer

"""
RCA processor:
- Consumes normalized events from 'alarms'
- Maintains a short-lived state of host health and dependencies
- Correlates: if a parent host is DOWN/major, suppress children service alarms
- Emits root cause to 'rca_results' and marks child alarms as 'suppressed_by'
- Suitable for lab: dependency map is static JSON or env var path
"""


DEPENDENCY_FILE = os.environ.get("RCA_DEPENDENCIES_FILE", "/opt/rca-platform/config/dependencies.json")
WINDOW_SECONDS = int(os.environ.get("RCA_WINDOW_SECONDS", "600"))


class State:
    def __init__(self):
        self.host_state = {}
        self.dep_map = {}
        self.load_dependencies()

    def load_dependencies(self):
        try:
            with open(DEPENDENCY_FILE, "r") as f:
                data = json.load(f)
            self.dep_map = data
        except Exception:
            self.dep_map = {}

    def update_host(self, host, severity, ts):
        self.host_state[host] = {"severity": severity, "last_ts": ts}

    def is_parent_down(self, child_host, now_ts):
        parent = self.dep_map.get(child_host)
        if not parent:
            return (False, None)
        parent_info = self.host_state.get(parent)
        if not parent_info:
            return (False, None)
        if now_ts - parent_info["last_ts"] > timedelta(seconds=WINDOW_SECONDS):
            return (False, None)
        return (parent_info["severity"] in ["major"], parent)


def normalize_event(raw):
    event = dict(raw)
    try:
        event["_ts"] = datetime.fromisoformat(event["timestamp"].replace("Z", "")).astimezone(timezone.utc)
    except Exception:
        event["_ts"] = datetime.now(timezone.utc)
    event["host"] = event.get("host") or "unknown"
    event["severity"] = event.get("severity", "warning")
    return event


def main():
    state = State()
    consumer = KafkaConsumer(
        "alarms",
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        enable_auto_commit=True,
        group_id="rca-processor",
        auto_offset_reset="latest",
        max_poll_interval_ms=300000,
    )
    producer = KafkaProducer(
        bootstrap_servers=os.environ.get("KAFKA_BOOTSTRAP", "localhost:9092"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        retries=3,
        linger_ms=10,
    )

    running = True

    def _stop(sig, frame):
        nonlocal running
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    while running:
        polled = consumer.poll(timeout_ms=500, max_records=50)
        for msg_list in polled.values():
            for rec in msg_list:
                evt = normalize_event(rec.value)
                now_ts = evt.get("_ts", datetime.now(timezone.utc))
                host = evt["host"]
                sev = evt["severity"]

                if evt["source"] == "nagios" and evt.get("service") in (None, "", "HOST"):
                    state.update_host(host, sev, now_ts)
                elif evt["source"] == "snmp":
                    if sev in ["major"]:
                        state.update_host(host, sev, now_ts)

                suppressed = False
                suppressed_by = None
                is_down, parent = state.is_parent_down(host, now_ts)
                if is_down and (evt.get("service") not in (None, "", "HOST")):
                    suppressed = True
                    suppressed_by = parent

                result = {
                    "rca_timestamp": datetime.now(timezone.utc).isoformat(),
                    "original_event": {
                        "source": evt["source"],
                        "host": host,
                        "service": evt.get("service"),
                        "severity": sev,
                        "state": evt.get("state"),
                        "output": evt.get("output"),
                        "timestamp": evt.get("timestamp"),
                    },
                    "correlated": {
                        "suppressed": suppressed,
                        "suppressed_by": suppressed_by,
                        "root_cause": suppressed_by if suppressed else (host if sev in ["major"] and evt.get("service") in (None, "", "HOST") else None),
                    },
                }
                producer.send("rca_results", result)
        time.sleep(0.2)

    producer.flush(5)


if __name__ == "__main__":
    main()


