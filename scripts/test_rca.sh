#!/usr/bin/env bash
# End-to-end test script for RCA platform
# This script tests the complete workflow: SNMP trap -> Kafka -> RCA correlation

set -euo pipefail

KAFKA_HOME="/opt/kafka"
BOOTSTRAP="localhost:9092"

echo "=== RCA Platform End-to-End Test ==="
echo ""

# Check if Kafka is running
echo "[1/6] Checking Kafka services..."
if ! systemctl is-active --quiet kafka; then
    echo "ERROR: Kafka service is not running. Start with: sudo systemctl start kafka"
    exit 1
fi
if ! systemctl is-active --quiet zookeeper; then
    echo "ERROR: Zookeeper service is not running. Start with: sudo systemctl start zookeeper"
    exit 1
fi
echo "✓ Kafka and Zookeeper are running"

# Check if RCA processor is running
echo "[2/6] Checking RCA processor..."
if ! systemctl is-active --quiet rca-processor; then
    echo "ERROR: RCA processor is not running. Start with: sudo systemctl start rca-processor"
    exit 1
fi
echo "✓ RCA processor is running"

# Check if topics exist
echo "[3/6] Verifying Kafka topics..."
if ! "$KAFKA_HOME/bin/kafka-topics.sh" --list --bootstrap-server "$BOOTSTRAP" | grep -q "alarms"; then
    echo "Creating 'alarms' topic..."
    "$KAFKA_HOME/bin/kafka-topics.sh" --create --topic alarms --bootstrap-server "$BOOTSTRAP" --partitions 1 --replication-factor 1
fi
if ! "$KAFKA_HOME/bin/kafka-topics.sh" --list --bootstrap-server "$BOOTSTRAP" | grep -q "rca_results"; then
    echo "Creating 'rca_results' topic..."
    "$KAFKA_HOME/bin/kafka-topics.sh" --create --topic rca_results --bootstrap-server "$BOOTSTRAP" --partitions 1 --replication-factor 1
fi
echo "✓ Topics verified"

# Start console consumers in background (for monitoring)
echo "[4/6] Starting Kafka console consumers (monitoring)..."
echo "  Note: These will run in background. Check output files for results."
echo ""

# Start consumer for alarms topic
timeout 30 "$KAFKA_HOME/bin/kafka-console-consumer.sh" \
    --bootstrap-server "$BOOTSTRAP" \
    --topic alarms \
    --from-beginning \
    --max-messages 10 > /tmp/rca_test_alarms.log 2>&1 &
ALARMS_CONSUMER_PID=$!

# Start consumer for rca_results topic
timeout 30 "$KAFKA_HOME/bin/kafka-console-consumer.sh" \
    --bootstrap-server "$BOOTSTRAP" \
    --topic rca_results \
    --from-beginning \
    --max-messages 10 > /tmp/rca_test_results.log 2>&1 &
RESULTS_CONSUMER_PID=$!

sleep 2

# Test 1: Send SNMP trap
echo "[5/6] Sending test SNMP trap (simulating core-router failure)..."
snmptrap -v2c -c public 127.0.0.1 '' NET-SNMP-EXAMPLES-MIB::netSnmpExampleHeartbeatNotification \
    NET-SNMP-EXAMPLES-MIB::netSnmpExampleString.0 s "core-router" \
    NET-SNMP-EXAMPLES-MIB::netSnmpExampleInteger.0 i 2 \
    SNMPv2-MIB::sysName.0 s "core-router" \
    SNMPv2-MIB::sysDescr.0 s "severity=CRITICAL linkDown" \
    2>/dev/null || echo "Note: SNMP trap sent (may show warnings if MIB not found)"

sleep 3

# Test 2: Simulate Nagios alert (using Python directly)
echo "[6/6] Simulating Nagios host alert (core-router DOWN)..."
python3 << 'PYTHON'
import json
import os
from kafka import KafkaProducer
from datetime import datetime, timezone

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Simulate core-router DOWN event
event = {
    "source": "nagios",
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "host": "core-router",
    "service": None,
    "state": "DOWN",
    "severity": "major",
    "output": "Host is DOWN - simulated test",
    "host_state": "DOWN",
    "suppression_hint": True
}
producer.send("alarms", event)

# Simulate web1 service alert (should be suppressed)
event2 = {
    "source": "nagios",
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "host": "web1",
    "service": "HTTP",
    "state": "CRITICAL",
    "severity": "major",
    "output": "HTTP service critical - simulated test",
    "host_state": "UP",
    "suppression_hint": False
}
producer.send("alarms", event2)
producer.flush()
print("✓ Test events sent to Kafka")
PYTHON

echo ""
echo "Waiting for processing (5 seconds)..."
sleep 5

# Check results
echo ""
echo "=== Test Results ==="
echo ""
echo "Alarms topic messages (last 3):"
tail -n 3 /tmp/rca_test_alarms.log 2>/dev/null || echo "  (No messages captured yet)"
echo ""
echo "RCA Results topic messages (last 3):"
tail -n 3 /tmp/rca_test_results.log 2>/dev/null || echo "  (No messages captured yet)"
echo ""

# Cleanup
kill $ALARMS_CONSUMER_PID 2>/dev/null || true
kill $RESULTS_CONSUMER_PID 2>/dev/null || true

echo "=== Test Complete ==="
echo ""
echo "To view live messages, run in separate terminals:"
echo "  $KAFKA_HOME/bin/kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic alarms --from-beginning"
echo "  $KAFKA_HOME/bin/kafka-console-consumer.sh --bootstrap-server $BOOTSTRAP --topic rca_results --from-beginning"
echo ""

