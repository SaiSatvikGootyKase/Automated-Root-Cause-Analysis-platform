# Complete Setup and Testing Guide

This guide walks you through deploying and testing the Automated RCA Platform on Ubuntu.

## Prerequisites

- Ubuntu 20.04 LTS or later (tested on 22.04)
- Internet connection for downloading packages
- Root/sudo access
- At least 2GB RAM and 5GB disk space

## Step 1: Copy Files to Ubuntu Server

If you're working from Windows, copy the entire `rca-platform` folder to your Ubuntu server:

```bash
# On Ubuntu, navigate to where you copied the files
cd /path/to/rca-platform
```

Or if transferring:
```bash
# From Windows (using scp or similar)
scp -r rca-platform/ user@ubuntu-server:/home/user/
```

## Step 2: Run Bootstrap Script

The bootstrap script installs everything automatically:

```bash
cd rca-platform/scripts
sudo bash bootstrap_ubuntu.sh
```

**What it does:**
- Installs Kafka, Zookeeper, Nagios, SNMP tools, Python dependencies
- Creates `/opt/rca-platform/` directory structure
- Sets up systemd services for Kafka, Zookeeper, and RCA processor
- Creates Kafka topics (`alarms` and `rca_results`)
- Configures SNMP trap receiver
- Installs Nagios configuration files

**Expected time:** 5-10 minutes depending on internet speed

## Step 3: Verify Installation

Check that all services are running:

```bash
sudo systemctl status zookeeper kafka snmptrapd rca-processor --no-pager
```

All services should show `active (running)`. If any are not running, check logs:

```bash
sudo journalctl -u kafka -n 50 --no-pager
sudo journalctl -u rca-processor -n 50 --no-pager
```

Verify Kafka topics exist:

```bash
/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

You should see:
```
__consumer_offsets
alarms
rca_results
```

## Step 4: Configure Nagios (If Using Nagios Monitoring)

The bootstrap script installs Nagios configs, but you need to verify and reload:

```bash
# Verify Nagios configuration syntax
sudo nagios4 -v /etc/nagios4/nagios.cfg

# If valid, reload Nagios
sudo systemctl reload nagios

# Set Nagios web interface password (if not already set)
sudo htpasswd -c /etc/nagios4/htpasswd.users nagiosadmin
```

Access Nagios web interface:
- URL: `http://your-ubuntu-ip/nagios4/`
- Username: `nagiosadmin`
- Password: (the one you set above)

## Step 5: Run End-to-End Test

Use the provided test script to verify the complete workflow:

```bash
sudo bash /opt/rca-platform/scripts/test_rca.sh
```

Or if you have the source folder:

```bash
cd /path/to/rca-platform/scripts
sudo bash test_rca.sh
```

**What the test does:**
1. Checks all services are running
2. Verifies Kafka topics exist
3. Sends a test SNMP trap
4. Simulates Nagios alerts
5. Shows messages from `alarms` and `rca_results` topics

## Step 6: Monitor Live Events

Open **two separate terminal windows** to watch events in real-time:

**Terminal 1 - Watch incoming alarms:**
```bash
/opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic alarms \
    --from-beginning
```

**Terminal 2 - Watch RCA results:**
```bash
/opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic rca_results \
    --from-beginning
```

## Step 7: Trigger Test Events

### Test 1: Send SNMP Trap

```bash
snmptrap -v2c -c public 127.0.0.1 '' \
    NET-SNMP-EXAMPLES-MIB::netSnmpExampleHeartbeatNotification \
    NET-SNMP-EXAMPLES-MIB::netSnmpExampleString.0 s "core-router" \
    NET-SNMP-EXAMPLES-MIB::netSnmpExampleInteger.0 i 2 \
    SNMPv2-MIB::sysName.0 s "core-router" \
    SNMPv2-MIB::sysDescr.0 s "severity=CRITICAL linkDown"
```

**Expected:** You should see an event in Terminal 1 (alarms topic) with `"source": "snmp"`

### Test 2: Simulate Parent Host Failure (Core Router DOWN)

When `core-router` goes DOWN, child hosts (`web1`, `db1`) should have their service alerts suppressed.

**Option A: Use Nagios (if configured)**
1. Access Nagios web interface
2. Manually set `core-router` to DOWN state
3. Or configure a host that will naturally fail (e.g., unreachable IP)

**Option B: Send test event directly to Kafka**

```bash
python3 << 'PYTHON'
import json
from kafka import KafkaProducer
from datetime import datetime, timezone

producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

# Parent host failure
event1 = {
    "source": "nagios",
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "host": "core-router",
    "service": None,
    "state": "DOWN",
    "severity": "major",
    "output": "Host DOWN - test",
    "host_state": "DOWN"
}
producer.send("alarms", event1)

# Child service alert (should be suppressed)
event2 = {
    "source": "nagios",
    "timestamp": datetime.now(timezone.utc).isoformat(),
    "host": "web1",
    "service": "HTTP",
    "state": "CRITICAL",
    "severity": "major",
    "output": "HTTP service critical",
    "host_state": "UP"
}
producer.send("alarms", event2)
producer.flush()
print("Events sent!")
PYTHON
```

**Expected Results:**
- Terminal 1: Shows both events in `alarms` topic
- Terminal 2: Shows RCA results where:
  - `core-router` event has `"root_cause": "core-router"`
  - `web1` HTTP event has `"suppressed": true, "suppressed_by": "core-router"`

## Understanding the Output

### Alarms Topic Format
```json
{
  "source": "nagios",
  "timestamp": "2024-01-15T10:30:00+00:00",
  "host": "core-router",
  "service": null,
  "state": "DOWN",
  "severity": "major",
  "output": "Host is DOWN",
  "host_state": "DOWN"
}
```

### RCA Results Topic Format
```json
{
  "rca_timestamp": "2024-01-15T10:30:05+00:00",
  "original_event": {
    "source": "nagios",
    "host": "web1",
    "service": "HTTP",
    "severity": "major"
  },
  "correlated": {
    "suppressed": true,
    "suppressed_by": "core-router",
    "root_cause": "core-router"
  }
}
```

## Troubleshooting

### Service Not Starting

**Kafka won't start:**
```bash
# Check Zookeeper is running first
sudo systemctl status zookeeper

# Check Kafka logs
sudo journalctl -u kafka -n 100 --no-pager

# Common issue: port 9092 already in use
sudo netstat -tlnp | grep 9092
```

**RCA processor won't start:**
```bash
# Check Kafka is running
sudo systemctl status kafka

# Check Python dependencies
/opt/rca-platform/venv/bin/pip list | grep kafka

# Check processor logs
sudo journalctl -u rca-processor -n 100 --no-pager
```

### No Messages in Kafka Topics

**Check if topics exist:**
```bash
/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

**Check if producer is working:**
```bash
# Send test message
echo '{"test": "message"}' | /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 \
    --topic alarms

# Consume it
/opt/kafka/bin/kafka-console-consumer.sh \
    --bootstrap-server localhost:9092 \
    --topic alarms \
    --from-beginning \
    --max-messages 1
```

### SNMP Traps Not Working

**Check snmptrapd is running:**
```bash
sudo systemctl status snmptrapd
```

**Check snmptrapd configuration:**
```bash
cat /etc/snmp/snmptrapd.conf
```

**Check snmptrapd logs:**
```bash
sudo journalctl -u snmptrapd -n 50 --no-pager
```

### Nagios Event Handler Not Triggering

**Check Nagios can execute the handler:**
```bash
# Test handler manually
export NAGIOS_HOSTNAME="test-host"
export NAGIOS_HOSTSTATE="DOWN"
/opt/rca-platform/venv/bin/python3 /opt/rca-platform/handlers/nagios_event_handler.py
```

**Check Nagios logs:**
```bash
sudo tail -f /var/log/nagios4/nagios.log
```

**Verify event handler is configured:**
```bash
grep rca_event_handler /etc/nagios4/conf.d/*.cfg
```

## Service Management

**Start all services:**
```bash
sudo systemctl start zookeeper kafka snmptrapd rca-processor nagios
```

**Stop all services:**
```bash
sudo systemctl stop rca-processor nagios kafka zookeeper snmptrapd
```

**Restart all services:**
```bash
sudo systemctl restart zookeeper kafka snmptrapd rca-processor nagios
```

**Check status:**
```bash
sudo systemctl status zookeeper kafka snmptrapd rca-processor nagios --no-pager
```

## File Locations

- **Platform files:** `/opt/rca-platform/`
- **Kafka:** `/opt/kafka/`
- **Nagios configs:** `/etc/nagios4/conf.d/`
- **SNMP config:** `/etc/snmp/snmptrapd.conf`
- **Logs:** Use `journalctl` for services, `/var/log/nagios4/nagios.log` for Nagios

## Next Steps

1. **Customize dependencies:** Edit `/opt/rca-platform/config/dependencies.json` with your actual host relationships
2. **Add more Nagios hosts:** Edit `/etc/nagios4/conf.d/rca_hosts.cfg` or create new config files
3. **Monitor production:** Set up log aggregation or dashboard tools to visualize RCA results
4. **Add persistence:** Integrate with PostgreSQL or MongoDB to store historical RCA results

## Support

For issues:
1. Check service logs: `sudo journalctl -u <service-name> -n 100`
2. Verify configuration files are correct
3. Test each component individually (Kafka, SNMP trap, Nagios handler)
4. Check that all dependencies are installed

