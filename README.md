# Automated RCA Platform (Lab)

Complete implementation of an Automated Root Cause Analysis platform integrating Nagios, SNMP traps, and Apache Kafka for intelligent alarm correlation and fault management.

## 📁 Project Structure

```
rca-platform/
├── handlers/
│   └── nagios_event_handler.py      # Nagios → Kafka producer
├── snmp/
│   └── snmp_trap_to_kafka.py        # SNMP trap → Kafka producer
├── kafka/
│   └── rca_processor.py              # Alarm correlation & RCA processor
├── config/
│   ├── dependencies.json             # Host dependency map
│   └── nagios/                       # Nagios configuration files
│       ├── rca_commands.cfg
│       └── rca_hosts.cfg
├── scripts/
│   ├── bootstrap_ubuntu.sh           # One-shot installation script
│   └── test_rca.sh                   # End-to-end test script
├── systemd/
│   └── rca-processor.service         # Systemd service file
├── README.md                          # This file
└── SETUP_GUIDE.md                     # Detailed setup instructions
```

## 🚀 Quick Start (Ubuntu LTS)

### Step 1: Copy to Ubuntu Server

Copy the entire `rca-platform` folder to your Ubuntu server (via scp, USB, or any method).

### Step 2: Run Bootstrap Script

```bash
cd rca-platform/scripts
sudo bash bootstrap_ubuntu.sh
```

This automatically installs:
- ✅ Kafka + Zookeeper
- ✅ Nagios Core
- ✅ SNMP tools (snmptrapd)
- ✅ Python dependencies
- ✅ All platform scripts
- ✅ Systemd services

**Time:** 5-10 minutes

### Step 3: Verify Installation

```bash
# Check all services are running
sudo systemctl status zookeeper kafka snmptrapd rca-processor --no-pager

# Verify Kafka topics
/opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092
```

### Step 4: Run Test

```bash
sudo bash /opt/rca-platform/scripts/test_rca.sh
```

Or if you have the source folder:
```bash
cd /path/to/rca-platform/scripts
sudo bash test_rca.sh
```

### Step 5: Monitor Live Events

Open **two terminals** to watch events:

**Terminal 1 - Watch alarms:**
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

## 📖 Documentation

- **`SETUP_GUIDE.md`** - Complete step-by-step setup, testing, and troubleshooting guide
- **`scripts/bootstrap_ubuntu.sh`** - Installation script with inline comments
- **Code files** - All Python scripts include detailed inline documentation

## 🎯 How It Works

1. **Nagios** monitors hosts/services → triggers event handler on state changes
2. **Event Handler** (`nagios_event_handler.py`) normalizes alerts → pushes to Kafka topic `alarms`
3. **SNMP Trap Receiver** (`snmp_trap_to_kafka.py`) parses traps → pushes to Kafka topic `alarms`
4. **RCA Processor** (`rca_processor.py`) consumes `alarms` → correlates based on dependencies → suppresses redundant child alerts → outputs root cause to `rca_results`

**Dependency Logic:**
- If `core-router` (parent) is DOWN → suppress alerts from `web1`, `db1` (children)
- Root cause is identified as the failing parent host
- Redundant child service alarms are marked as `suppressed: true`

## 🔧 Configuration

### Host Dependencies

Edit `/opt/rca-platform/config/dependencies.json`:

```json
{
  "web1": "core-router",
  "db1": "core-router",
  "app1": "web1"
}
```

This means:
- `web1` and `db1` depend on `core-router`
- `app1` depends on `web1`
- If parent fails, child alerts are suppressed

### Nagios Configuration

Nagios configs are installed to `/etc/nagios4/conf.d/`:
- `rca_commands.cfg` - Event handler command definition
- `rca_hosts.cfg` - Example host/service definitions

After bootstrap, verify and reload:
```bash
sudo nagios4 -v /etc/nagios4/nagios.cfg
sudo systemctl reload nagios
```

## ✅ Verification Checklist

- [ ] All services running: `zookeeper`, `kafka`, `snmptrapd`, `rca-processor`
- [ ] Kafka topics exist: `alarms`, `rca_results`
- [ ] Test script runs successfully
- [ ] SNMP trap generates event in `alarms` topic
- [ ] Nagios alert generates event in `alarms` topic
- [ ] RCA processor correlates events and outputs to `rca_results`
- [ ] Child alerts are suppressed when parent host fails

## 🐛 Troubleshooting

See **`SETUP_GUIDE.md`** for detailed troubleshooting steps.

Quick checks:
```bash
# Service logs
sudo journalctl -u kafka -n 50 --no-pager
sudo journalctl -u rca-processor -n 50 --no-pager

# Test Kafka manually
echo '{"test": "data"}' | /opt/kafka/bin/kafka-console-producer.sh \
    --bootstrap-server localhost:9092 --topic alarms

# Test Nagios handler manually
export NAGIOS_HOSTNAME="test-host"
export NAGIOS_HOSTSTATE="DOWN"
/opt/rca-platform/venv/bin/python3 /opt/rca-platform/handlers/nagios_event_handler.py
```

## 📝 Code Status

**✅ All coding is complete!** The platform includes:

- ✅ Nagios event handler (Python)
- ✅ SNMP trap receiver (Python)
- ✅ Kafka RCA processor with correlation logic (Python)
- ✅ Bootstrap installation script (Bash)
- ✅ Test script for end-to-end verification (Bash)
- ✅ Nagios configuration files
- ✅ Systemd service definitions
- ✅ Complete documentation

**Ready to deploy and test!**

## 🎓 Learning Resources

Each script includes inline comments explaining:
- What each component does
- How Nagios event handlers work
- How SNMP traps are processed
- How Kafka streaming enables correlation
- How dependency-based suppression works

See `SETUP_GUIDE.md` for beginner-friendly explanations of each technology.

## 📞 Support

For issues:
1. Check `SETUP_GUIDE.md` troubleshooting section
2. Verify service logs: `sudo journalctl -u <service-name>`
3. Test each component individually
4. Check that all dependencies are installed

---

**Status:** ✅ Complete and ready for lab deployment


