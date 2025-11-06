#!/usr/bin/env bash
set -euo pipefail

# This script installs Kafka (with Zookeeper), Nagios, SNMP trap receiver, Python deps,
# and deploys the RCA platform under /opt/rca-platform on Ubuntu.

if [[ $EUID -ne 0 ]]; then
  echo "Please run as root: sudo $0" >&2
  exit 1
fi

SRC_DIR="$(cd "$(dirname "$0")/.." && pwd)"
INSTALL_DIR="/opt/rca-platform"

echo "[1/9] Installing base packages"
apt-get update
DEBIAN_FRONTEND=noninteractive apt-get install -y \
  build-essential git curl wget unzip python3 python3-venv python3-pip \
  openjdk-11-jre-headless jq net-tools snmp snmpd snmptrapd nagios4 nagios-plugins nagios-nrpe-plugin apache2-utils ufw

echo "[2/9] Creating platform directories"
mkdir -p "$INSTALL_DIR"/{handlers,kafka,snmp,config,logs}

echo "[3/9] Installing Python virtualenv and deps"
python3 -m venv "$INSTALL_DIR/venv"
source "$INSTALL_DIR/venv/bin/activate"
pip install --upgrade pip
pip install kafka-python pytz

echo "[4/9] Installing Kafka (binary)"
cd /opt
if [[ ! -d /opt/kafka ]]; then
  wget -q https://downloads.apache.org/kafka/3.6.1/kafka_2.13-3.6.1.tgz
  tar -xzf kafka_2.13-3.6.1.tgz
  ln -s kafka_2.13-3.6.1 kafka
fi

echo "[5/10] Copying RCA platform files"
install -m 0755 "$SRC_DIR/handlers/nagios_event_handler.py" "$INSTALL_DIR/handlers/"
install -m 0755 "$SRC_DIR/snmp/snmp_trap_to_kafka.py" "$INSTALL_DIR/snmp/"
install -m 0644 "$SRC_DIR/config/dependencies.json" "$INSTALL_DIR/config/"
install -m 0755 "$SRC_DIR/kafka/rca_processor.py" "$INSTALL_DIR/kafka/"
install -m 0755 "$SRC_DIR/scripts/test_rca.sh" "$INSTALL_DIR/scripts/" || true

echo "[6/10] Configuring Nagios"
# Install Nagios command definition
if [[ -f "$SRC_DIR/config/nagios/rca_commands.cfg" ]]; then
    install -m 0644 "$SRC_DIR/config/nagios/rca_commands.cfg" /etc/nagios4/conf.d/
fi
# Install Nagios host/service definitions (optional - user can enable manually)
if [[ -f "$SRC_DIR/config/nagios/rca_hosts.cfg" ]]; then
    install -m 0644 "$SRC_DIR/config/nagios/rca_hosts.cfg" /etc/nagios4/conf.d/
    echo "  Note: Nagios configs installed. Verify with: sudo nagios4 -v /etc/nagios4/nagios.cfg"
    echo "  Then reload: sudo systemctl reload nagios"
fi

echo "[7/10] Configuring snmptrapd"
cat >/etc/snmp/snmptrapd.conf <<'CONF'
disableAuthorization yes
authCommunity log,execute,net public
traphandle default /opt/rca-platform/venv/bin/python3 /opt/rca-platform/snmp/snmp_trap_to_kafka.py
CONF
systemctl enable snmptrapd
systemctl restart snmptrapd

echo "[8/10] Creating systemd service for RCA processor"
cat >/etc/systemd/system/rca-processor.service <<'UNIT'
[Unit]
Description=RCA Kafka Processor
After=network.target kafka.service

[Service]
Type=simple
ExecStart=/opt/rca-platform/venv/bin/python3 /opt/rca-platform/kafka/rca_processor.py
Restart=on-failure
Environment=KAFKA_BOOTSTRAP=localhost:9092
Environment=RCA_DEPENDENCIES_FILE=/opt/rca-platform/config/dependencies.json
WorkingDirectory=/opt/rca-platform

[Install]
WantedBy=multi-user.target
UNIT

echo "[9/10] Creating Kafka and Zookeeper services"
cat >/etc/systemd/system/zookeeper.service <<'UNIT'
[Unit]
Description=Apache Zookeeper
After=network.target

[Service]
Type=simple
ExecStart=/opt/kafka/bin/zookeeper-server-start.sh /opt/kafka/config/zookeeper.properties
Restart=on-failure

[Install]
WantedBy=multi-user.target
UNIT

cat >/etc/systemd/system/kafka.service <<'UNIT'
[Unit]
Description=Apache Kafka
After=zookeeper.service

[Service]
Type=simple
ExecStart=/opt/kafka/bin/kafka-server-start.sh /opt/kafka/config/server.properties
Restart=on-failure

[Install]
WantedBy=multi-user.target
UNIT

echo "[10/10] Enabling services and creating topics"
systemctl daemon-reload
systemctl enable zookeeper.service kafka.service rca-processor.service
systemctl start zookeeper.service kafka.service

# Wait a bit for Kafka
sleep 5 || true

/opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic alarms --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 || true
/opt/kafka/bin/kafka-topics.sh --create --if-not-exists --topic rca_results --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1 || true

systemctl start rca-processor.service

echo "Bootstrap complete. Verify with:"
echo "  systemctl status zookeeper kafka snmptrapd rca-processor --no-pager"
echo "  /opt/kafka/bin/kafka-topics.sh --list --bootstrap-server localhost:9092"


