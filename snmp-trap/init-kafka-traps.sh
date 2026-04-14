#!/bin/bash

# Initialize Kafka topics for SNMP Trap Listener
# Creates: snmp-traps (for trap messages)
# Optionally creates: snmp-metrics (for collector compatibility)

echo "Waiting for Kafka to be ready..."
until kafka-topics --bootstrap-server kafka:9092 --list &>/dev/null; do
  echo "  ✓ Waiting for Kafka..."
  sleep 3
done

echo "✓ Kafka is ready!"

# Create snmp-traps topic for trap listener output
echo ""
echo "Creating topics..."

kafka-topics --bootstrap-server kafka:9092 \
  --create \
  --if-not-exists \
  --topic snmp-traps \
  --partitions 2 \
  --replication-factor 1

echo "✓ Created topic: snmp-traps"

# Optionally create snmp-metrics topic (for snmp-collector compatibility)
# Uncomment if you want both services sharing same Kafka
# kafka-topics --bootstrap-server kafka:9092 \
#   --create \
#   --if-not-exists \
#   --topic snmp-metrics \
#   --partitions 2 \
#   --replication-factor 1

echo ""
echo "✓ Kafka topics initialized successfully!"
echo ""
echo "Topics:"
kafka-topics --bootstrap-server kafka:9092 --list | while read topic; do
  echo "  - $topic"
done
