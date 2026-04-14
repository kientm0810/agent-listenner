#!/bin/bash
# SNMP Trap Listener - Testing Suite
#
# This script provides utilities for testing the SNMP trap listener.
# 
# Usage:
#   ./snmp-trap-tests.sh test-basic      # Send simple test traps
#   ./snmp-trap-tests.sh test-v2c        # Send various v2c traps
#   ./snmp-trap-tests.sh test-v1         # Send v1 traps
#   ./snmp-trap-tests.sh verify          # Check listener is responding
#   ./snmp-trap-tests.sh monitor         # Watch Kafka topic in real-time
#   ./snmp-trap-tests.sh load-light      # ~100 traps
#   ./snmp-trap-tests.sh load-medium     # ~1000 traps
#   ./snmp-trap-tests.sh load-heavy      # ~10000 traps
#

set -e

# Configuration
TARGET_HOST="${TARGET_HOST:-localhost}"
TARGET_PORT="${TARGET_PORT:-1620}"
COMMUNITY="${COMMUNITY:-public}"
KAFKA_HOST="${KAFKA_HOST:-localhost}"
KAFKA_PORT="${KAFKA_PORT:-9092}"
KAFKA_TOPIC="${KAFKA_TOPIC:-snmp-traps}"

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
NC='\033[0m'

function log() {
    echo -e "${BLUE}[$(date +'%Y-%m-%d %H:%M:%S')]${NC} $1"
}

function success() {
    echo -e "${GREEN}✓${NC} $1"
}

function error() {
    echo -e "${RED}✗${NC} $1"
}

function warning() {
    echo -e "${YELLOW}!${NC} $1"
}

# Check if snmptrap is installed
function check_snmptrap() {
    if ! command -v snmptrap &> /dev/null; then
        error "snmptrap command not found"
        echo "Install it:"
        echo "  macOS: brew install net-snmp"
        echo "  Ubuntu: sudo apt-get install snmp"
        exit 1
    fi
    success "snmptrap found: $(snmptrap -V | head -1)"
}

# Test connectivity
function test_connectivity() {
    log "Testing connectivity to $TARGET_HOST:$TARGET_PORT"
    
    # Try to send a test trap
    if snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
        1.3.6.1.6.3.1.1.4.1.0 1.3.6.1.2.1.1.5.0 s "connectivity-test" 2>/dev/null; then
        success "Trap sent successfully"
        sleep 1
    else
        error "Failed to send trap. Is listener running?"
        exit 1
    fi
}

# Test basic trap
function test_basic() {
    log "Sending basic test traps..."
    check_snmptrap
    
    # Cold start trap
    log "Sending coldStart trap"
    snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
        1.3.6.1.6.3.1.1.4.1.0 1.3.6.1.6.3.1.1.5.1 2>/dev/null || true
    sleep 0.5
    
    # Warm start trap
    log "Sending warmStart trap"
    snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
        1.3.6.1.6.3.1.1.4.1.0 1.3.6.1.6.3.1.1.5.2 2>/dev/null || true
    sleep 0.5
    
    # Link up trap
    log "Sending linkUp trap"
    snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
        1.3.6.1.6.3.1.1.5.4 \
        1.3.6.1.2.1.1.3.0 t 100 \
        1.3.6.1.2.1.2.2.1.1.1 i 1 \
        1.3.6.1.2.1.2.2.1.2.1 s "eth0" 2>/dev/null || true
    sleep 0.5
    
    # Link down trap
    log "Sending linkDown trap"
    snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
        1.3.6.1.6.3.1.1.5.3 \
        1.3.6.1.2.1.1.3.0 t 100 \
        1.3.6.1.2.1.2.2.1.1.1 i 1 \
        1.3.6.1.2.1.2.2.1.2.1 s "eth0" 2>/dev/null || true
    sleep 0.5
    
    success "Basic traps sent"
}

# Test v2c traps with various varbinds
function test_v2c() {
    log "Sending SNMPv2c test traps..."
    check_snmptrap
    
    # Interface stats trap
    log "Interface stats trap"
    snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
        1.3.6.1.6.3.1.1.4.1.0 \
        1.3.6.1.2.1.1.5.0 s "router01" \
        1.3.6.1.2.1.2.2.1.1.1 i 1 \
        1.3.6.1.2.1.2.2.1.2.1 s "GigabitEthernet0/0/0" \
        1.3.6.1.2.1.2.2.1.10.1 c 1234567890 \
        1.3.6.1.2.1.2.2.1.16.1 c 987654321 2>/dev/null || true
    sleep 0.5
    
    # CPU alert trap
    log "CPU usage trap"
    snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
        1.3.6.1.6.3.1.1.4.1.0 \
        1.3.6.1.2.1.1.5.0 s "server01" \
        1.3.6.1.3.6.1.4.1.9.9.109.1.1.1.1.3.1 i 92 \
        1.3.6.1.3.6.1.4.1.9.9.109.1.1.1.1.4.1 i 1 2>/dev/null || true
    sleep 0.5
    
    # Memory alert trap
    log "Memory usage trap"
    snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
        1.3.6.1.6.3.1.1.4.1.0 \
        1.3.6.1.2.1.1.5.0 s "server01" \
        1.3.6.1.3.6.1.4.1.9.9.48.1.1.1.5.1 c 8589934592 \
        1.3.6.1.3.6.1.4.1.9.9.48.1.1.1.6.1 c 7516192768 2>/dev/null || true
    sleep 0.5
    
    success "SNMPv2c traps sent"
}

# Test v1 traps
function test_v1() {
    log "Sending SNMPv1 test traps..."
    check_snmptrap
    
    # v1 Enterprise trap
    log "v1 enterprise trap"
    snmptrap -v 1 -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" \
        1.3.6.1.4.1.9 \
        192.168.1.100 \
        6 \
        0 \
        0 \
        1.3.6.1.2.1.1.5.0 s "cisco-router" 2>/dev/null || true
    sleep 0.5
    
    # v1 Link down
    log "v1 link down trap"
    snmptrap -v 1 -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" \
        1.3.6.1.2.1.11.0 \
        192.168.1.1 \
        0 \
        2 \
        0 \
        1.3.6.1.2.1.2.2.1.2.1 s "eth0" 2>/dev/null || true
    sleep 0.5
    
    success "SNMPv1 traps sent"
}

# Verify listener is working
function verify() {
    log "Verifying trap listener..."
    
    # Check health endpoint
    if command -v curl &> /dev/null; then
        if curl -s http://localhost:9081/health | grep -q "ok"; then
            success "Health check passed"
            curl -s http://localhost:9081/health | head -20
        else
            error "Health check failed"
            exit 1
        fi
    else
        warning "curl not found, skipping health check"
    fi
    
    # Check if trap port is listening
    if command -v nc &> /dev/null; then
        if echo "" | nc -4 -u -z -v "$TARGET_HOST" "$TARGET_PORT" 2>&1 | grep -q "succeed"; then
            success "Port $TARGET_HOST:$TARGET_PORT is listening"
        else
            warning "Port not responding (but might still be working)"
        fi
    fi
}

# Monitor Kafka topic
function monitor() {
    log "Monitoring Kafka topic: $KAFKA_TOPIC"
    
    if command -v docker &> /dev/null; then
        docker exec -it kafka kafka-console-consumer \
            --bootstrap-server localhost:9092 \
            --topic "$KAFKA_TOPIC" \
            --from-beginning \
            --max-messages 10
        success "Monitoring complete"
    else
        warning "Docker not found, cannot monitor Kafka"
    fi
}

# Load test: light (100 traps)
function load_light() {
    log "Light load test: ~100 traps..."
    check_snmptrap
    
    local start=$(date +%s)
    local count=0
    
    for i in {1..100}; do
        snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
            1.3.6.1.6.3.1.1.4.1.0 \
            1.3.6.1.2.1.1.5.0 s "device-$((i % 10))" \
            1.3.6.1.2.1.2.2.1.10.1 c "$((RANDOM * RANDOM))" \
            2>/dev/null || true
        ((count++))
        [ $((count % 20)) -eq 0 ] && echo -n "."
    done
    
    local end=$(date +%s)
    local elapsed=$((end - start))
    local rate=$((count / (elapsed + 1)))
    
    echo ""
    success "Sent $count traps in ${elapsed}s (~${rate} traps/sec)"
}

# Load test: medium (1000 traps)
function load_medium() {
    log "Medium load test: ~1000 traps..."
    check_snmptrap
    
    local start=$(date +%s)
    local count=0
    
    for i in {1..1000}; do
        # Vary trap types
        local trap_type=$((i % 4))
        case $trap_type in
            0) TRAP_OID="1.3.6.1.6.3.1.1.5.1" ;;  # coldStart
            1) TRAP_OID="1.3.6.1.6.3.1.1.5.3" ;;  # linkDown
            2) TRAP_OID="1.3.6.1.6.3.1.1.5.4" ;;  # linkUp
            3) TRAP_OID="1.3.6.1.6.3.1.1.5.5" ;;  # authFailure
        esac
        
        snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
            "$TRAP_OID" \
            1.3.6.1.2.1.1.5.0 s "device-$((i % 50))" \
            1.3.6.1.2.1.25.3.2.1.5.1 i "$((i % 100))" \
            2>/dev/null || true
        ((count++))
        [ $((count % 100)) -eq 0 ] && echo -n "."
    done
    
    local end=$(date +%s)
    local elapsed=$((end - start))
    local rate=$((count / (elapsed + 1)))
    
    echo ""
    success "Sent $count traps in ${elapsed}s (~${rate} traps/sec)"
}

# Load test: heavy (10000 traps) - parallel
function load_heavy() {
    log "Heavy load test: ~10000 traps (parallel)..."
    check_snmptrap
    
    local start=$(date +%s)
    
    # Function to send batch of traps
    send_batch() {
        local batch_id=$1
        local traps_per_batch=100
        
        for i in $(seq 1 $traps_per_batch); do
            local trap_oid="1.3.6.1.6.3.1.1.5.$(($(($batch_id + $i)) % 5 + 1))"
            snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
                "$trap_oid" \
                1.3.6.1.2.1.1.5.0 s "device-$((($batch_id + $i) % 100))" \
                1.3.6.1.2.1.2.2.1.10.1 c "$((RANDOM * RANDOM))" \
                1.3.6.1.2.1.2.2.1.16.1 c "$((RANDOM * RANDOM))" \
                1.3.6.1.2.1.25.3.2.1.5.1 i "$((($batch_id + $i) % 100))" \
                2>/dev/null || true
        done
    }
    
    export -f send_batch
    export TARGET_HOST TARGET_PORT COMMUNITY
    
    # Send 100 batches of 100 = 10000 traps, 10 parallel
    seq 0 100 | xargs -P 10 -I {} bash -c "send_batch {}"
    
    local end=$(date +%s)
    local elapsed=$((end - start))
    local total=10000
    local rate=$((total / (elapsed + 1)))
    
    echo ""
    success "Sent $total traps in ${elapsed}s (~${rate} traps/sec)"
}

# Performance test: measure latency
function perf_latency() {
    log "Performance test: measuring latency..."
    check_snmptrap
    
    if ! command -v jq &> /dev/null; then
        warning "jq not found, cannot parse health check"
        return
    fi
    
    local before=$(curl -s http://localhost:9081/health | jq '.statistics.traps_received // 0')
    log "Before: $before traps"
    
    # Send 10 traps and measure
    for i in {1..10}; do
        snmptrap -v 2c -c "$COMMUNITY" "$TARGET_HOST:$TARGET_PORT" 0 \
            1.3.6.1.6.3.1.1.4.1.0 \
            1.3.6.1.2.1.1.5.0 s "perf-test" \
            2>/dev/null || true
    done
    
    sleep 1
    
    local after=$(curl -s http://localhost:9081/health | jq '.statistics.traps_received // 0')
    log "After: $after traps"
    
    local received=$((after - before))
    success "Received $received / 10 traps"
}

# Main
if [ $# -eq 0 ]; then
    cat <<EOF
SNMP Trap Listener Test Suite

Usage: $0 <command>

Commands:
  status              Show listener status and health
  verify              Verify connectivity
  test-basic          Send basic test traps
  test-v2c            Send various v2c traps
  test-v1             Send v1 traps
  load-light          ~100 traps
  load-medium         ~1000 traps
  load-heavy          ~10000 traps (parallel)
  perf-latency        Measure end-to-end latency
  monitor             Monitor Kafka topic (docker required)
  all                 Run all tests

Environment variables:
  TARGET_HOST         (default: localhost)
  TARGET_PORT         (default: 1620)
  COMMUNITY          (default: public)
  KAFKA_TOPIC        (default: snmp-traps)

Examples:
  $0 test-basic
  TARGET_PORT=162 $0 verify
  $0 load-heavy
  $0 monitor
EOF
    exit 0
fi

case "$1" in
    status)
        verify
        ;;
    verify)
        test_connectivity
        verify
        ;;
    test-basic)
        test_basic
        ;;
    test-v2c)
        test_v2c
        ;;
    test-v1)
        test_v1
        ;;
    load-light)
        load_light
        ;;
    load-medium)
        load_medium
        ;;
    load-heavy)
        load_heavy
        ;;
    perf-latency)
        perf_latency
        ;;
    monitor)
        monitor
        ;;
    all)
        verify
        test_basic
        test_v2c
        test_v1
        perf_latency
        ;;
    *)
        error "Unknown command: $1"
        exit 1
        ;;
esac
