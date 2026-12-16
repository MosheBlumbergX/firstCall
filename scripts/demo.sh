#!/usr/bin/env bash
# The narrated run: what a client does on its first call to Kafka.
source "$(dirname "$0")/common.sh"
mkdir -p "$ROOT/logs"
TAP_LOG="$ROOT/logs/wiretap.log"
CLIENT_LOG="$ROOT/logs/client.log"
: > "$TAP_LOG"; : > "$CLIENT_LOG"

cleanup() { [[ -n "${TAP_PID:-}" ]] && kill "$TAP_PID" 2>/dev/null || true; }
trap cleanup EXIT

section "0. Start the wire tap: one port per broker (:$TAP_PORT_1, :$TAP_PORT_2, :$TAP_PORT_3)"
java -cp "$CLASSPATH_JAVA" firstcall.WireTap \
  "$TAP_PORT_1=localhost:$BROKER_PORT_1@broker-1" \
  "$TAP_PORT_2=localhost:$BROKER_PORT_2@broker-2" \
  "$TAP_PORT_3=localhost:$BROKER_PORT_3@broker-3" > "$TAP_LOG" 2>&1 &
TAP_PID=$!
sleep 1

section "1. Hand-built ApiVersions v99 (no such version): the UNSUPPORTED_VERSION fallback"
java -cp "$CLASSPATH_JAVA" firstcall.RawApiVersions localhost "$TAP_PORT_1" 99

section "2. Hand-built ApiVersions v5 (what the Java client sends), 50 bytes of your own making"
java -cp "$CLASSPATH_JAVA" firstcall.RawApiVersions localhost "$TAP_PORT_1" 5

section "3. The real KafkaProducer: bootstrap on broker 1, then one record to each of the 3 partitions"
java -cp "$CLASSPATH_JAVA" firstcall.FirstCallProducer "localhost:$TAP_PORT_1" "$TOPIC" 2>&1 | tee "$CLIENT_LOG"

sleep 1
section "Wire tap output"
cat "$TAP_LOG"

section "Totals (producer connections only: ignore the two hand-built ones)"
grep -E "^==== connection [0-9]+ to .* closed" "$TAP_LOG" | tail -n +3 | sort -k3,3n | tee "$ROOT/logs/producer-connections.log"
grep -E "^==== connection [0-9]+ to .* closed" "$TAP_LOG" | tail -n +3 | awk '{c++; f+=$7; u+=$9; d+=$12} END {printf "%d connections, %d frames, %d bytes up, %d bytes down\n", c, f, u, d}'
