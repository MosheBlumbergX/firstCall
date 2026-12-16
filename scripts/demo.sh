#!/usr/bin/env bash
# The narrated run: what a client does on its first call to Kafka.
source "$(dirname "$0")/common.sh"
mkdir -p "$ROOT/logs"
TAP_LOG="$ROOT/logs/wiretap.log"
CLIENT_LOG="$ROOT/logs/client.log"
: > "$TAP_LOG"; : > "$CLIENT_LOG"

cleanup() { [[ -n "${TAP_PID:-}" ]] && kill "$TAP_PID" 2>/dev/null || true; }
trap cleanup EXIT

section "0. Start the wire tap on :$TAP_PORT, forwarding to the broker on :$BROKER_PORT"
java -cp "$CLASSPATH_JAVA" firstcall.WireTap "$TAP_PORT" localhost "$BROKER_PORT" > "$TAP_LOG" 2>&1 &
TAP_PID=$!
sleep 1

section "1. Hand-built ApiVersions v99 (no such version): the UNSUPPORTED_VERSION fallback"
java -cp "$CLASSPATH_JAVA" firstcall.RawApiVersions localhost "$TAP_PORT" 99

section "2. Hand-built ApiVersions v5 (what the Java client sends), 50 bytes of your own making"
java -cp "$CLASSPATH_JAVA" firstcall.RawApiVersions localhost "$TAP_PORT" 5

section "3. The real KafkaProducer, first call: connect, ApiVersions, Metadata, InitProducerId, Produce"
java -cp "$CLASSPATH_JAVA" firstcall.FirstCallProducer "localhost:$TAP_PORT" "$TOPIC" 2>&1 | tee "$CLIENT_LOG"

sleep 1
section "Wire tap output"
cat "$TAP_LOG"
