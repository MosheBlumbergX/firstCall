# Troubleshooting

Real problems hit while building this demo.

## `EOFException` from the hand-built ApiVersions v99 request

The raw client died on `readInt()` and the wire tap showed no response. The broker log said:

```
InvalidRequestException: Error parsing request header. Our best guess of the apiKeyId is: 18
Caused by: java.nio.BufferUnderflowException ... readUnsignedVarint
```

Cause: I sent a v1 header (no tagged-fields byte) for the unknown version. The broker reads the header of any ApiVersions request of version 3 or higher as v2, because it cannot know a future version's layout before it has read the header.

Fix: send header v2 (add the single `00` tagged-fields byte after `client_id`) for every version of 3 or more, then any body. The broker then answers with error 35 in the v0 layout.

## `make up` reported "Broker ready" while the check had failed

The first readiness loop ran `kafka-broker-api-versions.sh` inside the container. That tool gets back the advertised address `localhost:19092` (the tap) from Metadata, cannot reach it from inside the container, and reports an error, yet the loop still ended.

Fix: wait for the log line `Kafka Server started` instead.

## Decoder printed `body decode stopped: ArrayIndexOutOfBoundsException`

The decoder tried to read an ApiVersions v99 body with the v5 layout. Fix: only decode ApiVersions bodies up to the latest version the client library knows, and show the rest as raw bytes.

## No Maven on the host

`mvn: command not found`. Fix: `make build` runs Maven in the `maven:3.9-eclipse-temurin-21` image and writes `clients/java/target/`. The run itself uses the host JDK (21).

## The client bypasses the tap

If a broker advertises its own address (for example `localhost:9093`), the first connection goes through the tap but later ones do not. That is why each broker in `docker-compose.yml` advertises its own tap port on the `EXTERNAL` listener.

The brokers cannot use that address among themselves, because inside the compose network `localhost:19092` is not another broker. So there is a second listener, `INTERNAL` (`broker1:29092` and so on), used for inter-broker traffic and for creating the topic. That traffic bypasses the tap on purpose, so the tap shows only what a client sees.

## Frame counts differ between runs

A freshly started cluster can answer the first InitProducerId with `COORDINATOR_LOAD_IN_PROGRESS` (error 14), and the client retries, adding 2 frames. Run `make demo` straight after `make up` to see it, and again a minute later to see the warm result. Both are in `logs/`.
