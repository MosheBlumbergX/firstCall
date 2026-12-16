# firstCall: what a Kafka client does on its very first call

You type `producer.send(...)` and a record lands on a broker 290 ms later. In between, a client you have never looked at inside has opened two TCP connections and exchanged 14 frames. This repo lets you watch every one of them, byte by byte, against the [Apache Kafka 4.4 protocol spec](https://kafka.apache.org/44/design/protocol/).

## Overview

Think of walking into an embassy abroad. Before you ask for anything, you check which languages the staff speak and agree on one. Only then do you ask your question, and the answer may tell you to go to a different window. A Kafka client does the same thing: it says which version of the protocol it speaks (`ApiVersions`), learns where to go (`Metadata`), moves to the right window (a second connection) and only then hands over the record (`Produce`).

The demo puts a small decoding proxy (the "wire tap") between a real Java producer and a real Kafka 4.4.0 broker. It prints every frame with the hex bytes next to the field they encode.

## Architecture

```
 Java client (KafkaProducer 4.4.0)
        |  :19092
        v
 [ WireTap proxy ]  prints every frame: hex, field name, value
        |  :9093
        v
 Apache Kafka 4.4.0 broker (KRaft, one node, Docker)
   advertised.listeners = localhost:19092  (so the client stays on the tap)
```

| Piece | What it does |
|---|---|
| `clients/java/.../WireTap.java` | Transparent proxy. Reassembles frames, matches responses to requests by correlation id |
| `clients/java/.../Decoder.java`, `Reader.java` | Annotated hex decoding of headers, ApiVersions and the broker list in Metadata |
| `clients/java/.../RawApiVersions.java` | Builds an ApiVersions request by hand, with no client library |
| `clients/java/.../FirstCallProducer.java` | The real client, sending one record |

## Quick start

You need Docker and Java 21. Versions are pinned in `.env`.

```bash
cp .env.example .env
make up      # builds the Java code (Maven in Docker) and starts the broker
make demo    # the narrated run, output also saved under logs/
make down    # stops and removes the broker
```

## What you will see

### 1. The wrong version: `UNSUPPORTED_VERSION`

A hand-built ApiVersions v99 request is 50 bytes. The broker answers in 20 bytes:

```
0004  00 00 00 2a    correlation_id = 42
0008  00 23          error_code = 35 (UNSUPPORTED_VERSION)
000a  00 00 00 01    api_keys = 1 entry: ApiVersions, min 0, max 5
```

The reply uses the oldest layout (v0) on purpose, so any client can read it.

### 2. The right version: what the Java client sends

```
0004  00 12          request_api_key = 18 (ApiVersions)
0006  00 05          request_api_version = 5
0008  00 00 00 00    correlation_id = 0
000c  00 0f ...      client_id = "first-call-demo"
001d  00             header tagged fields = none
001e  12 ...         client_software_name = "apache-kafka-java"
0030  06 ...         client_software_version = "4.4.0"
0036  00             cluster_id = null
0037  ff ff ff ff    node_id = -1
```

The broker replies with 880 bytes: 77 API keys, each with a minimum and maximum version. The client picks the highest version both sides know for every API it needs.

### 3. The whole first call

| Connection | Frames in order |
|---|---|
| 1 (bootstrap `localhost:19092`) | ApiVersions, Metadata, InitProducerId, then the three responses |
| 2 (node 1, as advertised in Metadata) | ApiVersions (now with `cluster_id` and `node_id = 1`), InitProducerId, Metadata, Produce, then the responses |

Metadata tells the client the broker's address. Here that address is the tap again, so the client opens a second connection and repeats ApiVersions on it. Version knowledge is per connection.

## Results

Measured on Kafka 4.4.0 (details and caveats in [docs/findings.md](docs/findings.md)):

- 2 TCP connections, 14 frames, 503 bytes up and 2,106 bytes down for the first record.
- 1,760 of those 2,106 downstream bytes are the two ApiVersions responses.
- The producer pipelines: Metadata and InitProducerId left before either was answered.
- The broker advertises Produce from v0, although the 4.4 spec page documents Produce only from v3. We saw it, we did not explain it.

## Teardown

```bash
make down
```

There is nothing in the cloud, so there is nothing else to remove.

## Further reading

- [Apache Kafka 4.4 protocol](https://kafka.apache.org/44/design/protocol/)
- [KIP-35: Retrieving protocol version](https://cwiki.apache.org/confluence/display/KAFKA/KIP-35+-+Retrieving+protocol+version)
- [KIP-482: Tagged fields](https://cwiki.apache.org/confluence/display/KAFKA/KIP-482%3A+The+Kafka+Protocol+should+Support+Optional+Tagged+Fields)
- [KIP-511: Client name and version](https://cwiki.apache.org/confluence/display/KAFKA/KIP-511%3A+Collect+and+Expose+Client%27s+Name+and+Version+in+the+Brokers)
- [KIP-1242: Misrouted connections](https://cwiki.apache.org/confluence/display/KAFKA/KIP-1242%3A+Detection+and+handling+of+misrouted+connections)
- [docs/concepts.md](docs/concepts.md), [docs/findings.md](docs/findings.md), [docs/troubleshooting.md](docs/troubleshooting.md)
