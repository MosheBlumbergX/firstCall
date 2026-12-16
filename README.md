# firstCall: what a Kafka client does on its very first call

You type `producer.send(...)` and a record lands on a broker a quarter of a second later. In between, a client you have never looked inside has opened four TCP connections and exchanged twenty frames. This repo lets you watch every one of them, byte by byte, against the [Apache Kafka 4.4 protocol spec](https://kafka.apache.org/44/design/protocol/).

## Overview

Think of walking into an embassy abroad. Before you ask for anything, you check which languages the staff speak and agree on one. Then you ask your question, and the answer sends you to a different window, because the person who handles your case sits somewhere else. A Kafka client does exactly this: it states which protocol version it speaks (`ApiVersions`), learns where everyone sits (`Metadata`), walks to the right window for each partition (more connections) and only then hands over the record (`Produce`).

The demo puts a small decoding proxy (the "wire tap") between a real Java producer and a real three-broker Kafka 4.4.0 cluster. It prints every frame with the hex bytes next to the field they encode.

## Architecture

```
                         +--> :19092 --> broker 1 (:9093)
 Java client             |
 KafkaProducer 4.4.0 ----+--> :19093 --> broker 2 (:9094)     wire tap: one port per broker,
 bootstrap = :19092      |                                    prints hex, field name, value
                         +--> :19094 --> broker 3 (:9095)

 3 KRaft brokers, topic first-call: 3 partitions, replication factor 3
 EXTERNAL listener advertises the tap port, so the client never leaves the tap
 INTERNAL listener carries broker-to-broker traffic and bypasses it
```

| Piece | What it does |
|---|---|
| `clients/java/.../WireTap.java` | Transparent proxy, one listening port per broker. Reassembles frames, matches responses to requests by correlation id |
| `clients/java/.../Decoder.java`, `Reader.java` | Annotated hex decoding of headers, ApiVersions, Metadata (brokers and partition leaders), InitProducerId and Produce |
| `clients/java/.../RawApiVersions.java` | Builds an ApiVersions request by hand, with no client library |
| `clients/java/.../FirstCallProducer.java` | The real client: one record to each of the three partitions |

## Quick start

You need Docker and Java 21. Versions and ports are pinned in `.env`.

```bash
cp .env.example .env
make up      # builds the Java code (Maven in Docker), starts 3 brokers, creates the topic
make demo    # the narrated run, output also saved under logs/
make down    # stops and removes the cluster
```

Run `make demo` straight after `make up` to see the fresh-cluster behaviour described below, and again a minute later to compare.

## What you will see

### 1. The wrong version: `UNSUPPORTED_VERSION`

A hand-built ApiVersions v99 request is 50 bytes. The broker answers in 20 bytes:

```
0004  00 00 00 2a    correlation_id = 42
0008  00 23          error_code = 35 = UNSUPPORTED_VERSION
000a  00 00 00 01    api_keys = 1 entry: ApiVersions, min 0, max 5
```

The reply uses the oldest layout (v0) on purpose, so any client can read it.

### 2. The right version: what the Java client sends first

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

The broker replies with 880 bytes: 77 API keys, each with a minimum and maximum version.

### 3. Bootstrap is only a door

The Metadata reply (267 bytes) names all three brokers and, for each partition, who leads it:

```
broker 1 localhost:19092   broker 2 localhost:19093   broker 3 localhost:19094
partition 0  leader 2  replicas [2,3,1]
partition 1  leader 3  replicas [3,1,2]
partition 2  leader 1  replicas [1,2,3]
```

### 4. Produce goes to the leader

| Connection | Peer | Carried |
|---|---|---|
| 3 | broker 1, bootstrap (`node_id = -1`) | ApiVersions, Metadata, InitProducerId |
| 4 | broker 1 (`node_id = 1`) | ApiVersions, InitProducerId retry, Produce partition 2 |
| 5 | broker 2 (`node_id = 2`) | ApiVersions, Produce partition 0 |
| 6 | broker 3 (`node_id = 3`) | ApiVersions, Produce partition 1 |

Every new connection starts with its own ApiVersions, now carrying the cluster id and the node id the client expects.

### 5. A fresh cluster says "not yet"

Straight after start-up, the first `InitProducerId` reply is error 14, `COORDINATOR_LOAD_IN_PROGRESS`. The client asks again on its next connection and succeeds. A minute later the first reply succeeds and the run is two frames shorter.

## Results

Measured on Kafka 4.4.0, three brokers (details and caveats in [docs/findings.md](docs/findings.md)):

- Fresh cluster: 4 connections, 20 frames, 904 bytes up and 4,037 bytes down for 3 records. Warm cluster: 18 frames.
- The four ApiVersions responses are 3,520 of the 4,037 downstream bytes (87%).
- Each Produce went to its partition's leader, as Metadata said.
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
