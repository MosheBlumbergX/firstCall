# Findings

Run: three Apache Kafka 4.4.0 brokers (KRaft, each broker and controller, PLAINTEXT, Docker) and `kafka-clients` 4.4.0, observed through a wire tap with one port per broker. Topic `first-call`: 3 partitions, replication factor 3. The producer bootstraps to broker 1 only and sends one record to each partition.

Logs: `logs/wiretap.log`, `logs/demo-run.log` and `logs/client.log` are the fresh-cluster run (started seconds before the demo). `logs/wiretap-warm.log` and `logs/demo-run-warm.log` are a second run on the same, already warm cluster. `logs/producer-connections.log` holds the per-connection totals.

## Headline

On a freshly started cluster the producer opened **4 TCP connections (one bootstrap, one to each broker) and exchanged 20 frames, 904 bytes up and 4,037 bytes down**, to get 3 records acknowledged. The four ApiVersions responses (880 bytes each) are 3,520 of the 4,037 downstream bytes, 87%.

## Results

| Measurement | Fresh cluster | Warm cluster |
|---|---|---|
| Connections | 4 | 4 |
| Frames | 20 | 18 |
| Bytes client to broker | 904 | 858 |
| Bytes broker to client | 4,037 | 4,011 |
| InitProducerId requests | 2 (first reply was error 14) | 1 |
| Acknowledgement, partition 0 (first call) | 264 ms | 145 ms |
| Acknowledgement, partitions 1 and 2 | 23 ms, 20 ms | 15 ms, 13 ms |

Per connection, fresh cluster:

| Connection | Peer | Frames | Bytes up | Bytes down | Carried |
|---|---|---|---|---|---|
| 3 | broker 1 (bootstrap) | 6 | 168 | 1,173 | ApiVersions, Metadata, InitProducerId |
| 4 | broker 1 (as node 1) | 6 | 276 | 972 | ApiVersions, InitProducerId retry, Produce partition 2 |
| 5 | broker 2 | 4 | 230 | 946 | ApiVersions, Produce partition 0 |
| 6 | broker 3 | 4 | 230 | 946 | ApiVersions, Produce partition 1 |

Frame and byte counts are single runs (one fresh, one warm). Timings are from loopback and move between runs.

## What the wire showed

1. **No handshake before the first frame.** The first bytes on every new connection are an ApiVersions request.
2. **The Java client sends ApiVersions v5** with `client_software_name = "apache-kafka-java"` and `client_software_version = "4.4.0"`, in request header v2 (flexible). The header's `client_id` keeps a plain 2-byte length, while body strings are compact (length + 1 in a varint).
3. **The ApiVersions response uses header v0 even though the body is v5.** The only header field is the correlation id, so the error code always sits at bytes 8 and 9 of the frame (KIP-511).
4. **The unsupported-version fallback works as the spec says.** A hand-built ApiVersions v99 request (50 bytes, no client library) got a 20-byte reply: `error_code = 35 (UNSUPPORTED_VERSION)`, in the v0 layout, with one entry (ApiVersions, min 0, max 5).
5. **Bootstrap is only an entry point.** The first Metadata response (267 bytes) listed all three brokers (`localhost:19092`, `:19093`, `:19094`, node ids 1 to 3), the cluster id `4L6g3nShT-eMCtK--X86sw`, and for each partition its leader, replica set and in-sync replica set.
6. **Produce goes to the partition leader.** Metadata said: partition 0 led by broker 2, partition 1 by broker 3, partition 2 by broker 1 (replicas `[2,3,1]`, `[3,1,2]`, `[1,2,3]`). The Produce for partition 0 arrived on broker 2, partition 1 on broker 3, partition 2 on broker 1.
7. **Each new connection repeats ApiVersions with the node it expects.** On connection 3 (bootstrap) `cluster_id` is null and `node_id` is -1. On connections 4, 5 and 6 the client sends the cluster id it learned and `node_id` 1, 2 and 3 (KIP-1242 fields, so a broker can detect a misrouted connection).
8. **Requests are pipelined.** On the bootstrap connection, Metadata (+43 ms) and InitProducerId (+44 ms) both left before either answer arrived (+45 ms, +47 ms). Responses came back in request order.
9. **Connections are reused.** Partition 2's leader is broker 1, which the client already had a connection to (connection 4), so no fifth connection was opened.
10. **Version ranges are per API.** The broker reports Produce v0 to v13, Fetch v4 to v18, ListOffsets v1 to v11, Metadata v0 to v13, ApiVersions v0 to v5. The client chose Metadata v13, InitProducerId v5 and Produce v13.

## A fresh cluster answers InitProducerId with an error

On the fresh cluster, the first InitProducerId reply (connection 3) was `error_code = 14 (COORDINATOR_LOAD_IN_PROGRESS)` with `producer_id = -1`. The client repeated the request on connection 4 about 60 ms later and got `producer_id = 0`. On the warm cluster the first reply succeeded (`producer_id = 1`). That accounts for the 2 extra frames, 46 extra bytes up and 26 extra bytes down on the fresh run. The same retry showed up in an earlier single-broker run. The likely cause is the transaction state topic still loading on a just-started cluster, but this was not checked in the broker logs.

## Unexpected results

- **Produce reports a minimum of v0.** The 4.4 spec page documents Produce only from v3 (there is no "Produce Request (Version: 0)" section), yet the broker advertises `min_version = 0` for key 0. The raw bytes confirm it (`00 00 | 00 00 | 00 0d`). Fetch (min 4) and ListOffsets (min 1) do show a raised lower bound. We did not send a Produce v0 request, so we do not know whether it would be accepted. Not explained.
- **The 4.4 page does not mention KIP-896.** Searching the page text found no reference. The removal of old versions in 4.0 comes from the Confluent docs.

## Not tested

- SASL and TLS. Everything is plaintext, so the authentication ordering was not observed.
- librdkafka clients. The claim that they send ApiVersions v3 is second-hand and was not reproduced here.
- Consumer-side first calls (FindCoordinator, JoinGroup and so on).
- A broker failure or leader change while the client is connected.
