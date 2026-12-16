# Findings

Run: Apache Kafka 4.4.0 broker (KRaft, one node, PLAINTEXT, Docker) and `kafka-clients` 4.4.0, observed through the wire tap. Full output: `logs/wiretap.log`, `logs/client.log`, `logs/demo-run.log`. Timings vary between runs; frame counts and sizes did not (two runs gave identical frames and byte counts).

## Headline

One `KafkaProducer.send()` to a fresh broker took **2 TCP connections, 14 frames (7 requests, 7 responses), 503 bytes up and 2,106 bytes down** before the record was acknowledged. The two ApiVersions responses (880 bytes each) are 1,760 of those 2,106 downstream bytes, 84%: most of what the broker sends is a description of what it can do, and the record itself is a small part.

## Results

| Measurement | Value |
|---|---|
| Connections opened by the producer | 2 (bootstrap, then the broker's advertised address) |
| Frames, connection 1 (bootstrap) | 6: ApiVersions, Metadata, InitProducerId and their responses |
| Frames, connection 2 (node 1) | 8: ApiVersions, InitProducerId, Metadata, Produce and their responses |
| Bytes client to broker | 168 + 335 = 503 |
| Bytes broker to client | 1,007 + 1,099 = 2,106 |
| ApiVersions request size | 60 bytes (bootstrap), 82 bytes (second connection) |
| ApiVersions response size | 880 bytes, 77 API keys |
| ApiVersions round trip on loopback | about 1.5 to 3.5 ms |
| Produce round trip | about 10 ms |
| `send().get()` time to acknowledgement | 290 ms (first run of a fresh JVM, dominated by client start-up) |

## What the wire showed

1. **No handshake before the first frame.** The first bytes on a new connection are an ApiVersions request. TCP connect is the only thing before it.
2. **The Java client sends ApiVersions v5** with `client_software_name = "apache-kafka-java"` and `client_software_version = "4.4.0"`. Request header v2 (flexible), so there is a tagged-fields byte after `client_id`. The header's `client_id` is a plain 2-byte-length string, while body strings are compact (length + 1 in a varint).
3. **The response uses header v0 even though the body is v5.** The only header field is the correlation id, so the error code sits at a fixed offset (bytes 8 and 9 of the frame) whatever the version. This is the KIP-511 design, and it is what lets a client read an `UNSUPPORTED_VERSION` reply.
4. **The unsupported version fallback works as the spec says.** Our hand-built ApiVersions v99 got a 20-byte reply: `error_code = 35`, in the v0 layout, with one `api_keys` entry (ApiVersions, min 0, max 5). A broker does not need to understand a future body to tell the client what it can speak.
5. **The two ApiVersions requests differ.** On the bootstrap connection, `cluster_id` is null and `node_id` is -1. On the second connection the client sends the `cluster_id` it learned from Metadata and `node_id = 1`, so a broker can reject a misrouted connection (KIP-1242). This is why ApiVersions is repeated per connection.
6. **Requests are pipelined.** On the bootstrap connection, Metadata and InitProducerId were both sent (at +43 ms and +45 ms) before either answer arrived (+58 ms). Responses came back in request order.
7. **Metadata redirects the client.** The broker advertises `localhost:19092` (the tap) as node 1, so the client opened a second connection there. Had it advertised the broker's own address, the client would have left the tap, which is the classic `advertised.listeners` failure.
8. **Version ranges are per API.** Produce v0 to v13, Fetch v4 to v18, ListOffsets v1 to v11, Metadata v0 to v13, ApiVersions v0 to v5. The client picked Metadata v13, InitProducerId v5 and Produce v13, the highest it shares with the broker.

## Unexpected results

- **Produce reports a minimum of v0.** The 4.4 spec page documents Produce only from v3 (there is no "Produce Request (Version: 0)" section), yet the broker advertises `min_version = 0` for key 0. The raw bytes confirm it (`00 00 | 00 00 | 00 0d`). Fetch (min 4) and ListOffsets (min 1) do show the lower bound being raised. We did not send a Produce v0 request, so we do not know whether the broker would accept it. Not explained here.
- **The 4.4 page does not mention KIP-896.** Searching the page text found no reference to it. The removal of old versions in 4.0 comes from the Confluent docs, not from the protocol page.
- **The two Metadata responses differ in size** (101 bytes on connection 1, 127 on connection 2). The topic section was not decoded, so we cannot say why. A topic created on first use is a plausible reason, but this is a guess.

## Not tested

- SASL and TLS. Both are plaintext here, so nothing about the authentication sequence was observed.
- librdkafka clients. The claim that they send ApiVersions v3 is second-hand and was not reproduced here.
- Consumer-side first calls (FindCoordinator, JoinGroup and so on).
