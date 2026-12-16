# Concepts: what happens on a client's first call to Kafka

Source of truth: the Apache Kafka 4.4 protocol page (https://kafka.apache.org/44/design/protocol/, last modified 22 October 2026). Items marked "to verify" are not yet confirmed against a live broker and must be checked during the run.

## 1. No handshake at connection time

- Kafka has no protocol-level handshake when a TCP connection opens or closes.
- Requests on one connection are answered in order. The client may pipeline requests, and the correlation id ties each response to its request.
- With TLS, the TLS handshake happens first, then Kafka requests start.

## 2. Bootstrap

1. The client cycles through `bootstrap.servers` until one address accepts a connection.
2. It then fetches cluster metadata (Metadata, API key 3), caches it, and refreshes it on socket errors or stale-metadata error codes.
3. The bootstrap address is only an entry point. After Metadata, the client connects to the brokers' advertised listeners, which is why `advertised.listeners` mistakes are the classic first-call failure.
4. The spec recommends two or three bootstrap URLs for resilience.

## 3. Framing

```
RequestOrResponse => Size (RequestMessage | ResponseMessage)
Size => int32
```

- Every message starts with a 4-byte big-endian size.
- INT16, INT32 and INT64 are big-endian. STRING has an INT16 length, BYTES an INT32 length, and NULLABLE types use length -1.
- Flexible versions (KIP-482) use compact types: COMPACT_STRING, COMPACT_ARRAY and COMPACT_BYTES store N + 1 as an UNSIGNED_VARINT. They also carry a tagged-fields section at the end of every component.
- Unknown tagged fields are ignored by the receiver, and unset tags take no space.

## 4. Headers

Request header v2 (flexible request versions):

| Field | Type |
|---|---|
| request_api_key | INT16 |
| request_api_version | INT16 |
| correlation_id | INT32 |
| client_id | NULLABLE_STRING |
| (tagged fields) | |

Request header v1 has the same four fields without the tagged-fields section. Response header v0 is `correlation_id` only, and v1 adds a tagged-fields section.

The page shows header v2 with the same four fields as v1. Confirmed by capture: on the wire the v2 header has a trailing tagged-fields byte (`00`) after `client_id`, and `client_id` itself keeps a plain INT16 length even in header v2.

Header versions per API (from the page):

- ApiVersions v0 to v2 use request header v1. v3 to v5 use request header v2.
- ApiVersions responses always use response header v0 (all versions 0 to 5). KIP-511 explains why: the client must find the error code at a fixed offset whatever the response version, so it can still read an UNSUPPORTED_VERSION reply.

## 5. ApiVersions (API key 18): the first real request

Purpose: the client learns, per API key, the min and max version the broker supports. It then picks the highest version both sides support. This result is valid for that connection only, so it is fetched again after every reconnect.

Request v5:

| Field | Type |
|---|---|
| client_software_name | COMPACT_STRING |
| client_software_version | COMPACT_STRING |
| cluster_id | COMPACT_NULLABLE_STRING |
| node_id | INT32 |

- `client_software_*` came in v3 (KIP-511), so brokers can expose client names and versions in metrics.
- `cluster_id` and `node_id` came in v5 (KIP-1242, from the KIP wiki, not named on the 4.4 page), so a broker can reject a misrouted connection. Confirmed by capture: the Java client sends them on its second connection.

Response v5: `error_code` (INT16), `api_keys` array of `{api_key, min_version, max_version}`, `throttle_time_ms`, plus tagged fields: `supported_features` (tag 0), `finalized_features_epoch` (tag 1), `finalized_features` (tag 2), `zk_migration_ready` (tag 3).

### The "wrong version" dance

If the client sends an ApiVersions version the broker (2.4.0 or later) does not support, the broker replies with a v0 response: `error_code = 35 (UNSUPPORTED_VERSION)` plus the versions it does support. The client retries at the highest common version. This is the only case where the server answers in a different version from the request.

Reported behaviour per client (second-hand, not reproduced in this repo):

- Java clients over PLAINTEXT or mTLS send a single v5 request.
- librdkafka-based clients (Python, Go, kcat) send a single v3 request.

ApiVersions is answered whether or not the client has authenticated.

## 6. SASL ordering (out of scope for the local run, covered in prose)

1. ApiVersions (optional).
2. SaslHandshake (key 17) names the mechanism. An unsupported mechanism gets error 33 and the broker's enabled list, then the connection closes.
3. SaslAuthenticate (key 36) carries the tokens. With SaslHandshake v0, raw tokens are sent with no Kafka header.
4. After success, normal API requests follow.

## 7. Kafka 4.0 and old versions (KIP-896)

Kafka 4.0 removed support for old protocol API versions. Confluent documents the new baseline as Kafka 2.1.0 clients (Confluent Cloud, "Client Deprecation in Confluent Cloud"). The 4.4 protocol page did not show this in the sections read. Verify what the running broker reports as `min_version` per API, and show it as a table in the tutorial.

## 8. With more than one broker

- Bootstrap addresses are only used to fetch Metadata. The brokers in the response carry node id, host and port, taken from each broker's `advertised.listeners`. Every later connection goes to those addresses, so a wrong advertised address breaks the client even when the bootstrap address works.
- Metadata also lists, per partition, the leader, replicas and in-sync replicas. A producer sends each Produce request to the leader of the partition it targets, so one client holds connections to several brokers.
- ApiVersions is per connection. Each new connection starts with its own ApiVersions request, carrying the node id the client expects at the other end.
- Connections are reused when two partitions share a leader.

## 9. Sources

- Apache Kafka 4.4 protocol: https://kafka.apache.org/44/design/protocol/
- KIP-35 retrieving protocol version: https://cwiki.apache.org/confluence/display/KAFKA/KIP-35+-+Retrieving+protocol+version
- KIP-511 client name and version: https://cwiki.apache.org/confluence/display/KAFKA/KIP-511%3A+Collect+and+Expose+Client%27s+Name+and+Version+in+the+Brokers
- KIP-1242 misrouted connections: https://cwiki.apache.org/confluence/display/KAFKA/KIP-1242%3A+Detection+and+handling+of+misrouted+connections
- Confluent docs, Client Deprecation in Confluent Cloud: https://docs.confluent.io/cloud/current/client-apps/deprecate-how-to.html
