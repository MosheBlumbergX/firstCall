package firstcall;

import java.util.ArrayDeque;
import java.util.Deque;
import org.apache.kafka.common.protocol.ApiKeys;

/** Decodes request and response frames of one connection. Responses are matched to requests in order. */
final class Decoder {
    private record Pending(int apiKey, int version, int correlationId, long sentAtNanos) {}

    private static String lastTable = "";
    private final Deque<Pending> pending = new ArrayDeque<>();
    private final long t0 = System.nanoTime();

    static String name(int key) {
        try { return ApiKeys.forId(key).name; } catch (Exception e) { return "UNKNOWN_" + key; }
    }

    private String ms() { return String.format("+%dms", (System.nanoTime() - t0) / 1_000_000); }

    String request(byte[] frame, int n, String label, int conn) {
        StringBuilder out = new StringBuilder();
        Reader r = new Reader(frame, out);
        int size = r.int32("message_size");
        int key = r.int16("request_api_key");
        int ver = r.int16("request_api_version");
        int corr = r.int32("correlation_id");
        String name = name(key);
        int hv = requestHeaderVersion(key, ver);
        r.string("client_id");
        if (hv >= 2) r.taggedFields("header tagged fields");
        pending.add(new Pending(key, ver, corr, System.nanoTime()));
        StringBuilder head = new StringBuilder();
        head.append(String.format("%n[conn %d, %s] #%d  CLIENT -> BROKER  %s v%d  (header v%d, %d bytes on the wire, %s)%n", conn, label, n, name, ver, hv, frame.length, ms()));
        try {
            if (key == 18 && ver > ApiKeys.API_VERSIONS.latestVersion(true)) r.note("version " + ver + " is newer than this decoder knows, body shown raw");
            else if (key == 18) apiVersionsRequest(r, ver);
            else if (key == 3) metadataRequest(r, ver);
            else if (key == 0 && ver >= 13) produceRequest(r);
            else if (key == 22 && ver >= 2) initProducerIdRequest(r);
        } catch (RuntimeException e) {
            out.append("    (body decode stopped: ").append(e.getClass().getSimpleName()).append(")\n");
        }
        r.rest("body");
        return head.append(out).toString();
    }

    String response(byte[] frame, int n, String label, int conn) {
        StringBuilder out = new StringBuilder();
        Reader r = new Reader(frame, out);
        r.int32("message_size");
        int corr = r.int32("correlation_id");
        Pending p = pending.poll();
        if (p == null || p.correlationId != corr) {
            r.rest("body");
            return String.format("%n[conn %d, %s] #%d  BROKER -> CLIENT  (no matching request, corr=%d)%n%s", conn, label, n, corr, out);
        }
        int hv = responseHeaderVersion(p.apiKey, p.version);
        if (hv >= 1) r.taggedFields("header tagged fields");
        long rtt = (System.nanoTime() - p.sentAtNanos) / 1_000;
        StringBuilder head = new StringBuilder();
        head.append(String.format("%n[conn %d, %s] #%d  BROKER -> CLIENT  %s v%d response  (header v%d, %d bytes on the wire, round trip %d us, %s)%n",
                conn, label, n, name(p.apiKey), p.version, hv, frame.length, rtt, ms()));
        try {
            if (p.apiKey == 18) apiVersionsResponse(r, p.version);
            else if (p.apiKey == 3) metadataResponse(r, p.version);
            else if (p.apiKey == 22 && p.version >= 2) initProducerIdResponse(r);
        } catch (RuntimeException e) {
            out.append("    (body decode stopped: ").append(e.getClass().getSimpleName()).append(")\n");
        }
        r.rest("body");
        return head.append(out).toString();
    }

    private static int requestHeaderVersion(int key, int ver) {
        try { return ApiKeys.forId(key).requestHeaderVersion((short) ver); } catch (Exception e) { return 1; }
    }

    private static int responseHeaderVersion(int key, int ver) {
        try { return ApiKeys.forId(key).responseHeaderVersion((short) ver); } catch (Exception e) { return 0; }
    }

    private void apiVersionsRequest(Reader r, int ver) {
        if (ver >= 3) {
            r.cstring("client_software_name");
            r.cstring("client_software_version");
        }
        if (ver >= 5) {
            r.cstring("cluster_id");
            r.int32("node_id");
        }
        if (ver >= 3) r.taggedFields("body tagged fields");
    }

    private void apiVersionsResponse(Reader r, int requestedVer) {
        // An unsupported request version is answered in the v0 layout (KIP-511 explains why).
        int ver = requestedVer > ApiKeys.API_VERSIONS.latestVersion(true) ? 0 : requestedVer;
        if (ver != requestedVer) r.note("broker answers in the v0 layout, the fallback for an unsupported version");
        int err = r.errorCode("error_code");
        int count = ver >= 3 ? r.compactArrayLen("api_keys") : r.arrayLen("api_keys");
        StringBuilder table = new StringBuilder();
        for (int i = 0; i < count; i++) {
            r.quiet(i >= 2);
            int k = r.int16("api_key");
            int min = r.int16("min_version");
            int max = r.int16("max_version");
            if (ver >= 3) r.taggedFields("entry tagged fields");
            table.append(String.format("      %-34s key %-3d min v%-2d max v%d%n", name(k), k, min, max));
        }
        r.quiet(false);
        if (count > 2) r.note((count - 2) + " more api_keys entries not shown as hex, full table below");
        if (ver >= 1) r.int32("throttle_time_ms");
        if (ver >= 3) r.taggedFields("body tagged fields");
        if (count > 0) {
            if (table.toString().equals(lastTable)) r.note("api_keys table identical to the earlier ApiVersions response on this tap");
            else { r.appendTable(table.toString()); lastTable = table.toString(); }
        }
        if (err != 0) r.note("error_code " + err + " = " + (err == 35 ? "UNSUPPORTED_VERSION" : "see error code table"));
    }

    private void metadataRequest(Reader r, int ver) {
        if (ver < 9) return;
        int n = r.compactArrayLen("topics");
        for (int i = 0; i < n; i++) {
            if (ver >= 10) r.uuid("topic_id");
            r.cstring("name");
            r.taggedFields("topic tagged fields");
        }
    }

    private void metadataResponse(Reader r, int ver) {
        if (ver < 9) return;
        r.int32("throttle_time_ms");
        int n = r.compactArrayLen("brokers");
        for (int i = 0; i < n; i++) {
            r.int32("node_id");
            r.cstring("host");
            r.int32("port");
            r.cstring("rack");
            r.taggedFields("broker tagged fields");
        }
        r.cstring("cluster_id");
        r.int32("controller_id");
        if (ver < 13) return;
        int topics = r.compactArrayLen("topics");
        for (int i = 0; i < topics; i++) {
            r.errorCode("error_code");
            r.cstring("name");
            r.uuid("topic_id");
            r.bool("is_internal");
            int parts = r.compactArrayLen("partitions");
            for (int j = 0; j < parts; j++) {
                r.errorCode("error_code");
                r.int32("partition_index");
                r.int32("leader_id");
                r.int32("leader_epoch");
                r.compactInt32Array("replica_nodes");
                r.compactInt32Array("isr_nodes");
                r.compactInt32Array("offline_replicas");
                r.taggedFields("partition tagged fields");
            }
            r.int32("topic_authorized_operations");
            r.taggedFields("topic tagged fields");
        }
    }

    private void initProducerIdRequest(Reader r) {
        r.cstring("transactional_id");
        r.int32("transaction_timeout_ms");
        r.int64("producer_id");
        r.int16("producer_epoch");
        r.taggedFields("body tagged fields");
    }

    private void initProducerIdResponse(Reader r) {
        r.int32("throttle_time_ms");
        r.errorCode("error_code");
        r.int64("producer_id");
        r.int16("producer_epoch");
        r.taggedFields("body tagged fields");
    }

    private void produceRequest(Reader r) {
        r.cstring("transactional_id");
        r.int16("acks");
        r.int32("timeout_ms");
        int topics = r.compactArrayLen("topic_data");
        for (int i = 0; i < topics; i++) {
            r.uuid("topic_id");
            int parts = r.compactArrayLen("partition_data");
            for (int j = 0; j < parts; j++) {
                r.int32("partition_index");
                r.compactBytes("records");
                r.taggedFields("partition tagged fields");
            }
            r.taggedFields("topic tagged fields");
        }
        r.taggedFields("body tagged fields");
    }
}
