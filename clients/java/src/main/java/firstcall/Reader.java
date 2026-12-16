package firstcall;

import java.nio.charset.StandardCharsets;
import java.util.UUID;

/** Cursor over one Kafka frame that records an annotated hex line for every field it reads. */
final class Reader {
    private final byte[] b;
    private int pos;
    private final StringBuilder out;
    private boolean quiet;

    Reader(byte[] frame, StringBuilder out) {
        this.b = frame;
        this.out = out;
    }

    int pos() { return pos; }
    int remaining() { return b.length - pos; }
    void quiet(boolean q) { quiet = q; }

    private void emit(String label, int start, String value) {
        if (quiet) return;
        int len = pos - start;
        int shown = Math.min(len, 12);
        StringBuilder hex = new StringBuilder();
        for (int i = 0; i < shown; i++) hex.append(String.format("%02x ", b[start + i]));
        if (len > shown) hex.append("..");
        out.append(String.format("    %04x  %-38s %s = %s%n", start, hex, label, value));
    }

    int int16(String label) {
        int s = pos;
        int v = (short) (((b[pos] & 0xff) << 8) | (b[pos + 1] & 0xff));
        pos += 2;
        emit(label + " (INT16)", s, String.valueOf(v));
        return v;
    }

    int int32(String label) {
        int s = pos;
        int v = int32raw();
        emit(label + " (INT32)", s, String.valueOf(v));
        return v;
    }

    private int int32raw() {
        int v = ((b[pos] & 0xff) << 24) | ((b[pos + 1] & 0xff) << 16) | ((b[pos + 2] & 0xff) << 8) | (b[pos + 3] & 0xff);
        pos += 4;
        return v;
    }

    long int64(String label) {
        int s = pos;
        long v = 0;
        for (int i = 0; i < 8; i++) v = (v << 8) | (b[pos++] & 0xff);
        emit(label + " (INT64)", s, String.valueOf(v));
        return v;
    }

    /** INT16 error code shown with its name from the client library. */
    int errorCode(String label) {
        int s = pos;
        int v = (short) (((b[pos] & 0xff) << 8) | (b[pos + 1] & 0xff));
        pos += 2;
        String name;
        try { name = org.apache.kafka.common.protocol.Errors.forCode((short) v).name(); } catch (Exception e) { name = "?"; }
        emit(label + " (INT16)", s, v + " = " + name);
        return v;
    }

    boolean bool(String label) {
        int s = pos;
        boolean v = b[pos++] != 0;
        emit(label + " (BOOLEAN)", s, String.valueOf(v));
        return v;
    }

    String string(String label) {
        int s = pos;
        int n = (short) (((b[pos] & 0xff) << 8) | (b[pos + 1] & 0xff));
        pos += 2;
        String v = null;
        if (n >= 0) {
            v = new String(b, pos, n, StandardCharsets.UTF_8);
            pos += n;
        }
        emit(label + " (NULLABLE_STRING)", s, v == null ? "null" : "\"" + v + "\"");
        return v;
    }

    int uvarint(String label) {
        int s = pos;
        int v = uvarintRaw();
        emit(label + " (UNSIGNED_VARINT)", s, String.valueOf(v));
        return v;
    }

    private int uvarintRaw() {
        int v = 0, shift = 0;
        while (true) {
            int x = b[pos++] & 0xff;
            v |= (x & 0x7f) << shift;
            if ((x & 0x80) == 0) return v;
            shift += 7;
        }
    }

    /** COMPACT_STRING or COMPACT_NULLABLE_STRING: length is stored as N + 1. */
    String cstring(String label) {
        int s = pos;
        int n = uvarintRaw() - 1;
        String v = null;
        if (n >= 0) {
            v = new String(b, pos, n, StandardCharsets.UTF_8);
            pos += n;
        }
        emit(label + " (COMPACT_STRING, len+1=" + (n + 1) + ")", s, v == null ? "null" : "\"" + v + "\"");
        return v;
    }

    /** COMPACT_ARRAY length prefix: stored as N + 1, 0 means null. Returns N (-1 for null). */
    int compactArrayLen(String label) {
        int s = pos;
        int n = uvarintRaw() - 1;
        emit(label + " (COMPACT_ARRAY, len+1=" + (n + 1) + ")", s, n < 0 ? "null" : n + " entries");
        return n;
    }

    int arrayLen(String label) {
        int s = pos;
        int n = int32raw();
        emit(label + " (ARRAY)", s, n + " entries");
        return n;
    }

    UUID uuid(String label) {
        int s = pos;
        long hi = 0, lo = 0;
        for (int i = 0; i < 8; i++) hi = (hi << 8) | (b[pos++] & 0xff);
        for (int i = 0; i < 8; i++) lo = (lo << 8) | (b[pos++] & 0xff);
        UUID u = new UUID(hi, lo);
        emit(label + " (UUID)", s, u.toString());
        return u;
    }

    /** Flexible-version tagged fields (KIP-482): a count, then tag, size and data for each. */
    void taggedFields(String label) {
        int s = pos;
        int n = uvarintRaw();
        if (n == 0) {
            emit(label + " (TAGGED_FIELDS)", s, "none");
            return;
        }
        emit(label + " (TAGGED_FIELDS)", s, n + " field(s)");
        for (int i = 0; i < n; i++) {
            int ts = pos;
            int tag = uvarintRaw();
            int size = uvarintRaw();
            pos += size;
            emit("  tag " + tag, ts, size + " bytes");
        }
    }

    /** COMPACT_BYTES: length stored as N + 1; the payload is skipped and shown as a size. */
    int compactBytes(String label) {
        int s = pos;
        int n = uvarintRaw() - 1;
        if (n > 0) pos += n;
        emit(label + " (COMPACT_BYTES)", s, n < 0 ? "null" : n + " bytes");
        return n;
    }

    /** COMPACT_ARRAY of INT32, printed on one line. */
    int[] compactInt32Array(String label) {
        int s = pos;
        int n = uvarintRaw() - 1;
        int[] v = new int[Math.max(n, 0)];
        for (int i = 0; i < v.length; i++) v[i] = int32raw();
        emit(label + " (COMPACT_ARRAY of INT32)", s, java.util.Arrays.toString(v));
        return v;
    }

    void note(String text) {
        out.append("    (").append(text).append(")\n");
    }

    void appendTable(String table) {
        out.append("    api_keys table (key, min, max):\n").append(table);
    }

    void rest(String label) {
        if (remaining() == 0) return;
        int s = pos;
        pos = b.length;
        emit(label + " (raw)", s, (pos - s) + " bytes");
    }
}
