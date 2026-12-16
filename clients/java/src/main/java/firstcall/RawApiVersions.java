package firstcall;

import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.IOException;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;

/**
 * Hand-built ApiVersions request, no Kafka client library on the wire.
 * Usage: RawApiVersions <host> <port> <version>
 * Version 99 is not supported by any broker, so it triggers the UNSUPPORTED_VERSION fallback.
 * A future version still gets a header v2 (the broker reads it that way for any ApiVersions version of 3 or more) and the v5 body layout.
 */
public final class RawApiVersions {
    public static void main(String[] args) throws IOException {
        String host = args[0];
        int port = Integer.parseInt(args[1]);
        short version = Short.parseShort(args[2]);
        byte[] clientId = "raw-bytes-demo".getBytes(StandardCharsets.UTF_8);
        byte[] sw = "handmade".getBytes(StandardCharsets.UTF_8);
        byte[] swv = "0.0.1".getBytes(StandardCharsets.UTF_8);

        ByteBuffer body = ByteBuffer.allocate(256);
        body.putShort((short) 18);         // request_api_key = ApiVersions
        body.putShort(version);            // request_api_version
        body.putInt(42);                   // correlation_id
        body.putShort((short) clientId.length).put(clientId); // client_id (header always uses a plain STRING)
        if (version >= 3) {
            body.put((byte) 0);            // header v2 tagged fields: none
            body.put((byte) (sw.length + 1)).put(sw);
            body.put((byte) (swv.length + 1)).put(swv);
            if (version >= 5) {
                body.put((byte) 0);        // cluster_id: compact nullable string, 0 = null
                body.putInt(-1);           // node_id: unknown
            }
            body.put((byte) 0);            // body tagged fields: none
        }
        body.flip();
        byte[] payload = new byte[body.remaining()];
        body.get(payload);

        try (Socket s = new Socket(host, port)) {
            DataOutputStream out = new DataOutputStream(s.getOutputStream());
            out.writeInt(payload.length);  // message_size
            out.write(payload);
            out.flush();
            DataInputStream in = new DataInputStream(s.getInputStream());
            int size = in.readInt();
            byte[] resp = new byte[size];
            in.readFully(resp);
            ByteBuffer rb = ByteBuffer.wrap(resp);
            int corr = rb.getInt();
            short err = rb.getShort();
            System.out.printf("sent ApiVersions v%d (%d byte frame); got %d byte response, correlation_id=%d, error_code=%d%n",
                    version, payload.length + 4, size + 4, corr, err);
        }
    }
}
