package firstcall;

import java.io.DataInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.ServerSocket;
import java.net.Socket;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * A transparent TCP proxy that prints every Kafka frame crossing it, decoded and annotated.
 * Usage: WireTap <listenPort> <brokerHost> <brokerPort>
 */
public final class WireTap {
    public static void main(String[] args) throws IOException {
        int listen = Integer.parseInt(args[0]);
        String host = args[1];
        int port = Integer.parseInt(args[2]);
        try (ServerSocket server = new ServerSocket(listen)) {
            System.out.printf("WireTap listening on :%d, forwarding to %s:%d%n", listen, host, port);
            AtomicInteger connId = new AtomicInteger();
            while (true) {
                Socket client = server.accept();
                int id = connId.incrementAndGet();
                Socket broker = new Socket(host, port);
                Decoder decoder = new Decoder();
                AtomicInteger frames = new AtomicInteger();
                long[] bytes = new long[2];
                Object lock = new Object();
                synchronized (System.out) {
                    System.out.printf("%n==== connection %d opened from port %d (TCP connect is the only thing before the first frame) ====%n", id, client.getPort());
                }
                Thread up = pump("c2b-" + id, client, broker, true, decoder, frames, bytes, lock);
                Thread down = pump("b2c-" + id, broker, client, false, decoder, frames, bytes, lock);
                new Thread(() -> {
                    try { up.join(); down.join(); } catch (InterruptedException ignored) { }
                    synchronized (System.out) {
                        System.out.printf("%n==== connection %d closed: %d frames, %d bytes client->broker, %d bytes broker->client ====%n",
                                id, frames.get(), bytes[0], bytes[1]);
                    }
                }).start();
            }
        }
    }

    private static Thread pump(String name, Socket from, Socket to, boolean isRequest, Decoder d,
                               AtomicInteger frames, long[] bytes, Object lock) {
        Thread t = new Thread(() -> {
            try (InputStream in = from.getInputStream(); OutputStream out = to.getOutputStream()) {
                DataInputStream din = new DataInputStream(in);
                while (true) {
                    byte[] hdr = new byte[4];
                    din.readFully(hdr);
                    int size = ((hdr[0] & 0xff) << 24) | ((hdr[1] & 0xff) << 16) | ((hdr[2] & 0xff) << 8) | (hdr[3] & 0xff);
                    byte[] frame = new byte[4 + size];
                    System.arraycopy(hdr, 0, frame, 0, 4);
                    din.readFully(frame, 4, size);
                    String text;
                    synchronized (lock) {
                        int n = frames.incrementAndGet();
                        bytes[isRequest ? 0 : 1] += frame.length;
                        text = isRequest ? d.request(frame, n) : d.response(frame, n);
                    }
                    synchronized (System.out) { System.out.print(text); System.out.flush(); }
                    out.write(frame);
                    out.flush();
                }
            } catch (IOException ignored) {
            } finally {
                try { to.shutdownOutput(); } catch (IOException ignored) { }
                try { from.close(); to.close(); } catch (IOException ignored) { }
            }
        }, name);
        t.start();
        return t;
    }
}
