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
 * Usage: WireTap <listenPort>=<brokerHost>:<brokerPort>@<label> ...   (one argument per broker)
 */
public final class WireTap {
    private static final AtomicInteger CONN_IDS = new AtomicInteger();

    public static void main(String[] args) throws IOException {
        for (String a : args) {
            String label = a.contains("@") ? a.substring(a.indexOf('@') + 1) : "broker";
            String spec = a.contains("@") ? a.substring(0, a.indexOf('@')) : a;
            int listen = Integer.parseInt(spec.substring(0, spec.indexOf('=')));
            String target = spec.substring(spec.indexOf('=') + 1);
            String host = target.substring(0, target.lastIndexOf(':'));
            int port = Integer.parseInt(target.substring(target.lastIndexOf(':') + 1));
            ServerSocket server = new ServerSocket(listen);
            System.out.printf("WireTap :%d -> %s:%d (%s)%n", listen, host, port, label);
            Thread t = new Thread(() -> acceptLoop(server, host, port, label, listen), "accept-" + listen);
            t.start();
        }
        System.out.flush();
    }

    private static void acceptLoop(ServerSocket server, String host, int port, String label, int listen) {
        try {
            while (true) {
                Socket client = server.accept();
                int id = CONN_IDS.incrementAndGet();
                Socket broker = new Socket(host, port);
                Decoder decoder = new Decoder();
                AtomicInteger frames = new AtomicInteger();
                long[] bytes = new long[2];
                Object lock = new Object();
                synchronized (System.out) {
                    System.out.printf("%n==== connection %d opened to %s via tap :%d (client port %d) ====%n", id, label, listen, client.getPort());
                }
                Thread up = pump("c2b-" + id, client, broker, true, decoder, frames, bytes, lock, label, id);
                Thread down = pump("b2c-" + id, broker, client, false, decoder, frames, bytes, lock, label, id);
                new Thread(() -> {
                    try { up.join(); down.join(); } catch (InterruptedException ignored) { }
                    synchronized (System.out) {
                        System.out.printf("%n==== connection %d to %s closed: %d frames, %d bytes client->broker, %d bytes broker->client ====%n",
                                id, label, frames.get(), bytes[0], bytes[1]);
                    }
                }).start();
            }
        } catch (IOException e) {
            System.err.println("accept failed: " + e);
        }
    }

    private static Thread pump(String name, Socket from, Socket to, boolean isRequest, Decoder d,
                               AtomicInteger frames, long[] bytes, Object lock, String label, int connId) {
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
                        text = isRequest ? d.request(frame, n, label, connId) : d.response(frame, n, label, connId);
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
