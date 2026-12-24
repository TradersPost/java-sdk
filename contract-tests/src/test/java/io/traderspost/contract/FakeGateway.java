package io.traderspost.contract;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.*;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.BiConsumer;

/** A tiny RFC 6455 server speaking enough of traderspost.v1 for tests (the JDK has no server-side WebSocket). */
public final class FakeGateway implements Closeable {
    static final com.fasterxml.jackson.databind.ObjectMapper JSON = new com.fasterxml.jackson.databind.ObjectMapper();
    public interface Script { void afterSubscribe(Conn c) throws Exception; }

    public final ServerSocket server;
    public final Set<String> validTickets = ConcurrentHashMap.newKeySet();
    public final Set<String> usedTickets = ConcurrentHashMap.newKeySet();
    public final List<String> received = new CopyOnWriteArrayList<>();
    public final List<String> authHeaders = new CopyOnWriteArrayList<>();
    public final List<String> subprotocolsOffered = new CopyOnWriteArrayList<>();
    public final List<Script> scripts = new CopyOnWriteArrayList<>();
    public volatile int connections;
    public volatile Conn last;
    public final java.util.concurrent.atomic.AtomicInteger pongs = new java.util.concurrent.atomic.AtomicInteger();
    public volatile String expiresAt = "2099-01-01T00:00:00Z";
    public volatile boolean answerPings = true;
    private final ExecutorService pool = Executors.newCachedThreadPool(r -> { Thread t = new Thread(r); t.setDaemon(true); return t; });

    private final String scheme;

    public FakeGateway() throws IOException {
        this(javax.net.ServerSocketFactory.getDefault(), "ws");
    }

    /** A gateway over TLS: {@code factory} makes the server socket (an SSLServerSocketFactory), {@code scheme} is {@code wss}. */
    public FakeGateway(javax.net.ServerSocketFactory factory, String scheme) throws IOException {
        this.scheme = scheme;
        server = factory.createServerSocket(0, 50, java.net.InetAddress.getLoopbackAddress());
        pool.submit(() -> { while (!server.isClosed()) { try { Socket s = server.accept(); pool.submit(() -> serve(s)); } catch (IOException e) { return; } } });
    }

    public String url() { return scheme + "://127.0.0.1:" + server.getLocalPort() + "/stream/market"; }

    /** The address by name, which the certificate of a TLS test names. */
    public String url(String host) { return scheme + "://" + host + ":" + server.getLocalPort() + "/stream/market"; }

    public class Conn {
        final Socket s; final OutputStream out; final InputStream in; public final int index;
        Conn(Socket s, int index) throws IOException { this.s = s; this.out = s.getOutputStream(); this.in = s.getInputStream(); this.index = index; }
        public synchronized void sendText(String t) throws IOException { frame(0x1, t.getBytes(StandardCharsets.UTF_8)); }
        public synchronized void ping() throws IOException { frame(0x9, new byte[0]); }
        /** One text message in two frames, the first not final. */
        public synchronized void sendFragmented(String t) throws IOException {
            byte[] all = t.getBytes(StandardCharsets.UTF_8);
            int cut = all.length / 2;
            out.write(0x01); out.write(cut); out.write(all, 0, cut);
            out.write(0x80); out.write(all.length - cut); out.write(all, cut, all.length - cut);
            out.flush();
        }
        /** The first frame of a text message that is never finished. */
        public synchronized void sendFirstFragment(String t) throws IOException {
            byte[] part = t.getBytes(StandardCharsets.UTF_8);
            out.write(0x01); out.write(part.length); out.write(part);
            out.flush();
        }
        /** One text message in frames of at most 65535 bytes, which is how a message larger than one frame of this server arrives. */
        public synchronized void sendInFrames(String t) throws IOException {
            byte[] all = t.getBytes(StandardCharsets.UTF_8);
            for (int at = 0; at < all.length; at += 0xffff) {
                int length = Math.min(0xffff, all.length - at);
                out.write((at == 0 ? 0x1 : 0x0) | (at + length == all.length ? 0x80 : 0));
                if (length < 126) out.write(length);
                else { out.write(126); out.write(length >> 8); out.write(length); }
                out.write(all, at, length);
            }
            out.flush();
        }
        /** The connection vanishes at once: the FIN goes out now, even while this server's own thread is blocked reading the socket (close() alone leaves the socket open until that read returns). */
        public void drop() throws IOException { try { s.shutdownOutput(); } finally { s.close(); } }
        public synchronized void close(int code, String reason) throws IOException {
            byte[] r = reason.getBytes(StandardCharsets.UTF_8);
            byte[] p = new byte[2 + r.length]; p[0] = (byte) (code >> 8); p[1] = (byte) code; System.arraycopy(r, 0, p, 2, r.length);
            frame(0x8, p);
            try { Thread.sleep(50); } catch (InterruptedException e) { }
            s.close();
        }
        void frame(int op, byte[] payload) throws IOException {
            out.write(0x80 | op);
            if (payload.length < 126) out.write(payload.length);
            else { out.write(126); out.write(payload.length >> 8); out.write(payload.length); }
            out.write(payload); out.flush();
        }
    }

    void serve(Socket s) {
        try {
            BufferedReader r = new BufferedReader(new InputStreamReader(s.getInputStream(), StandardCharsets.ISO_8859_1));
            String line = r.readLine();
            Map<String, String> h = new HashMap<>();
            while ((line = r.readLine()) != null && !line.isEmpty()) { int i = line.indexOf(':'); h.put(line.substring(0, i).trim().toLowerCase(), line.substring(i + 1).trim()); }
            String auth = h.getOrDefault("authorization", "");
            authHeaders.add(auth);
            subprotocolsOffered.add(h.getOrDefault("sec-websocket-protocol", ""));
            String ticket = auth.startsWith("Bearer ") ? auth.substring(7) : "";
            OutputStream out = s.getOutputStream();
            if (!validTickets.contains(ticket) || !usedTickets.add(ticket)) {
                out.write(("HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\n\r\n").getBytes()); out.flush(); s.close(); return;
            }
            String key = h.get("sec-websocket-key");
            String accept = Base64.getEncoder().encodeToString(MessageDigest.getInstance("SHA-1").digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes()));
            out.write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept
                + "\r\nSec-WebSocket-Protocol: traderspost.v1\r\n\r\n").getBytes()); out.flush();
            int idx = connections++;
            Conn c = new Conn(s, idx); last = c;
            c.sendText("{\"type\":\"hello\",\"protocol\":\"traderspost.stream.v1\",\"session_id\":\"ses_" + idx + "\",\"expires_at\":\"" + expiresAt + "\",\"heartbeat_interval_ms\":25000}");
            InputStream in = s.getInputStream(); // reader consumed nothing beyond headers (BufferedReader may have buffered; client sends after hello)
            readLoop(c, r);
        } catch (Exception e) { /* connection ended */ }
    }

    // BufferedReader may hold bytes after the headers; read frames through it (ISO_8859_1 maps bytes 1:1).
    void readLoop(Conn c, BufferedReader r) throws Exception {
        while (true) {
            int b0 = r.read(); if (b0 < 0) return;
            int b1 = r.read();
            long len = b1 & 0x7f;
            if (len == 126) len = (r.read() << 8) | r.read();
            byte[] mask = new byte[4]; for (int i = 0; i < 4; i++) mask[i] = (byte) r.read();
            byte[] p = new byte[(int) len];
            for (int i = 0; i < len; i++) p[i] = (byte) (r.read() ^ mask[i % 4]);
            int op = b0 & 0x0f;
            if (op == 8) { try { c.frame(0x8, p); } catch (IOException e) { } c.s.close(); return; }
            if (op == 10) { pongs.incrementAndGet(); continue; }
            if (op != 1) continue;
            String text = new String(p, StandardCharsets.UTF_8);
            received.add(c.index + ":" + text);
            JsonNode m = JSON.readTree(text);
            String op2 = m.path("op").asText(), id = m.path("id").asText();
            if (op2.equals("ping") && answerPings) c.sendText("{\"type\":\"pong\",\"id\":\"" + id + "\"}");
            else if (op2.equals("subscribe")) {
                c.sendText("{\"type\":\"subscribed\",\"id\":\"" + id + "\",\"subscription_id\":\"sub_1\",\"channels\":[\"quotes\"],\"accounts\":[],\"sources\":[],\"rejected_symbols\":[]}");
                c.sendText("{\"type\":\"quote\",\"subscriptions\":[\"sub_1\"],\"source\":{\"source\":\"massive\"},\"data\":{\"symbol\":\"AAPL\",\"asset_class\":\"us_equity\",\"bid\":\"191.68\",\"ask\":\"191.71\",\"last\":\"191.695\",\"mark\":\"191.695\",\"quoted_at\":\"2026-01-02T15:04:05Z\",\"status\":\"realtime\",\"source\":\"sip\"}}");
                Script sc = c.index < scripts.size() ? scripts.get(c.index) : null;
                if (sc != null) sc.afterSubscribe(c);
            } else if (op2.equals("reauthorize")) c.sendText("{\"type\":\"reauthorized\",\"id\":\"" + id + "\",\"expires_at\":\"" + expiresAt + "\"}");
        }
    }

    @Override public void close() throws IOException { server.close(); pool.shutdownNow(); }
}
