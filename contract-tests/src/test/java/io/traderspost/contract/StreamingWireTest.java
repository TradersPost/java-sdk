package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.TradersPostConfigurationException;
import io.traderspost.model.StreamingEndpoint;
import io.traderspost.model.StreamingEndpoints;
import io.traderspost.model.StreamingSession;
import io.traderspost.stream.StreamBuilder;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSession;
import io.traderspost.stream.StreamSubscription;
import io.traderspost.stream.WebSocketConnector;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;

/** The stream over a real WebSocket of the JDK, against a small RFC 6455 server: what the fake connector cannot show. */
@ResourceLock(value = "stream-threads", mode = ResourceAccessMode.READ)
class StreamingWireTest {
    private static StreamBuilder builder(FakeGateway gateway, AtomicInteger sessions, FakeStreamConnector.Clock clock) {
        return builder(gateway, sessions).clock(clock);
    }

    private static StreamBuilder builder(FakeGateway gateway, AtomicInteger sessions) {
        return new StreamBuilder(() -> {
            String ticket = "wire-ticket-" + sessions.incrementAndGet();
            gateway.validTickets.add(ticket);
            return new StreamingSession().subprotocol("traderspost.v1").endpoints(new StreamingEndpoints()
                .market(new StreamingEndpoint().url(gateway.url()).ticket(ticket)));
        }, null).backoff(Duration.ofMillis(50), Duration.ofMillis(200), Duration.ZERO);
    }

    private static <T extends StreamEvent> T await(StreamSession session, Class<T> type) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
        java.util.List<StreamEvent> seen = new java.util.ArrayList<>();
        while (System.nanoTime() < until) {
            StreamEvent event = session.poll(Duration.ofMillis(100));
            if (type.isInstance(event)) {
                return type.cast(event);
            }
            if (event != null) {
                seen.add(event);
            }
        }
        StringBuilder dump = new StringBuilder();
        Thread.getAllStackTraces().forEach((t, st) -> {
            if (t.getName().startsWith("traderspost-stream") || t.getName().contains("HttpClient")) {
                dump.append("\n").append(t.getName()).append(" ").append(t.getState());
                for (int i = 0; i < Math.min(st.length, 8); i++) {
                    dump.append("\n    ").append(st[i]);
                }
            }
        });
        throw new AssertionError("no " + type.getSimpleName() + " came; saw " + seen + dump);
    }

    // JDK 21 gave HttpClient a close() that waits for an open WebSocket.
    @Test
    void closingTheClientEndsItsOpenStreamAndReturns() throws Exception {
        com.sun.net.httpserver.HttpServer api = com.sun.net.httpserver.HttpServer.create(new java.net.InetSocketAddress("127.0.0.1", 0), 0);
        try (FakeGateway gateway = new FakeGateway()) {
            gateway.validTickets.add("wire-ticket");
            api.createContext("/", exchange -> {
                byte[] body = ("{\"subprotocol\":\"traderspost.v1\",\"endpoints\":{\"market\":{\"url\":\"" + gateway.url() + "\",\"ticket\":\"wire-ticket\",\"expires_at\":\"2099-01-02T15:05:05Z\"}}}")
                    .getBytes(java.nio.charset.StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "application/json");
                exchange.sendResponseHeaders(201, body.length);
                exchange.getResponseBody().write(body);
                exchange.close();
            });
            api.start();
            io.traderspost.TradersPostClient client = io.traderspost.TradersPostClient.builder().token("t").baseUrl("http://127.0.0.1:" + api.getAddress().getPort()).build();
            StreamSession stream = client.stream().quotes("AAPL").open();
            await(stream, StreamEvent.Hello.class);
            Thread closer = new Thread(client::close);
            closer.setDaemon(true);

            closer.start();
            closer.join(TimeUnit.SECONDS.toMillis(15));

            boolean returned = !closer.isAlive();
            stream.close();
            assertTrue(returned, "close() did not return while the stream was open");
            assertTrue(stream.isClosed());
        } finally {
            api.stop(0);
        }
    }

    @Test
    void handshakeSendsTheTicketAndTheSubprotocolThenHelloSubscribeAndAQuoteArrive() throws Exception {
        try (FakeGateway gateway = new FakeGateway(); StreamSession stream = builder(gateway, new AtomicInteger()).subscribe(StreamSubscription.quotes("AAPL")).open()) {
            await(stream, StreamEvent.Hello.class);
            StreamEvent.QuoteUpdate quote = await(stream, StreamEvent.QuoteUpdate.class);

            assertEquals("Bearer wire-ticket-1", gateway.authHeaders.get(0));
            assertEquals("traderspost.v1", gateway.subprotocolsOffered.get(0));
            assertEquals("191.68", quote.getQuote().getBid());
            assertTrue(gateway.received.stream().anyMatch(m -> m.contains("\"op\":\"subscribe\"") && m.contains("AAPL")));
        }
    }

    @Test
    void aMessageInTwoFragmentsIsOneEventAndServerPingsAreAnsweredWhileTheStreamIsRead() throws Exception {
        try (FakeGateway gateway = new FakeGateway(); StreamSession stream = builder(gateway, new AtomicInteger()).subscribe(StreamSubscription.quotes("AAPL")).open()) {
            await(stream, StreamEvent.QuoteUpdate.class);

            gateway.last.sendFragmented("{\"type\":\"error\",\"id\":\"s1\",\"code\":\"limit_exceeded\",\"message\":\"Too many symbols for the plan, so say the limits\"}");
            gateway.last.ping();
            gateway.last.ping();

            StreamEvent.ErrorMessage error = await(stream, StreamEvent.ErrorMessage.class);
            assertEquals("limit_exceeded", error.getCode());
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (gateway.pongs.get() < 2 && System.nanoTime() < until) {
                Thread.sleep(10);
            }
            assertTrue(gateway.pongs.get() >= 2, "the JDK answers the server's pings: " + gateway.pongs.get());
        }
    }

    @Test
    void aDroppedConnectionReconnectsWithANewSessionAndSubscribesAgain() throws Exception {
        AtomicInteger sessions = new AtomicInteger();
        FakeStreamConnector.Clock clock = new FakeStreamConnector.Clock();
        try (FakeGateway gateway = new FakeGateway(); StreamSession stream = builder(gateway, sessions, clock).subscribe(StreamSubscription.quotes("AAPL")).open()) {
            await(stream, StreamEvent.Hello.class);
            await(stream, StreamEvent.QuoteUpdate.class);
            // The JDK client can miss the end of a connection that arrives in the instant it is still taking in a message (then only the
            // 60 seconds of silence ends the socket): let it finish that, so the test is about the reconnect and not about that instant.
            Thread.sleep(150);
            gateway.last.drop();

            StreamEvent.Reconnecting reconnecting = await(stream, StreamEvent.Reconnecting.class);
            assertEquals(1006, reconnecting.getCode());
            clock.advance(reconnecting.getDelay());
            await(stream, StreamEvent.Hello.class);
            await(stream, StreamEvent.QuoteUpdate.class);

            assertEquals(2, sessions.get(), "one session for each connection");
            assertEquals("Bearer wire-ticket-2", gateway.authHeaders.get(1));
            assertEquals(2, gateway.received.stream().filter(m -> m.contains("\"op\":\"subscribe\"")).count());
        }
    }

    @Test
    void aConnectionDroppedInTheMiddleOfAFragmentedMessageReconnectsAndKeepsNothingOfIt() throws Exception {
        FakeStreamConnector.Clock clock = new FakeStreamConnector.Clock();
        try (FakeGateway gateway = new FakeGateway(); StreamSession stream = builder(gateway, new AtomicInteger(), clock).subscribe(StreamSubscription.quotes("AAPL")).open()) {
            await(stream, StreamEvent.QuoteUpdate.class);
            gateway.last.sendFirstFragment("{\"type\":\"error\",\"code\":\"limit_");
            // As above: the JDK can miss an end that arrives while it takes a frame in.
            Thread.sleep(150);
            gateway.last.drop();

            StreamEvent.Reconnecting reconnecting = await(stream, StreamEvent.Reconnecting.class);
            assertEquals(1006, reconnecting.getCode());
            clock.advance(reconnecting.getDelay());
            assertTrue(await(stream, StreamEvent.QuoteUpdate.class).getRaw().startsWith("{\"type\":\"quote\""));
        }
    }

    @Test
    void theJdkConnectorHandsOverNoFurtherMessageUntilTheStreamAsksForIt() throws Exception {
        try (FakeGateway gateway = new FakeGateway()) {
            gateway.validTickets.add("held");
            java.util.concurrent.BlockingQueue<String> handed = new java.util.concurrent.LinkedBlockingQueue<>();
            WebSocketConnector.Connection connection = WebSocketConnector.jdk(null).connect(java.net.URI.create(gateway.url()), "traderspost.v1", "held",
                new WebSocketConnector.Handler() {
                    @Override
                    public void onText(String text) {
                        handed.add(text);
                    }

                    @Override
                    public void onClose(int code, String reason) {
                        handed.add("closed " + code);
                    }

                    @Override
                    public void onError(Throwable error) {
                        handed.add("failed " + error);
                    }
                }, Duration.ofSeconds(5));
            try {
                assertTrue(handed.poll(5, TimeUnit.SECONDS).contains("\"hello\""));
                gateway.last.sendText("{\"type\":\"second\"}");
                gateway.last.sendText("{\"type\":\"third\"}");

                assertEquals(null, handed.poll(300, TimeUnit.MILLISECONDS), "nothing more until it is asked for");
                connection.request();
                assertTrue(handed.poll(5, TimeUnit.SECONDS).contains("second"));
                assertEquals(null, handed.poll(300, TimeUnit.MILLISECONDS), "one for each request");
                connection.request();
                assertTrue(handed.poll(5, TimeUnit.SECONDS).contains("third"));
            } finally {
                connection.abort();
            }
        }
    }

    @Test
    void aClientThatFollowsRedirectsIsRefusedForTheSockets() {
        HttpClient following = HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NORMAL).build();

        assertThrows(TradersPostConfigurationException.class, () -> WebSocketConnector.jdk(following));
        assertThrows(TradersPostConfigurationException.class,
            () -> new StreamBuilder(StreamingSession::new, null).quotes("AAPL").httpClient(following).open().close());
        assertThrows(TradersPostConfigurationException.class,
            () -> new StreamBuilder(StreamingSession::new, following).quotes("AAPL").open().close());
    }

    @Test
    void aMessageOfOneMebibyteArrivesAndALargerOneFailsTheSocket() throws Exception {
        // Two bytes each in UTF-8: the limit counts the bytes on the wire, not the characters.
        String mebibyte = "\u00e9".repeat(1 << 19);
        try (FakeGateway gateway = new FakeGateway()) {
            gateway.validTickets.add("big");
            BlockingQueue<String> handed = new LinkedBlockingQueue<>();
            WebSocketConnector.Connection connection = WebSocketConnector.jdk(null).connect(URI.create(gateway.url()), "traderspost.v1", "big",
                recording(handed), Duration.ofSeconds(5));
            try {
                assertTrue(handed.poll(5, TimeUnit.SECONDS).contains("\"hello\""));
                gateway.last.sendInFrames(mebibyte);
                connection.request();
                assertEquals(mebibyte, handed.poll(5, TimeUnit.SECONDS));

                gateway.last.sendInFrames(mebibyte + "x");
                connection.request();
                assertEquals("failed java.io.IOException: A WebSocket message was larger than 1048576 bytes.", handed.poll(5, TimeUnit.SECONDS));
            } finally {
                connection.abort();
            }
        }
    }

    private static WebSocketConnector.Handler recording(BlockingQueue<String> handed) {
        return new WebSocketConnector.Handler() {
            @Override
            public void onText(String text) {
                handed.add(text);
            }

            @Override
            public void onClose(int code, String reason) {
                handed.add("closed " + code);
            }

            @Override
            public void onError(Throwable error) {
                handed.add("failed " + error);
            }
        };
    }

    @Test
    void aRefusedHandshakeIsRetriedWithANewSession() throws Exception {
        AtomicInteger sessions = new AtomicInteger();
        FakeStreamConnector.Clock clock = new FakeStreamConnector.Clock();
        try (FakeGateway gateway = new FakeGateway(); StreamSession stream = new StreamBuilder(() -> {
            int n = sessions.incrementAndGet();
            if (n > 1) {
                gateway.validTickets.add("ok-" + n);
            }
            return new StreamingSession().subprotocol("traderspost.v1").endpoints(new StreamingEndpoints()
                .market(new StreamingEndpoint().url(gateway.url()).ticket(n == 1 ? "refused" : "ok-" + n)));
        }, null).clock(clock).backoff(Duration.ofMillis(50), Duration.ofMillis(200), Duration.ZERO).subscribe(StreamSubscription.quotes("AAPL")).open()) {
            StreamEvent.Reconnecting reconnecting = await(stream, StreamEvent.Reconnecting.class);
            assertTrue(reconnecting.getReason().contains("401"), reconnecting.getReason());
            assertTrue(!reconnecting.getReason().contains("refused-ticket"));
            clock.advance(reconnecting.getDelay());
            await(stream, StreamEvent.Hello.class);
        }
    }

    private static StreamBuilder against(java.net.ServerSocket server) {
        return new StreamBuilder(() -> new StreamingSession().subprotocol("traderspost.v1").endpoints(new StreamingEndpoints()
            .market(new StreamingEndpoint().url("ws://127.0.0.1:" + server.getLocalPort() + "/s").ticket("ticket"))), null)
            .backoff(Duration.ofMillis(50), Duration.ofMillis(200), Duration.ZERO);
    }

    /** Reads the request of the upgrade and answers its Sec-WebSocket-Key. */
    private static String upgradeKey(java.net.Socket socket) throws java.io.IOException {
        java.io.BufferedReader reader = new java.io.BufferedReader(new java.io.InputStreamReader(socket.getInputStream(), java.nio.charset.StandardCharsets.ISO_8859_1));
        String key = null;
        String line;
        while ((line = reader.readLine()) != null && !line.isEmpty()) {
            if (line.toLowerCase(java.util.Locale.ROOT).startsWith("sec-websocket-key:")) {
                key = line.substring(line.indexOf(':') + 1).trim();
            }
        }
        return key;
    }

    @Test
    void closingDuringASlowHandshakeReturnsAtOnceAndTheSocketIsNotLeftOpen() throws Exception {
        try (java.net.ServerSocket server = new java.net.ServerSocket(0, 5, java.net.InetAddress.getLoopbackAddress())) {
            StreamSession stream = against(server).quotes("AAPL").open();
            try (java.net.Socket socket = server.accept()) {
                socket.setSoTimeout(10_000);
                String key = upgradeKey(socket);
                long started = System.nanoTime();

                stream.close();

                assertTrue(System.nanoTime() - started < TimeUnit.SECONDS.toNanos(4), "close() waited for the handshake");
                String accept = java.util.Base64.getEncoder().encodeToString(java.security.MessageDigest.getInstance("SHA-1")
                    .digest((key + "258EAFA5-E914-47DA-95CA-C5AB0DC85B11").getBytes(java.nio.charset.StandardCharsets.ISO_8859_1)));
                int left;
                try {
                    socket.getOutputStream().write(("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: " + accept
                        + "\r\nSec-WebSocket-Protocol: traderspost.v1\r\n\r\n").getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));
                    while ((left = socket.getInputStream().read()) >= 0) {
                        // a close frame, if the client sends one before it goes
                    }
                } catch (java.net.SocketException gone) {
                    // reset: the client had already closed its end
                }
            }
        }
    }

    @Test
    void aRefusedHandshakeThatSaysADateIsWaitedForUntilThen() throws Exception {
        try (java.net.ServerSocket server = new java.net.ServerSocket(0, 5, java.net.InetAddress.getLoopbackAddress())) {
            try (StreamSession stream = against(server).quotes("AAPL").open(); java.net.Socket socket = server.accept()) {
                upgradeKey(socket);
                String date = java.time.format.DateTimeFormatter.RFC_1123_DATE_TIME.format(java.time.ZonedDateTime.now(java.time.ZoneOffset.UTC).plusSeconds(120));
                socket.getOutputStream().write(("HTTP/1.1 503 Unavailable\r\nRetry-After: " + date + "\r\nContent-Length: 0\r\n\r\n").getBytes(java.nio.charset.StandardCharsets.ISO_8859_1));

                Duration delay = await(stream, StreamEvent.Reconnecting.class).getDelay();

                assertTrue(delay.getSeconds() > 100 && delay.getSeconds() <= 120, delay.toString());
            }
        }
    }
}
