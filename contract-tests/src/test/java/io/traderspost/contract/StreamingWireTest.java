package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.model.StreamingEndpoint;
import io.traderspost.model.StreamingEndpoints;
import io.traderspost.model.StreamingSession;
import io.traderspost.stream.StreamBuilder;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSession;
import io.traderspost.stream.StreamSubscription;
import io.traderspost.stream.WebSocketConnector;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;

/** The stream over a real WebSocket of the JDK, against a small RFC 6455 server: what the fake connector cannot show. */
class StreamingWireTest {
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
        try (FakeGateway gateway = new FakeGateway(); StreamSession stream = builder(gateway, sessions).subscribe(StreamSubscription.quotes("AAPL")).open()) {
            await(stream, StreamEvent.Hello.class);
            await(stream, StreamEvent.QuoteUpdate.class);
            // The JDK client can miss the end of a connection that arrives in the instant it is still taking in a message (then only the
            // 60 seconds of silence ends the socket): let it finish that, so the test is about the reconnect and not about that instant.
            Thread.sleep(150);
            gateway.last.drop();

            StreamEvent.Reconnecting reconnecting = await(stream, StreamEvent.Reconnecting.class);
            assertEquals(1006, reconnecting.getCode());
            await(stream, StreamEvent.Hello.class);
            await(stream, StreamEvent.QuoteUpdate.class);

            assertEquals(2, sessions.get(), "one session for each connection");
            assertEquals("Bearer wire-ticket-2", gateway.authHeaders.get(1));
            assertEquals(2, gateway.received.stream().filter(m -> m.contains("\"op\":\"subscribe\"")).count());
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
    void aRefusedHandshakeIsRetriedWithANewSession() throws Exception {
        AtomicInteger sessions = new AtomicInteger();
        try (FakeGateway gateway = new FakeGateway(); StreamSession stream = new StreamBuilder(() -> {
            int n = sessions.incrementAndGet();
            if (n > 1) {
                gateway.validTickets.add("ok-" + n);
            }
            return new StreamingSession().subprotocol("traderspost.v1").endpoints(new StreamingEndpoints()
                .market(new StreamingEndpoint().url(gateway.url()).ticket(n == 1 ? "refused" : "ok-" + n)));
        }, null).backoff(Duration.ofMillis(50), Duration.ofMillis(200), Duration.ZERO).subscribe(StreamSubscription.quotes("AAPL")).open()) {
            StreamEvent.Reconnecting reconnecting = await(stream, StreamEvent.Reconnecting.class);
            assertTrue(reconnecting.getReason().contains("401"), reconnecting.getReason());
            assertTrue(!reconnecting.getReason().contains("refused-ticket"));
            await(stream, StreamEvent.Hello.class);
        }
    }
}
