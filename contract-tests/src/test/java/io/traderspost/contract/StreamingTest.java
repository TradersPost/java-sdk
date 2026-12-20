package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.TradersPostAuthenticationException;
import io.traderspost.model.StreamingEndpoint;
import io.traderspost.model.StreamingEndpoints;
import io.traderspost.model.StreamingSession;
import io.traderspost.stream.Overflow;
import io.traderspost.stream.StreamBuilder;
import io.traderspost.stream.StreamConnectException;
import io.traderspost.stream.StreamEndpoint;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamMessageType;
import io.traderspost.stream.StreamSession;
import io.traderspost.stream.StreamState;
import io.traderspost.stream.StreamSubscription;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

/** The stream against a gateway that lives in memory and a clock that moves when the test says: no network, no real waiting. */
class StreamingTest {
    private static final String PONG = "{\"type\":\"pong\",\"id\":\"p\"}";
    private static final String QUOTE = "{\"type\":\"quote\",\"subscriptions\":[\"sub_1\"],\"source\":{\"connection_account_id\":\"acc\",\"mode\":\"paper\",\"broker_slug\":\"alpaca\",\"platform_broker_slug\":\"alpaca\"},"
        + "\"data\":{\"symbol\":\"AAPL\",\"asset_class\":\"us_equity\",\"bid\":\"191.68\",\"ask\":\"191.71\",\"last\":\"191.695\",\"mark\":null,\"quoted_at\":\"2026-01-02T15:04:05Z\",\"status\":\"realtime\",\"source\":\"sip\"},\"ts\":\"2026-01-02T15:04:06Z\"}";

    private final FakeStreamConnector connector = new FakeStreamConnector();
    private final FakeStreamConnector.Clock clock = new FakeStreamConnector.Clock();
    private final AtomicInteger sessions = new AtomicInteger();
    private final List<StreamSession> open = new CopyOnWriteArrayList<>();
    private volatile RuntimeException sessionFailure;

    StreamingTest() {
        connector.hello = hello(Duration.ofMinutes(15));
    }

    @AfterEach
    void closeEverything() {
        open.forEach(StreamSession::close);
    }

    private String hello(Duration lasts) {
        OffsetDateTime expires = clock.now().atOffset(ZoneOffset.UTC).plus(lasts);
        return "{\"type\":\"hello\",\"ts\":\"2026-01-02T15:04:06Z\",\"protocol\":\"traderspost.stream.v1\",\"session_id\":\"ses_1\",\"expires_at\":\"" + expires + "\",\"heartbeat_interval_ms\":25000}";
    }

    private StreamBuilder builder() {
        return new StreamBuilder(() -> {
            if (sessionFailure != null) {
                throw sessionFailure;
            }
            int n = sessions.incrementAndGet();
            return new StreamingSession().subprotocol("traderspost.v1").endpoints(new StreamingEndpoints()
                .market(new StreamingEndpoint().url("wss://stream.test/stream/market").ticket("market-ticket-" + n))
                .trading(new StreamingEndpoint().url("wss://stream.test/stream/trading").ticket("trading-ticket-" + n)));
        }, null).connector(connector).clock(clock).random(() -> 0.0);
    }

    private StreamSession start(StreamBuilder builder) {
        StreamSession session = builder.open();
        open.add(session);
        return session;
    }

    private static <T extends StreamEvent> T await(StreamSession session, Class<T> type) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < until) {
            StreamEvent event = session.poll(Duration.ofMillis(50));
            if (type.isInstance(event)) {
                return type.cast(event);
            }
        }
        throw new AssertionError("no " + type.getSimpleName() + " came");
    }

    /** Lets time pass in steps, with a pong from the server at each, so nothing looks silent. */
    private void elapse(FakeStreamConnector.Conn conn, Duration total) throws InterruptedException {
        for (Duration done = Duration.ZERO; done.compareTo(total) < 0; done = done.plusSeconds(10)) {
            clock.advance(Duration.ofSeconds(10));
            conn.server(PONG);
            Thread.sleep(8);
        }
        Thread.sleep(30);
    }

    private static void until(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > until) {
                throw new AssertionError("the condition never held");
            }
            Thread.sleep(2);
        }
    }

    @Test
    void connectsWithTheSubprotocolAndTheTicketOfItsEndpointAndSubscribesAfterHello() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL", "MSFT").minIntervalMs(250)));

        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        StreamEvent.Hello hello = await(stream, StreamEvent.Hello.class);

        assertEquals("traderspost.v1", socket.subprotocol);
        assertEquals("market-ticket-1", socket.ticket);
        assertEquals("wss://stream.test/stream/market", socket.url.toString());
        assertEquals(StreamEndpoint.MARKET, hello.getEndpoint());
        assertEquals("ses_1", hello.getSessionId());
        assertEquals(25000, hello.getHeartbeatIntervalMs());
        until(() -> socket.count("\"op\":\"subscribe\"") == 1);
        String subscribe = socket.sent.get(0);
        assertTrue(subscribe.contains("\"channels\":[\"quotes\"]") && subscribe.contains("\"symbols\":[\"AAPL\",\"MSFT\"]") && subscribe.contains("\"min_interval_ms\":250"), subscribe);
        assertEquals(1, connector.connections.size(), "only the market endpoint was asked for");
    }

    @Test
    void readsQuotesOrdersPositionsAndSnapshotsAsTypedEventsWithDecimalStrings() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.ordersAndPositions()));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        assertEquals("trading-ticket-1", socket.ticket);
        await(stream, StreamEvent.Hello.class);
        socket.server("{\"type\":\"order\",\"ts\":\"2026-01-02T15:04:07Z\",\"subscriptions\":[\"sub_1\"],\"connection_account_id\":\"acc\",\"mode\":\"live\",\"broker_slug\":\"tradier\",\"platform_broker_slug\":\"tradier\","
            + "\"stream\":\"orders\",\"seq\":7,\"event\":\"partially_filled\",\"data\":{\"id\":\"o1\",\"symbol\":\"AAPL\",\"quantity\":\"10\",\"status\":\"open\"},\"fill\":{\"execution_id\":\"e1\",\"quantity\":\"4\",\"price\":\"191.5\"}}");
        socket.server("{\"type\":\"position\",\"ts\":\"2026-01-02T15:04:08Z\",\"subscriptions\":[\"sub_1\"],\"connection_account_id\":\"acc\",\"mode\":\"live\",\"broker_slug\":\"tradier\",\"platform_broker_slug\":\"tradier\","
            + "\"stream\":\"positions\",\"seq\":8,\"data\":{\"symbol\":\"AAPL\",\"side\":\"short\",\"quantity\":\"-4\",\"closed\":false,\"average_entry_price\":\"191.5\"}}");
        socket.server("{\"type\":\"snapshot\",\"ts\":\"2026-01-02T15:04:09Z\",\"subscription_id\":\"sub_1\",\"connection_account_id\":\"acc\",\"mode\":\"paper\",\"broker_slug\":\"alpaca\",\"platform_broker_slug\":\"alpaca\","
            + "\"stream\":\"positions\",\"seq\":9,\"as_of\":\"2026-01-02T15:04:09Z\",\"reason\":\"subscribe\",\"part\":1,\"parts\":2,\"data\":[{\"symbol\":\"AAPL\",\"asset_class\":\"us_equity\",\"side\":\"long\",\"quantity\":\"5\",\"average_entry_price\":\"190.10\",\"unrealized_pl\":\"8.00\",\"market_value\":\"958.50\"}]}");

        StreamEvent.OrderUpdate order = await(stream, StreamEvent.OrderUpdate.class);
        assertEquals(7, order.getSeq());
        assertEquals("partially_filled", order.getEvent());
        assertEquals("10", order.getOrder().getQuantity());
        assertEquals("tradier", order.getSource().getBrokerSlug());
        assertEquals("4", order.getFill().getQuantity());
        StreamEvent.PositionUpdate position = await(stream, StreamEvent.PositionUpdate.class);
        assertEquals("-4", position.getPosition().getQuantity());
        assertFalse(position.getPosition().isClosed());
        StreamEvent.Snapshot snapshot = await(stream, StreamEvent.Snapshot.class);
        assertEquals(2, snapshot.getParts());
        assertEquals("subscribe", snapshot.getReason());
        assertEquals("958.50", snapshot.getPositions().get(0).getMarketValue());
    }

    @Test
    void aQuoteIsTypedAndANullMarkStaysNull() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        connector.awaitConnection(0).server(QUOTE);

        StreamEvent.QuoteUpdate quote = await(stream, StreamEvent.QuoteUpdate.class);

        assertEquals("191.68", quote.getQuote().getBid());
        assertNull(quote.getQuote().getMark());
        assertEquals("acc", quote.getSource().getConnectionAccountId());
        assertEquals(StreamMessageType.QUOTE, quote.getType());
        assertEquals("sip", quote.getQuote().getSource());
    }

    @Test
    void anUnknownMessageTypeAndABrokenFrameAreKeptAndNeverBreakTheStream() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        socket.server("{\"type\":\"futures.margin\",\"x\":{\"a\":1}}");
        socket.server("not json at all");
        socket.server("{\"type\":\"account.status\",\"connection_account_id\":\"acc\",\"mode\":\"paper\",\"channel\":\"quotes\",\"state\":\"a_state_from_the_future\",\"brand_new_field\":1}");

        StreamEvent.Unknown unknown = await(stream, StreamEvent.Unknown.class);
        assertEquals("futures.margin", unknown.getType().getValue());
        assertFalse(unknown.getType().isKnown());
        assertTrue(unknown.getRaw().contains("\"a\":1"));
        assertEquals("not json at all", await(stream, StreamEvent.Unknown.class).getRaw());
        StreamEvent.AccountStatus status = await(stream, StreamEvent.AccountStatus.class);
        assertEquals("a_state_from_the_future", status.getState().getValue());
        assertFalse(status.getState().isKnown());
        assertSame(StreamState.OPEN, StreamState.fromValue("open"));
    }

    @Test
    void theStreamAsksForTheNextMessageOnlyAfterItHandledTheLast() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        until(() -> socket.requests.get() == 1);
        socket.server(QUOTE);
        await(stream, StreamEvent.QuoteUpdate.class);
        until(() -> socket.requests.get() == 2);
    }

    @Test
    void pingsEveryTwentySecondsAndAMissingAnswerIsSilenceThatReconnectsWithANewSession() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);

        clock.advance(Duration.ofSeconds(21));
        until(() -> socket.count("\"op\":\"ping\"") == 1);

        clock.advance(Duration.ofSeconds(41));
        StreamEvent.Reconnecting reconnecting = await(stream, StreamEvent.Reconnecting.class);
        assertEquals(1006, reconnecting.getCode());
        assertTrue(socket.aborted, "a silent socket is dropped");
        assertEquals(Duration.ofSeconds(1), reconnecting.getDelay());
        clock.advance(Duration.ofSeconds(2));
        FakeStreamConnector.Conn again = connector.awaitConnection(1);
        assertEquals("market-ticket-2", again.ticket, "a ticket works once: every connection opens a new session");
        await(stream, StreamEvent.Hello.class);
        until(() -> again.count("\"op\":\"subscribe\"") == 1);
    }

    @Test
    void goodbyeWithReconnectAfterSetsTheWaitAndTheSubscriptionsComeBackOnTheNewSocket() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")).subscribe(StreamSubscription.ordersAndPositions()));
        FakeStreamConnector.Conn first = connector.awaitConnection(0);
        FakeStreamConnector.Conn second = connector.awaitConnection(1);
        FakeStreamConnector.Conn market = first.ticket.startsWith("market") ? first : second;
        until(() -> market.count("\"op\":\"subscribe\"") == 1);

        market.server("{\"type\":\"goodbye\",\"reason\":\"going_away\",\"reconnect_after_ms\":4000}");
        market.serverClose(4503, "going away");

        StreamEvent.Reconnecting reconnecting;
        do {
            reconnecting = await(stream, StreamEvent.Reconnecting.class);
        } while (reconnecting.getEndpoint() != StreamEndpoint.MARKET);
        assertEquals(Duration.ofMillis(4000), reconnecting.getDelay());
        assertEquals(4503, reconnecting.getCode());
        Thread.sleep(50);
        assertEquals(2, connector.connections.size(), "it waits as long as the server asked");
        clock.advance(Duration.ofSeconds(4));
        FakeStreamConnector.Conn back = connector.awaitConnection(2);
        until(() -> back.count("\"op\":\"subscribe\"") == 1);
        assertTrue(back.sent.get(0).contains("\"symbols\":[\"AAPL\"]"));
    }

    @Test
    void failedConnectionsBackOffExponentiallyAndAHandshakeRetryAfterIsObeyed() throws Exception {
        connector.plan.add(new StreamConnectException("down", 0, null, null));
        connector.plan.add(new StreamConnectException("down", 0, null, null));
        connector.plan.add(new StreamConnectException("full", 503, Duration.ofSeconds(7), null));
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));

        StreamEvent.Reconnecting first = await(stream, StreamEvent.Reconnecting.class);
        assertEquals(Duration.ofSeconds(1), first.getDelay());
        assertEquals(1, first.getAttempt(), "attempt 1 is the first reconnect");
        clock.advance(Duration.ofSeconds(1));
        StreamEvent.Reconnecting second = await(stream, StreamEvent.Reconnecting.class);
        assertEquals(Duration.ofSeconds(2), second.getDelay());
        assertEquals(2, second.getAttempt());
        clock.advance(Duration.ofSeconds(2));
        StreamEvent.Reconnecting third = await(stream, StreamEvent.Reconnecting.class);
        assertEquals(Duration.ofSeconds(7), third.getDelay(), "Retry-After wins");
        assertEquals(3, third.getAttempt());
        clock.advance(Duration.ofSeconds(7));
        connector.awaitConnection(0);
        assertNotNull(await(stream, StreamEvent.Hello.class));
    }

    @Test
    void theSessionIsRenewedWithAFreshTicketBeforeItEndsWithoutDroppingTheSocket() throws Exception {
        connector.hello = hello(Duration.ofMinutes(5));
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);

        elapse(socket, Duration.ofSeconds(130));

        until(() -> socket.count("\"op\":\"reauthorize\"") >= 1);
        String command = socket.sent.stream().filter(s -> s.contains("reauthorize")).findFirst().get();
        assertTrue(command.contains("\"ticket\":\"market-ticket-2\""), command);
        assertEquals(1, connector.connections.size());
        assertFalse(socket.aborted);
        socket.server("{\"type\":\"reauthorized\",\"id\":\"r1\",\"expires_at\":\"" + clock.now().atOffset(ZoneOffset.UTC).plusMinutes(15) + "\"}");
        StreamEvent.Acknowledgement ack;
        do {
            ack = await(stream, StreamEvent.Acknowledgement.class);
        } while (!ack.getType().equals(StreamMessageType.REAUTHORIZED));
        assertNotNull(ack.getExpiresAt());
    }

    @Test
    void fatalCloseCodesEndTheEndpointWithoutReconnecting() throws Exception {
        for (int code : new int[] {4403, 4400, 4410, 4409}) {
            FakeStreamConnector fresh = new FakeStreamConnector();
            fresh.hello = connector.hello;
            StreamSession stream = start(builder().connector(fresh).subscribe(StreamSubscription.quotes("AAPL")));
            fresh.awaitConnection(0).serverClose(code, "x");

            StreamEvent.Ended ended = await(stream, StreamEvent.Ended.class);

            assertEquals(code, ended.getCode());
            assertNull(drain(stream), "the iteration ends when every endpoint ended");
            Thread.sleep(30);
            assertEquals(1, fresh.connections.size(), "no reconnect after " + code);
        }
    }

    private static StreamEvent drain(StreamSession stream) throws InterruptedException {
        StreamEvent event;
        do {
            event = stream.next();
        } while (event != null && !(event instanceof StreamEvent.Ended));
        return event == null ? null : stream.next();
    }

    @Test
    void replacedIsReconnectedOnlyWhenAskedAndTheOtherReconnectCodesAre() throws Exception {
        StreamSession stream = start(builder().reconnectWhenReplaced(true).subscribe(StreamSubscription.quotes("AAPL")));
        connector.awaitConnection(0).serverClose(4409, "replaced");
        await(stream, StreamEvent.Reconnecting.class);
        clock.advance(Duration.ofSeconds(2));
        connector.awaitConnection(1).serverClose(4509, "slow");
        assertEquals(4509, await(stream, StreamEvent.Reconnecting.class).getCode());
        clock.advance(Duration.ofSeconds(5));
        connector.awaitConnection(2).serverClose(4401, "expired");
        assertEquals(4401, await(stream, StreamEvent.Reconnecting.class).getCode());
    }

    @Test
    void aRefusedSessionEndsTheEndpointWithTheTypedFailureAndATransientOneIsRetried() throws Exception {
        sessionFailure = new TradersPostAuthenticationException(401, "unauthenticated", "no", null, null, null, null, null);
        StreamEvent.Ended ended = await(start(builder().subscribe(StreamSubscription.quotes("AAPL"))), StreamEvent.Ended.class);
        assertTrue(ended.getCause() instanceof TradersPostAuthenticationException);
        assertTrue(connector.connections.isEmpty());

        sessionFailure = new IllegalStateException("blip");
        StreamSession again = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        await(again, StreamEvent.Reconnecting.class);
        sessionFailure = null;
        clock.advance(Duration.ofSeconds(2));
        assertNotNull(await(again, StreamEvent.Hello.class));
    }

    @Test
    void closeSendsANormalCloseIsIdempotentEndsTheIterationAndLeavesNoThread() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")).subscribe(StreamSubscription.ordersAndPositions()));
        connector.awaitConnection(0);
        connector.awaitConnection(1);
        await(stream, StreamEvent.Hello.class);

        stream.close();
        stream.close();

        assertTrue(stream.isClosed());
        assertTrue(connector.connections.stream().allMatch(c -> c.closeCode == 1000), "each socket got a normal close");
        List<StreamEvent> rest = new ArrayList<>();
        stream.forEach(rest::add);
        assertTrue(stream.isOver());
        assertFalse(Thread.getAllStackTraces().keySet().stream().anyMatch(t -> t.getName().startsWith("traderspost-stream-") && t.isAlive()));
    }

    @Test
    void aServerThatNeverAnswersTheCloseIsAbortedAfterTheTimeout() throws Exception {
        connector.onConnect = conn -> {
            conn.answerClose = false;
            conn.server(connector.hello);
        };
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        Thread closer = new Thread(stream::close);
        closer.start();
        until(() -> socket.closeCode == 1000);
        clock.advance(Duration.ofSeconds(6));
        closer.join(5000);
        assertFalse(closer.isAlive());
        assertTrue(socket.aborted);
    }

    @Test
    void aBackOffSleepEndsAtOnceWhenTheStreamIsClosedEvenInRealTime() throws Exception {
        connector.plan.add(new StreamConnectException("down", 0, Duration.ofHours(1), null));
        StreamSession stream = builder().clock(io.traderspost.stream.StreamClock.system()).subscribe(StreamSubscription.quotes("AAPL")).open();
        open.add(stream);
        await(stream, StreamEvent.Reconnecting.class);

        long started = System.nanoTime();
        stream.close();

        assertTrue(TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - started) < 2000, "close must not wait the hour out");
        assertFalse(Thread.getAllStackTraces().keySet().stream().anyMatch(t -> t.getName().startsWith("traderspost-stream-") && t.isAlive()));
    }

    @Test
    void anInterruptedConsumerThreadEndsItsWaitAndKeepsTheFlag() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        connector.awaitConnection(0);
        List<Boolean> flags = new ArrayList<>();
        Thread reader = new Thread(() -> {
            int count = 0;
            for (StreamEvent ignored : stream) {
                count++;
            }
            flags.add(Thread.currentThread().isInterrupted());
        });
        reader.start();
        Thread.sleep(100);
        reader.interrupt();
        reader.join(5000);
        assertFalse(reader.isAlive());
        assertEquals(List.of(true), flags);
    }

    @Test
    void aSlowConsumerLosesTheOldestEventsUnderDropOldestAndStallsTheSocketUnderBlock() throws Exception {
        StreamSession dropping = start(builder().queueCapacity(3).overflow(Overflow.DROP_OLDEST).subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        for (int i = 0; i < 10; i++) {
            socket.server(QUOTE.replace("191.68", "19" + i));
            until(() -> socket.requests.get() >= 1);
        }
        until(() -> dropping.getDroppedEvents() >= 8);
        assertTrue(dropping.getDroppedEvents() >= 8);
        StreamEvent.QuoteUpdate last = null;
        for (StreamEvent e = dropping.poll(Duration.ofMillis(200)); e != null; e = dropping.poll(Duration.ofMillis(200))) {
            if (e instanceof StreamEvent.QuoteUpdate) {
                last = (StreamEvent.QuoteUpdate) e;
            }
        }
        assertEquals("199", last.getQuote().getBid(), "the newest is kept");

        FakeStreamConnector blocking = new FakeStreamConnector();
        blocking.hello = connector.hello;
        StreamSession stalled = start(builder().connector(blocking).queueCapacity(2).overflow(Overflow.BLOCK).subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn gate = blocking.awaitConnection(0);
        until(() -> gate.requests.get() >= 0 && !stalled.isOver());
        Thread.sleep(50);
        for (int i = 0; i < 6; i++) {
            gate.server(QUOTE);
        }
        Thread.sleep(200);
        int requestsWhileFull = gate.requests.get();
        assertTrue(requestsWhileFull < 5, "the socket is not read while the queue is full: " + requestsWhileFull);
        int read = 0;
        while (read < 6) {
            if (stalled.poll(Duration.ofSeconds(2)) instanceof StreamEvent.QuoteUpdate) {
                read++;
            }
        }
        assertEquals(0, stalled.getDroppedEvents(), "nothing is lost under BLOCK");
    }

    @Test
    void subscribingToAnotherEndpointWhileRunningOpensIt() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);

        stream.subscribe(StreamSubscription.ordersAndPositions());

        FakeStreamConnector.Conn trading = connector.awaitConnection(1);
        assertEquals("trading-ticket-2", trading.ticket);
        until(() -> trading.count("\"channels\":[\"orders\",\"positions\"]") == 1);
    }

    @Test
    void publisherDeliversTheSameEventsToASubscriber() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        List<StreamEvent> received = new CopyOnWriteArrayList<>();
        stream.publisher().subscribe(new Flow.Subscriber<StreamEvent>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                subscription.request(Long.MAX_VALUE);
            }

            @Override
            public void onNext(StreamEvent item) {
                received.add(item);
            }

            @Override
            public void onError(Throwable throwable) {
            }

            @Override
            public void onComplete() {
            }
        });
        socket.server(QUOTE);
        until(() -> received.stream().anyMatch(e -> e instanceof StreamEvent.QuoteUpdate));
    }

    @Test
    void theClientOpensTheSessionOverRestAndHandsTheTicketToTheConnector() throws Exception {
        String session = "{\"subprotocol\":\"traderspost.v1\",\"endpoints\":{\"market\":{\"url\":\"wss://stream.test/stream/market\",\"ticket\":\"rest-ticket\",\"expires_at\":\"2026-01-02T15:05:05Z\"}},\"accounts\":[],\"limits\":{}}";
        FakeHttpClient http = new FakeHttpClient().answer(201, session);
        io.traderspost.TradersPostClient client = io.traderspost.TradersPostClient.builder().token("api-token-value").baseUrl("http://localhost").httpClient(http).build();

        StreamSession stream = start(client.stream().connector(connector).clock(clock).quotes("AAPL"));

        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        assertEquals("rest-ticket", socket.ticket);
        assertEquals("POST", http.requests.get(0).method());
        assertTrue(http.requests.get(0).uri().toString().endsWith("/v1/streaming/sessions"));
        assertFalse(socket.sent.stream().anyMatch(m -> m.contains("api-token-value")), "the API token is never sent to the stream");
        assertNotNull(await(stream, StreamEvent.Hello.class));
    }

    @Test
    void theTokenNeverAppearsInAnEventOrAnExceptionMessage() throws Exception {
        connector.plan.add(new StreamConnectException("The server refused the WebSocket handshake: HTTP 401.", 401, null, null));
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        StreamEvent.Reconnecting reconnecting = await(stream, StreamEvent.Reconnecting.class);
        assertFalse(reconnecting.getReason().contains("ticket"));
        assertFalse(reconnecting.toString().contains("market-ticket"));
    }

    @Test
    void aGatewayUrlMovesTheSocketsKeepingThePathAndTheTicket() throws Exception {
        start(builder().gatewayUrl("http://127.0.0.1:9000").subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn plain = connector.awaitConnection(0);
        assertEquals("ws://127.0.0.1:9000/stream/market", plain.url.toString());
        assertEquals("market-ticket-1", plain.ticket);

        start(builder().gatewayUrl("wss://relay.test/").subscribe(StreamSubscription.ordersAndPositions()));
        assertEquals("wss://relay.test/stream/trading", connector.awaitConnection(1).url.toString());
    }

    @Test
    void aGatewayUrlThatIsNotAnOriginIsRefusedAtOnce() {
        for (String bad : new String[] {"relay.test", "ftp://relay.test", "wss://relay.test/stream", "wss://user@relay.test", "wss://relay.test?x=1", ""}) {
            assertThrows(IllegalArgumentException.class, () -> builder().gatewayUrl(bad), bad);
        }
    }

    @Test
    void unsubscribeTellsTheServerTheIdItGaveAndIsNotRestoredAfterAReconnect() throws Exception {
        StreamSubscription apple = StreamSubscription.quotes("AAPL");
        StreamSession stream = start(builder().subscribe(apple));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        until(() -> socket.count("\"op\":\"subscribe\"") == 1);
        socket.server("{\"type\":\"subscribed\",\"id\":\"s1\",\"subscription_id\":\"sub_9\",\"channels\":[\"quotes\"],\"accounts\":[],\"sources\":[],\"ts\":\"2026-01-02T15:04:07Z\"}");
        await(stream, StreamEvent.Acknowledgement.class);
        assertEquals(1, stream.getSubscriptions().size());

        assertTrue(stream.unsubscribe(apple));
        assertFalse(stream.unsubscribe(apple), "a second call finds nothing");

        until(() -> socket.count("\"op\":\"unsubscribe\"") == 1);
        assertTrue(socket.sent.stream().anyMatch(sent -> sent.contains("\"op\":\"unsubscribe\"") && sent.contains("\"subscription_id\":\"sub_9\"")));
        assertTrue(stream.getSubscriptions().isEmpty());

        socket.serverClose(1006, "gone");
        await(stream, StreamEvent.Reconnecting.class);
        clock.advance(Duration.ofSeconds(5));
        FakeStreamConnector.Conn again = connector.awaitConnection(1);
        await(stream, StreamEvent.Hello.class);
        Thread.sleep(50);
        assertEquals(0, again.count("\"op\":\"subscribe\""), "nothing is subscribed again");
    }

    @Test
    void unsubscribeBeforeTheServerAnsweredWaitsForTheAnswer() throws Exception {
        StreamSubscription apple = StreamSubscription.quotes("AAPL");
        StreamSession stream = start(builder().subscribe(apple));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        until(() -> socket.count("\"op\":\"subscribe\"") == 1);

        assertTrue(stream.unsubscribe(apple));
        Thread.sleep(50);
        assertEquals(0, socket.count("\"op\":\"unsubscribe\""), "the server's id is not known yet");

        socket.server("{\"type\":\"subscribed\",\"id\":\"s1\",\"subscription_id\":\"sub_9\",\"channels\":[\"quotes\"],\"accounts\":[],\"sources\":[],\"ts\":\"2026-01-02T15:04:07Z\"}");
        until(() -> socket.count("\"op\":\"unsubscribe\"") == 1);
        assertTrue(socket.sent.stream().anyMatch(sent -> sent.contains("\"subscription_id\":\"sub_9\"")));
    }

    @Test
    void aMessageWithoutWhatItsTypeGuaranteesIsUnknownSoTheGettersNeverAnswerNull() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.ordersAndPositions()));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        String head = "{\"type\":\"order\",\"ts\":\"2026-01-02T15:04:07Z\",\"subscriptions\":[\"sub_1\"],\"connection_account_id\":\"acc\",\"mode\":\"live\",\"broker_slug\":\"tradier\",\"platform_broker_slug\":\"tradier\",\"stream\":\"orders\",\"seq\":7,\"event\":\"filled\",";
        socket.server(head + "\"data\":{}}");
        StreamEvent empty = await(stream, StreamEvent.Unknown.class);
        assertEquals(StreamMessageType.ORDER, empty.getType());
        assertTrue(empty.getRaw().contains("\"data\":{}"));
        socket.server(head + "\"data\":null}");
        assertEquals(StreamMessageType.ORDER, await(stream, StreamEvent.Unknown.class).getType());
        socket.server(head + "\"data\":{\"id\":\"o1\",\"symbol\":\"AAPL\"}}");
        StreamEvent.OrderUpdate update = await(stream, StreamEvent.OrderUpdate.class);
        assertEquals("AAPL", update.getOrder().getSymbol());
        assertNull(update.getFill(), "the one field of an order that may be absent");
        assertEquals("acc", update.getSource().getConnectionAccountId());
    }

    /** Frames the real gateway sent (ids replaced): every kind and every order event, replayed through a stream as they are on the wire. */
    @Test
    void framesTheRealGatewaySentAreReadAsTypedEvents() throws Exception {
        com.fasterxml.jackson.databind.JsonNode frames;
        try (java.io.InputStream in = getClass().getResourceAsStream("/real-frames.json")) {
            frames = new com.fasterxml.jackson.databind.ObjectMapper().readTree(in);
        }
        com.fasterxml.jackson.databind.node.ObjectNode hello = (com.fasterxml.jackson.databind.node.ObjectNode) frames.get(0).deepCopy();
        hello.put("expires_at", clock.now().atOffset(ZoneOffset.UTC).plusMinutes(15).toString());
        connector.hello = hello.toString();
        StreamSession stream = start(builder().subscribe(StreamSubscription.ordersAndPositions()));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        StreamEvent.Hello seen = await(stream, StreamEvent.Hello.class);
        assertEquals("ses_sanitized", seen.getSessionId());
        for (int i = 1; i < frames.size(); i++) {
            socket.server(frames.get(i).toString());
        }
        List<StreamEvent> events = new ArrayList<>();
        while (events.size() < frames.size() - 1) {
            StreamEvent event = stream.poll(Duration.ofSeconds(5));
            assertNotNull(event, "a frame produced no event");
            events.add(event);
        }
        for (StreamEvent event : events) {
            assertFalse(event instanceof StreamEvent.Unknown, "a real frame was not understood: " + event.getRaw());
        }

        assertEquals(StreamMessageType.SUBSCRIBED, events.get(0).getType());
        assertEquals("sub_1", ((StreamEvent.Acknowledgement) events.get(0)).getSubscriptionId());

        StreamEvent.Snapshot orders = (StreamEvent.Snapshot) events.get(1);
        assertEquals("orders", orders.getStream());
        assertEquals(1, orders.getOrders().size());
        assertEquals("new", orders.getOrders().get(0).getStatus().getValue());
        assertEquals("46472.3", orders.getOrders().get(0).getLimitPrice());
        assertNotNull(orders.getOrders().get(0).getReplaces());
        assertEquals(1, orders.getSeq());
        assertEquals(1, orders.getPart());

        StreamEvent.Snapshot positions = (StreamEvent.Snapshot) events.get(2);
        assertEquals(1, positions.getPositions().size());
        assertEquals("0.001995", positions.getPositions().get(0).getQuantity());
        assertEquals("92.813186", positions.getPositions().get(0).getMarketValue());

        StreamEvent.QuoteUpdate quote = (StreamEvent.QuoteUpdate) events.get(3);
        assertEquals("BTC-USD", quote.getQuote().getSymbol());
        assertEquals("46523.05", quote.getQuote().getBid());
        assertNull(quote.getQuote().getMark());
        assertEquals("crypto-com", quote.getSource().getBrokerSlug());

        String[] kinds = {"created", "updated", "replaced", "canceled", "filled"};
        for (int i = 0; i < kinds.length; i++) {
            StreamEvent.OrderUpdate order = (StreamEvent.OrderUpdate) events.get(4 + i);
            assertEquals(kinds[i], order.getEvent());
            assertNotNull(order.getOrder().getId());
            assertEquals("BTC-USD", order.getOrder().getSymbol());
            assertEquals("alpaca", order.getSource().getBrokerSlug());
            assertEquals(io.traderspost.model.TradingMode.PAPER, order.getSource().getMode());
            assertEquals(i == 4 ? "0.001" : "0", order.getOrder().getFilledQuantity());
            assertEquals(i == 4, order.getFill() != null);
        }
        StreamEvent.OrderUpdate filled = (StreamEvent.OrderUpdate) events.get(8);
        assertEquals("filled", filled.getOrder().getStatus().getValue());
        assertEquals("46548", filled.getFill().getPrice());
        assertEquals("0.001", filled.getFill().getQuantity());
        assertNotNull(filled.getFill().getExecutionId());
        assertEquals("replaced", ((StreamEvent.OrderUpdate) events.get(6)).getOrder().getStatus().getValue());
        assertNotNull(((StreamEvent.OrderUpdate) events.get(6)).getOrder().getReplacedBy());

        StreamEvent.PositionUpdate position = (StreamEvent.PositionUpdate) events.get(9);
        assertEquals("BTC-USD", position.getPosition().getSymbol());
        assertEquals("long", position.getPosition().getSide());
        assertEquals("0.0029925", position.getPosition().getQuantity());
        assertFalse(position.getPosition().isClosed());
        assertNull(position.getPosition().getAverageEntryPrice());
        assertEquals("crypto", position.getPosition().getAssetClass());
    }
}
