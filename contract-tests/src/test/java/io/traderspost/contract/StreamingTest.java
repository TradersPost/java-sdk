package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.TradersPostAuthenticationException;
import io.traderspost.TradersPostConfigurationException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostInvalidArgumentException;
import io.traderspost.TradersPostStreamException;
import io.traderspost.model.StreamingEndpoint;
import io.traderspost.model.StreamingEndpoints;
import io.traderspost.model.StreamingSession;
import io.traderspost.stream.Overflow;
import io.traderspost.stream.PositionChange;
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
import org.junit.jupiter.api.Timeout;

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
    /** When set, the tickets of a session say when they end, as the API's do, so the two endpoints may share one session. */
    private volatile boolean ticketsExpire;
    /** How many times the stream asked for a session, whether or not it got one. */
    private final AtomicInteger asked = new AtomicInteger();
    /** When false, the session has only the market endpoint, as for a token whose only account is a TradersPost Paper account (channels: quotes). */
    private volatile boolean tradingEndpoint = true;

    private static TradersPostException failure(int status, Duration retryAfter) {
        return io.traderspost.TestExceptions.api(status, retryAfter);
    }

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
            asked.incrementAndGet();
            if (sessionFailure != null) {
                throw sessionFailure;
            }
            int n = sessions.incrementAndGet();
            OffsetDateTime ends = ticketsExpire ? clock.now().atOffset(ZoneOffset.UTC).plusSeconds(60) : null;
            StreamingEndpoints endpoints = new StreamingEndpoints()
                .market(new StreamingEndpoint().url("wss://stream.test/stream/market").ticket("market-ticket-" + n).expiresAt(ends));
            if (tradingEndpoint) {
                endpoints.trading(new StreamingEndpoint().url("wss://stream.test/stream/trading").ticket("trading-ticket-" + n).expiresAt(ends));
            }
            return new StreamingSession().subprotocol("traderspost.v1").endpoints(endpoints);
        }, null).connector(connector).clock(clock).random(() -> 0.0);
    }

    private StreamSession start(StreamBuilder builder) {
        StreamSession session = builder.open();
        open.add(session);
        return session;
    }

    private static <T extends StreamEvent> T await(StreamSession session, Class<T> type) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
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
            clock.settle();
        }
    }

    private static void until(java.util.function.BooleanSupplier condition) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() > until) {
                throw new AssertionError("the condition never held");
            }
            Thread.sleep(1);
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
    void aMarketOnlySessionWithAPaperAccountDeliversItsQuotesTaggedWithItsId() throws Exception {
        tradingEndpoint = false;
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        until(() -> socket.count("\"op\":\"subscribe\"") == 1);
        String subscribe = socket.sent.get(0);
        assertTrue(subscribe.contains("\"channels\":[\"quotes\"]") && !subscribe.contains("\"accounts\"") && !subscribe.contains("\"sources\""), subscribe);

        String paper = "5d1a7c93-0b8e-4a26-b7f4-6e3c9d02a148";
        socket.server("{\"type\":\"quote\",\"subscriptions\":[\"sub_1\"],\"source\":{\"connection_account_id\":\"" + paper + "\",\"mode\":\"paper\",\"broker_slug\":\"traderspost\",\"platform_broker_slug\":\"traderspost\"},"
            + "\"data\":{\"symbol\":\"AAPL\",\"asset_class\":\"us_equity\",\"bid\":\"191.68\",\"ask\":\"191.71\",\"last\":\"191.695\",\"mark\":null,\"quoted_at\":\"2026-01-02T15:04:05Z\",\"status\":\"realtime\"},\"ts\":\"2026-01-02T15:04:06Z\"}");

        StreamEvent.QuoteUpdate quote = await(stream, StreamEvent.QuoteUpdate.class);
        assertEquals(paper, quote.getSource().getConnectionAccountId());
        assertEquals("traderspost", quote.getSource().getBrokerSlug());
        assertEquals("191.695", quote.getQuote().getLast());
        assertEquals(1, connector.connections.size(), "no trading socket was opened");
    }

    @Test
    void aHelloListingAPaperAccountWithOnlyTheQuotesChannelParses() throws Exception {
        tradingEndpoint = false;
        connector.hello = "{\"type\":\"hello\",\"ts\":\"2026-01-02T15:04:06Z\",\"protocol\":\"traderspost.stream.v1\",\"session_id\":\"ses_1\",\"expires_at\":\"" + clock.now().atOffset(ZoneOffset.UTC).plusMinutes(15)
            + "\",\"heartbeat_interval_ms\":25000,\"accounts\":[{\"connection_account_id\":\"5d1a7c93-0b8e-4a26-b7f4-6e3c9d02a148\",\"mode\":\"paper\",\"broker_slug\":\"traderspost\",\"platform_broker_slug\":\"traderspost\",\"channels\":[\"quotes\"]}],\"sources\":[{\"source\":\"massive\",\"channels\":[\"quotes\"]}]}";
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        connector.awaitConnection(0);
        assertNotNull(await(stream, StreamEvent.Hello.class));
        assertFalse(stream.isOver());
    }

    @Test
    void aSourcesOnlySubscriptionStillDeliversTheQuotesOfAFeedWithNoAccount() throws Exception {
        tradingEndpoint = false;
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL").sources("massive")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        until(() -> socket.count("\"op\":\"subscribe\"") == 1);
        String subscribe = socket.sent.get(0);
        assertTrue(subscribe.contains("\"channels\":[\"quotes\"]") && subscribe.contains("\"sources\":[\"massive\"]") && !subscribe.contains("\"accounts\""), subscribe);

        socket.server("{\"type\":\"quote\",\"subscriptions\":[\"sub_1\"],\"source\":{\"source\":\"massive\"},"
            + "\"data\":{\"symbol\":\"AAPL\",\"asset_class\":\"us_equity\",\"bid\":\"191.68\",\"ask\":\"191.71\",\"last\":\"191.695\",\"mark\":null,\"quoted_at\":\"2026-01-02T15:04:05Z\",\"status\":\"realtime\",\"source\":\"massive\"},\"ts\":\"2026-01-02T15:04:06Z\"}");

        StreamEvent.QuoteUpdate quote = await(stream, StreamEvent.QuoteUpdate.class);
        assertEquals("massive", quote.getSource().getSource());
        assertNull(quote.getSource().getConnectionAccountId());
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void ordersAndPositionsWithoutATradingEndpointThrowWithAClearReasonAndEndTheMarketToo() throws Exception {
        tradingEndpoint = false;
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL").sources("massive")).subscribe(StreamSubscription.ordersAndPositions()));

        StreamEvent.Ended ended = await(stream, StreamEvent.Ended.class);

        assertEquals(StreamEndpoint.TRADING, ended.getEndpoint());
        assertTrue(ended.getReason().contains("no trading endpoint") && !ended.getReason().contains("cannot stream") && ended.getReason().contains("carries quotes only"), ended.getReason());
        TradersPostStreamException thrown = raised(stream);
        assertSame(ended.getCause(), thrown);
        assertEquals(StreamEndpoint.TRADING, thrown.getEndpoint());
        assertEquals(0, thrown.getCloseCode());
        assertEquals(ended.getReason(), thrown.getMessage());
        assertTrue(connector.connections.stream().allMatch(c -> c.closeCode == 1000), "the market ends too");
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aStreamOfOrdersAndPositionsAloneThrowsAtOnceWhenTheSessionHasNoTradingEndpoint() throws Exception {
        tradingEndpoint = false;
        StreamSession stream = start(builder().subscribe(StreamSubscription.ordersAndPositions()));

        StreamEvent.Ended ended = await(stream, StreamEvent.Ended.class);

        assertSame(ended.getCause(), raised(stream));
        assertNull(stream.poll(Duration.ofSeconds(30)), "the iteration ends: nothing is left to wait for");
        assertTrue(stream.isOver());
        assertEquals(0, connector.connections.size());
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
        clock.settle();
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
    void aRetryAfterShorterThanTheBackOffDoesNotShortenIt() throws Exception {
        for (int i = 0; i < 3; i++) {
            connector.plan.add(new StreamConnectException("busy", 503, Duration.ofSeconds(1), null));
        }
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        for (long seconds : new long[] {1, 2, 4}) {
            StreamEvent.Reconnecting reconnecting = await(stream, StreamEvent.Reconnecting.class);
            assertEquals(Duration.ofSeconds(seconds), reconnecting.getDelay(), "the server can only make the wait longer");
            clock.advance(reconnecting.getDelay());
        }
    }

    @Test
    void theSessionIsRenewedWithAFreshTicketBeforeItEndsWithoutDroppingTheSocket() throws Exception {
        connector.hello = hello(Duration.ofMinutes(5));
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);

        elapse(socket, Duration.ofSeconds(160));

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
    void anIdleCloseEndsTheEndpointWithoutReconnectingOrThrowing() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        connector.awaitConnection(0).serverClose(4410, "x");

        StreamEvent.Ended ended = await(stream, StreamEvent.Ended.class);

        assertEquals(4410, ended.getCode());
        assertNull(ended.getCause());
        assertNull(stream.next(), "the iteration ends when every endpoint ended");
        clock.settle();
        assertEquals(1, connector.connections.size(), "no reconnect");
    }

    @Test
    void removedAccessAndAProtocolErrorRaiseAfterTheirEndedEventAndEndBothEndpoints() throws Exception {
        for (int code : new int[] {4403, 4400}) {
            FakeStreamConnector fresh = new FakeStreamConnector();
            fresh.hello = connector.hello;
            StreamSession stream = start(builder().connector(fresh).subscribe(StreamSubscription.quotes("AAPL")).subscribe(StreamSubscription.ordersAndPositions()));
            FakeStreamConnector.Conn first = fresh.awaitConnection(0);
            FakeStreamConnector.Conn second = fresh.awaitConnection(1);
            FakeStreamConnector.Conn market = first.ticket.startsWith("market") ? first : second;
            FakeStreamConnector.Conn trading = market == first ? second : first;
            market.serverClose(code, "x");

            StreamEvent.Ended ended = await(stream, StreamEvent.Ended.class);
            TradersPostStreamException thrown = assertThrows(TradersPostStreamException.class, () -> {
                for (StreamEvent event : stream) {
                    assertNotNull(event);
                }
            });

            assertSame(ended.getCause(), thrown);
            assertEquals(code, thrown.getCloseCode());
            assertEquals(StreamEndpoint.MARKET, thrown.getEndpoint());
            assertNull(stream.next(), "raised once, then the stream is over");
            assertEquals(1000, trading.closeCode);
            clock.settle();
            assertEquals(2, fresh.connections.size(), "no reconnect after " + code);
        }
    }

    @Test
    void aReplacedConnectionRaisesAfterItsEndedEventAndEndsBothEndpoints() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")).subscribe(StreamSubscription.ordersAndPositions()));
        FakeStreamConnector.Conn first = connector.awaitConnection(0);
        FakeStreamConnector.Conn second = connector.awaitConnection(1);
        FakeStreamConnector.Conn market = first.ticket.startsWith("market") ? first : second;
        FakeStreamConnector.Conn trading = market == first ? second : first;
        market.server("{\"type\":\"goodbye\",\"reason\":\"replaced\"}");
        market.serverClose(4409, "replaced");

        StreamEvent.Ended ended = await(stream, StreamEvent.Ended.class);
        assertEquals(4409, ended.getCode());
        TradersPostStreamException thrown = assertThrows(TradersPostStreamException.class, () -> {
            for (StreamEvent event : stream) {
                assertNotNull(event);
            }
        });

        assertSame(ended.getCause(), thrown);
        assertEquals(4409, thrown.getCloseCode());
        assertEquals(StreamEndpoint.MARKET, thrown.getEndpoint());
        assertNull(stream.next(), "raised once, then the stream is over");
        assertTrue(stream.isOver());
        assertEquals(1000, trading.closeCode);
        assertEquals(2, connector.connections.size());
    }

    @Test
    void aReplacedConnectionReachesAPublisherSubscriberAsAnError() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        List<Throwable> errors = new CopyOnWriteArrayList<>();
        stream.publisher().subscribe(new Flow.Subscriber<StreamEvent>() {
            @Override
            public void onSubscribe(Flow.Subscription subscription) {
                subscription.request(Long.MAX_VALUE);
            }

            @Override
            public void onNext(StreamEvent item) {
            }

            @Override
            public void onError(Throwable throwable) {
                errors.add(throwable);
            }

            @Override
            public void onComplete() {
            }
        });
        socket.serverClose(4409, "replaced");

        until(() -> !errors.isEmpty());
        assertTrue(errors.get(0) instanceof TradersPostStreamException);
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
        sessionFailure = io.traderspost.TestExceptions.authentication();
        StreamSession refused = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        StreamEvent.Ended ended = await(refused, StreamEvent.Ended.class);
        assertTrue(ended.getCause() instanceof TradersPostAuthenticationException);
        assertSame(ended.getCause(), assertThrows(TradersPostAuthenticationException.class, refused::next));
        assertNull(refused.next());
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
    void closingKeepsReadingSoTheAnswerToTheCloseCanArrive() throws Exception {
        connector.onConnect = conn -> {
            conn.answerClose = false;
            conn.server(connector.hello);
        };
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        until(() -> socket.requests.get() == 1);
        Thread closer = new Thread(stream::close);
        closer.start();
        until(() -> socket.closeCode == 1000);

        socket.server(QUOTE); // a quote that was on its way: the close answer is behind it
        until(() -> socket.requests.get() == 2);
        socket.serverClose(1000, "");

        closer.join(30000);
        assertFalse(closer.isAlive());
        assertFalse(socket.aborted, "the server answered, so the socket is not dropped");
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
        clock.settle(); // the link has taken the time its wait for the answer ends at, so the advance below passes it
        clock.advance(Duration.ofSeconds(6));
        closer.join(30000);
        assertFalse(closer.isAlive());
        assertTrue(socket.aborted);
    }

    @Test
    @org.junit.jupiter.api.Timeout(60)
    void aBackOffSleepEndsAtOnceWhenTheStreamIsClosedEvenInRealTime() throws Exception {
        connector.plan.add(new StreamConnectException("down", 0, Duration.ofHours(1), null));
        StreamSession stream = builder().clock(io.traderspost.stream.StreamClock.system()).subscribe(StreamSubscription.quotes("AAPL")).open();
        open.add(stream);
        await(stream, StreamEvent.Reconnecting.class);

        stream.close();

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
        until(() -> reader.getState() == Thread.State.WAITING || reader.getState() == Thread.State.TIMED_WAITING);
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
        until(() -> gate.count("\"op\":\"subscribe\"") == 1);
        for (int i = 0; i < 6; i++) {
            gate.server(QUOTE);
        }
        until(() -> Thread.getAllStackTraces().entrySet().stream().anyMatch(thread -> thread.getKey().getName().startsWith("traderspost-stream-")
            && java.util.Arrays.stream(thread.getValue()).anyMatch(frame -> frame.getMethodName().equals("deliver"))));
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

    private static final String REFUSAL = "{\"type\":\"error\",\"id\":\"%s\",\"code\":\"insufficient_scope\",\"message\":\"no access to those channels\",\"ts\":\"2026-01-02T15:04:07Z\"}";

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aRefusedSubscriptionWithNothingElseLiveEndsTheStreamAndNamesIt() throws Exception {
        StreamSubscription orders = StreamSubscription.ordersAndPositions();
        StreamSession stream = start(builder().subscribe(orders));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        until(() -> socket.count("\"op\":\"subscribe\"") == 1);
        socket.server(String.format(REFUSAL, "s1"));

        StreamEvent.ErrorMessage error = await(stream, StreamEvent.ErrorMessage.class);
        assertSame(orders, error.getSubscription());
        StreamEvent.Ended ended = await(stream, StreamEvent.Ended.class);
        TradersPostStreamException thrown = raised(stream);

        assertSame(ended.getCause(), thrown);
        assertSame(orders, thrown.getSubscription());
        assertEquals("insufficient_scope", thrown.getCode());
        assertTrue(thrown.getMessage().contains("orders") && thrown.getMessage().contains("no access to those channels"), thrown.getMessage());
        assertEquals(1000, socket.closeCode);
        clock.settle();
        assertEquals(1, connector.connections.size(), "no reconnect");
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aRefusedSubscriptionIsOnlyAMessageWhileAnotherIsAcceptedOrPending() throws Exception {
        StreamSubscription apple = StreamSubscription.quotes("AAPL");
        StreamSubscription nope = StreamSubscription.quotes("NOPE");
        StreamSession stream = start(builder().subscribe(apple).subscribe(nope));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        until(() -> socket.count("\"op\":\"subscribe\"") == 2);

        socket.server(String.format(REFUSAL, "s2"));
        assertSame(nope, await(stream, StreamEvent.ErrorMessage.class).getSubscription());
        socket.server(QUOTE);
        await(stream, StreamEvent.QuoteUpdate.class);

        socket.server(String.format(REFUSAL, "s1"));
        await(stream, StreamEvent.Ended.class);
        assertSame(apple, raised(stream).getSubscription());
    }

    @Test
    void anAcknowledgementListsTheSymbolsTheServerRefused() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL", "ZZZZ")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        socket.server("{\"type\":\"subscribed\",\"id\":\"s1\",\"subscription_id\":\"sub_1\",\"channels\":[\"quotes\"],\"accounts\":[],\"sources\":[],\"rejected_symbols\":[{\"symbol\":\"ZZZZ\",\"code\":\"invalid_symbol\"}],\"ts\":\"2026-01-02T15:04:07Z\"}");

        StreamEvent.Acknowledgement ack = await(stream, StreamEvent.Acknowledgement.class);

        assertEquals(1, ack.getRejectedSymbols().size());
        assertEquals("ZZZZ", ack.getRejectedSymbols().get(0).getSymbol());
        assertEquals("invalid_symbol", ack.getRejectedSymbols().get(0).getCode());
    }

    @Test
    void aTokenProviderThatFailsBeforeTheStreamWasEverConnectedEndsIt() {
        sessionFailure = io.traderspost.TestExceptions.configuration();
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));

        assertThrows(io.traderspost.TradersPostConfigurationException.class, () -> await(stream, StreamEvent.Hello.class));
        assertEquals(1, asked.get());
    }

    @Test
    void aTokenProviderThatFailsWhenTheSessionIsRenewedOrReopenedIsRetried() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        await(stream, StreamEvent.Hello.class);
        sessionFailure = io.traderspost.TestExceptions.configuration();
        connector.awaitConnection(0).serverClose(1000, "bye");

        await(stream, StreamEvent.Reconnecting.class);
        clock.advance(Duration.ofSeconds(5));
        assertSame(sessionFailure, await(stream, StreamEvent.Reconnecting.class).getCause());
        sessionFailure = null;
        clock.advance(Duration.ofSeconds(5));
        await(stream, StreamEvent.Hello.class);
    }

    @Test
    void theTokenNeverAppearsInAnEventOrAnExceptionMessage() throws Exception {
        connector.plan.add(new StreamConnectException("The server refused the WebSocket handshake: HTTP 503.", 503, null, null));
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
    void aPathOnTheGatewayIsKeptInFrontOfTheStreamPathWithoutADoubleSlash() throws Exception {
        String[] gateways = {"wss://proxy.test/prefix", "wss://proxy.test/prefix/", "https://proxy.test/prefix//", "ws://proxy.test:8080/a/b"};
        String[] expected = {"wss://proxy.test/prefix/stream/market", "wss://proxy.test/prefix/stream/market", "wss://proxy.test/prefix/stream/market", "ws://proxy.test:8080/a/b/stream/market"};
        for (int i = 0; i < gateways.length; i++) {
            FakeStreamConnector fresh = new FakeStreamConnector();
            fresh.hello = connector.hello;
            start(builder().connector(fresh).gatewayUrl(gateways[i]).subscribe(StreamSubscription.quotes("AAPL")));
            assertEquals(expected[i], fresh.awaitConnection(0).url.toString(), gateways[i]);
        }
    }

    @Test
    void aStreamWaitsAtLeastOneSecondBeforeEveryReconnectWhateverTheBackoffSays() throws Exception {
        connector.plan.add(new StreamConnectException("down", 0, null, null));
        StreamSession stream = start(builder().backoff(Duration.ofMillis(1), Duration.ofMillis(5), Duration.ZERO).subscribe(StreamSubscription.quotes("AAPL")));

        StreamEvent.Reconnecting first = await(stream, StreamEvent.Reconnecting.class);
        assertEquals(Duration.ofSeconds(1), first.getDelay(), "a back-off below a second is a second");
        clock.advance(Duration.ofMillis(900));
        clock.settle();
        assertEquals(0, connector.connections.size(), "nothing connects before the second is up");
        clock.advance(Duration.ofMillis(100));
        connector.awaitConnection(0);

        FakeStreamConnector other = new FakeStreamConnector();
        other.hello = connector.hello;
        other.plan.add(new StreamConnectException("busy", 503, Duration.ofMillis(10), null));
        StreamSession again = start(builder().connector(other).backoff(Duration.ofMillis(1), Duration.ofMillis(5), Duration.ZERO).subscribe(StreamSubscription.quotes("AAPL")));
        assertEquals(Duration.ofSeconds(1), await(again, StreamEvent.Reconnecting.class).getDelay(), "a Retry-After below a second is a second too");
    }

    @Test
    void aGatewayUrlThatIsNotAnOriginIsRefusedAtOnce() {
        for (String bad : new String[] {"relay.test", "ftp://relay.test", "wss://user@relay.test", "wss://relay.test?x=1", ""}) {
            assertThrows(TradersPostConfigurationException.class, () -> builder().gatewayUrl(bad), bad);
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
        clock.settle();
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
        clock.settle();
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

    /**
     * The real gateway frames every SDK is tested against ({@code real-frames.json}, the same file in each, from {@code contract/real-frames.json}):
     * each is replayed through a stream as it is on the wire and must come out as its own type with the facts every SDK asserts.
     */
    @Test
    void framesTheRealGatewaySentAreReadAsTypedEventsWithTheFactsEverySdkAsserts() throws Exception {
        com.fasterxml.jackson.databind.ObjectMapper mapper = new com.fasterxml.jackson.databind.ObjectMapper()
                .configure(com.fasterxml.jackson.databind.SerializationFeature.ORDER_MAP_ENTRIES_BY_KEYS, true);
        com.fasterxml.jackson.databind.JsonNode shared;
        try (java.io.InputStream in = getClass().getResourceAsStream("/real-frames.json")) {
            shared = mapper.readTree(in).get("frames");
        }
        // The gateway of the test says hello first: the first real frame is a hello, with a time that has not passed.
        com.fasterxml.jackson.databind.node.ObjectNode hello = (com.fasterxml.jackson.databind.node.ObjectNode) shared.get(0).get("frame").deepCopy();
        hello.put("expires_at", clock.now().atOffset(ZoneOffset.UTC).plusMinutes(15).toString());
        connector.hello = hello.toString();
        StreamSession stream = start(builder().subscribe(StreamSubscription.ordersAndPositions()));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        List<StreamEvent> events = new ArrayList<>();
        events.add(await(stream, StreamEvent.Hello.class));
        for (int i = 1; i < shared.size(); i++) {
            socket.server(shared.get(i).get("frame").toString());
        }
        while (events.size() < shared.size()) {
            StreamEvent event = stream.poll(Duration.ofSeconds(5));
            assertNotNull(event, "a frame produced no event");
            events.add(event);
        }

        for (int i = 0; i < shared.size(); i++) {
            String name = shared.get(i).get("name").asText();
            assertFalse(events.get(i) instanceof StreamEvent.Unknown, name + " was not understood: " + events.get(i).getRaw());
            assertEquals(
                    mapper.writeValueAsString(mapper.convertValue(shared.get(i).get("expect"), java.util.Map.class)),
                    mapper.writeValueAsString(factsOf(mapper, events.get(i))),
                    name);
        }

        // What the facts leave out: the typed values of the account an order is of.
        for (StreamEvent event : events) {
            if (event instanceof StreamEvent.OrderUpdate) {
                StreamEvent.OrderUpdate order = (StreamEvent.OrderUpdate) event;
                assertEquals("alpaca", order.getSource().getBrokerSlug());
                assertEquals(io.traderspost.model.TradingMode.PAPER, order.getSource().getMode());
                assertNotNull(order.getOrder().getCreatedAt());
            }
        }
    }

    /** What an event says, in the words of the shared expectations (the wire's names, the same list in every SDK). */
    private static java.util.Map<String, Object> factsOf(com.fasterxml.jackson.databind.ObjectMapper mapper, StreamEvent event) throws Exception {
        java.util.Map<String, Object> facts = new java.util.TreeMap<>();
        facts.put("type", event.getType().getValue());
        if (event instanceof StreamEvent.Hello) {
            facts.put("heartbeat_interval_ms", ((StreamEvent.Hello) event).getHeartbeatIntervalMs());
            facts.put("accounts", mapper.readTree(event.getRaw()).get("accounts").size());
        } else if (event instanceof StreamEvent.Acknowledgement) {
            facts.put("subscription_id", ((StreamEvent.Acknowledgement) event).getSubscriptionId());
        } else if (event instanceof StreamEvent.Snapshot) {
            StreamEvent.Snapshot snapshot = (StreamEvent.Snapshot) event;
            boolean orders = "orders".equals(snapshot.getStream());
            facts.put("stream", snapshot.getStream());
            facts.put("seq", snapshot.getSeq());
            facts.put("reason", snapshot.getReason());
            facts.put("part", snapshot.getPart());
            facts.put("parts", snapshot.getParts());
            facts.put("items", orders ? snapshot.getOrders().size() : snapshot.getPositions().size());
            facts.put("symbol", orders ? snapshot.getOrders().get(0).getSymbol() : snapshot.getPositions().get(0).getSymbol());
        } else if (event instanceof StreamEvent.OrderUpdate) {
            StreamEvent.OrderUpdate update = (StreamEvent.OrderUpdate) event;
            facts.put("event", update.getEvent());
            facts.put("seq", update.getSeq());
            facts.put("id", update.getOrder().getId());
            facts.put("status", update.getOrder().getStatus().getValue());
            facts.put("symbol", update.getOrder().getSymbol());
            facts.put("quantity", update.getOrder().getQuantity());
            facts.put("filled_quantity", update.getOrder().getFilledQuantity());
            facts.put("fill_price", update.getFill() == null ? null : update.getFill().getPrice());
        } else if (event instanceof StreamEvent.PositionUpdate) {
            PositionChange change = ((StreamEvent.PositionUpdate) event).getPosition();
            facts.put("seq", ((StreamEvent.PositionUpdate) event).getSeq());
            facts.put("symbol", change.getSymbol());
            facts.put("side", change.getSide());
            facts.put("closed", change.isClosed());
            facts.put("quantity", change.getQuantity());
            facts.put("average_entry_price", change.getAverageEntryPrice());
        } else if (event instanceof StreamEvent.QuoteUpdate) {
            StreamEvent.QuoteUpdate quote = (StreamEvent.QuoteUpdate) event;
            facts.put("symbol", quote.getQuote().getSymbol());
            facts.put("bid", quote.getQuote().getBid());
            facts.put("ask", quote.getQuote().getAsk());
            facts.put("broker_slug", quote.getSource().getBrokerSlug());
        } else if (event instanceof StreamEvent.AccountStatus) {
            facts.put("state", ((StreamEvent.AccountStatus) event).getState().getValue());
            facts.put("channel", ((StreamEvent.AccountStatus) event).getChannel().getValue());
        } else if (event instanceof StreamEvent.ErrorMessage) {
            facts.put("code", ((StreamEvent.ErrorMessage) event).getCode());
            facts.put("message", ((StreamEvent.ErrorMessage) event).getMessage());
        } else {
            throw new AssertionError("a real frame was read as " + event.getClass().getSimpleName());
        }
        return facts;
    }

    // Request volume: nothing here may make the client ask the API (or the gateway) more often than it has to.

    @Test
    void aRetryAfterOfZeroOrAGoodbyeOfZeroStillWaitsTheMinimumBeforeReconnecting() throws Exception {
        connector.plan.add(new StreamConnectException("full", 429, Duration.ZERO, null));
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        assertEquals(Duration.ofSeconds(1), await(stream, StreamEvent.Reconnecting.class).getDelay(), "never below the back-off base, whatever Retry-After says");
        clock.advance(Duration.ofSeconds(1));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        until(() -> socket.count("\"op\":\"subscribe\"") == 1);

        socket.server("{\"type\":\"goodbye\",\"reason\":\"going_away\",\"reconnect_after_ms\":0}");
        socket.serverClose(4503, "going away");

        assertEquals(Duration.ofSeconds(1), await(stream, StreamEvent.Reconnecting.class).getDelay());
    }

    @Test
    void aCloseRightAfterConnectingDoesNotResetTheBackOff() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        for (int round = 0; round < 3; round++) {
            connector.awaitConnection(round).serverClose(1000, "bye");
            StreamEvent.Reconnecting reconnecting = await(stream, StreamEvent.Reconnecting.class);
            assertEquals(Duration.ofSeconds(1L << round), reconnecting.getDelay(), "attempt " + (round + 1) + ": a clean or quick close still backs off, growing");
            clock.advance(reconnecting.getDelay());
        }
    }

    @Test
    void aConnectionThatStayedUpResetsTheBackOff() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        connector.awaitConnection(0).serverClose(1000, "bye");
        clock.advance(await(stream, StreamEvent.Reconnecting.class).getDelay());
        FakeStreamConnector.Conn second = connector.awaitConnection(1);
        second.serverClose(1000, "bye");
        assertEquals(Duration.ofSeconds(2), await(stream, StreamEvent.Reconnecting.class).getDelay());
        clock.advance(Duration.ofSeconds(2));
        FakeStreamConnector.Conn third = connector.awaitConnection(2);
        await(stream, StreamEvent.Hello.class);
        elapse(third, Duration.ofSeconds(40));
        third.serverClose(1000, "bye");

        StreamEvent.Reconnecting reconnecting = await(stream, StreamEvent.Reconnecting.class);
        assertEquals(1, reconnecting.getAttempt());
        assertEquals(Duration.ofSeconds(1), reconnecting.getDelay());
    }

    @Test
    void aRefusalThatWaitingCannotFixEndsTheEndpointInsteadOfLooping() throws Exception {
        for (int status : new int[] {400, 401, 403, 409, 422}) {
            sessionFailure = failure(status, null);
            StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
            StreamEvent.Ended ended = await(stream, StreamEvent.Ended.class);
            assertNotNull(ended, "status " + status);
        }
        assertEquals(0, sessions.get(), "the failing supplier never gave a session");
        assertEquals(0, connector.connections.size());
    }

    @Test
    void aHandshakeRefusedWith4xxOtherThan401408And429EndsAtOnce() throws Exception {
        for (int status : new int[] {400, 403, 404, 405, 409, 422}) {
            FakeStreamConnector fresh = new FakeStreamConnector();
            fresh.hello = connector.hello;
            fresh.plan.add(new StreamConnectException("refused", status, null, null));
            int before = sessions.get();
            StreamSession stream = start(builder().connector(fresh).subscribe(StreamSubscription.quotes("AAPL")));
            assertNotNull(await(stream, StreamEvent.Ended.class), "status " + status);
            assertEquals(status, raised(stream).getStatus());
            assertEquals(1, sessions.get() - before, "status " + status + ": one session, one handshake, no retry");
        }
    }

    @Test
    void aHandshakeRefusedWith401IsTriedOnceMoreWithANewSessionAndASecondRefusalEnds() throws Exception {
        connector.plan.add(new StreamConnectException("refused", 401, null, null));
        connector.plan.add(new StreamConnectException("refused", 403, null, null));
        StreamSession stopped = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        await(stopped, StreamEvent.Reconnecting.class);
        clock.advance(Duration.ofSeconds(1));
        await(stopped, StreamEvent.Ended.class);
        assertEquals(2, sessions.get(), "a new session once, for a ticket that may have run out; any refusal after it ends the endpoint");
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aRefusedHandshakeOnOneEndpointEndsBoth() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")).subscribe(StreamSubscription.ordersAndPositions()));
        FakeStreamConnector.Conn first = connector.awaitConnection(0);
        FakeStreamConnector.Conn second = connector.awaitConnection(1);
        FakeStreamConnector.Conn market = first.ticket.startsWith("market") ? first : second;
        FakeStreamConnector.Conn trading = market == first ? second : first;
        connector.plan.add(new StreamConnectException("refused", 403, null, null));
        market.serverClose(1000, "bye");
        clock.advance(await(stream, StreamEvent.Reconnecting.class).getDelay());

        TradersPostStreamException thrown = raised(stream);

        assertEquals(403, thrown.getStatus());
        assertEquals(StreamEndpoint.MARKET, thrown.getEndpoint());
        assertEquals(1000, trading.closeCode);
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void aRefusedSessionWhenOneEndpointReconnectsEndsBoth() throws Exception {
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")).subscribe(StreamSubscription.ordersAndPositions()));
        FakeStreamConnector.Conn first = connector.awaitConnection(0);
        FakeStreamConnector.Conn second = connector.awaitConnection(1);
        sessionFailure = io.traderspost.TestExceptions.authentication();
        first.serverClose(1000, "bye");
        clock.advance(await(stream, StreamEvent.Reconnecting.class).getDelay());

        assertThrows(TradersPostAuthenticationException.class, () -> {
            for (StreamEvent event : stream) {
                assertNotNull(event);
            }
        });

        assertEquals(1000, second.closeCode);
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    void a408Or429AfterAHandshake401IsStillRetried() throws Exception {
        for (int status : new int[] {408, 429}) {
            FakeStreamConnector fresh = new FakeStreamConnector();
            fresh.hello = connector.hello;
            fresh.plan.add(new StreamConnectException("refused", 401, null, null));
            fresh.plan.add(new StreamConnectException("later", status, null, null));
            StreamSession stream = start(builder().connector(fresh).subscribe(StreamSubscription.quotes("AAPL")));
            clock.advance(await(stream, StreamEvent.Reconnecting.class).getDelay());

            assertNotNull(await(stream, StreamEvent.Reconnecting.class), "status " + status);
        }
    }

    /** Reads to the end of a stream that ends with an error, and gives the error. */
    private static TradersPostStreamException raised(StreamSession stream) {
        return assertThrows(TradersPostStreamException.class, () -> {
            for (StreamEvent event : stream) {
                assertNotNull(event);
            }
        });
    }

    @Test
    void theHandshakeRefusalCountStartsAgainAfterAConnectionThatReachedHello() throws Exception {
        connector.plan.add(new StreamConnectException("refused", 401, null, null));
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        clock.advance(await(stream, StreamEvent.Reconnecting.class).getDelay());
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);
        connector.plan.add(new StreamConnectException("refused", 401, null, null));
        socket.serverClose(1000, "bye");
        clock.advance(await(stream, StreamEvent.Reconnecting.class).getDelay());

        assertNotNull(await(stream, StreamEvent.Reconnecting.class), "the first 401 after a hello is retried again");
    }

    @Test
    void aHandshakeRefusedWith408Or429Or5xxWaitsItsRetryAfterAndReconnects() throws Exception {
        for (int status : new int[] {408, 429, 502, 503}) {
            FakeStreamConnector again = new FakeStreamConnector();
            again.hello = connector.hello;
            again.plan.add(new StreamConnectException("later", status, Duration.ofSeconds(5), null));
            StreamEvent.Reconnecting reconnecting = await(start(builder().connector(again).subscribe(StreamSubscription.quotes("AAPL"))), StreamEvent.Reconnecting.class);
            assertEquals(Duration.ofSeconds(5), reconnecting.getDelay(), "status " + status + ": Retry-After is honoured");
        }
    }

    @Test
    void aHostileRetryAfterIsHonouredForAtMostAnHour() throws Exception {
        FakeStreamConnector again = new FakeStreamConnector();
        again.hello = connector.hello;
        again.plan.add(new StreamConnectException("later", 503, Duration.ofSeconds(315360000L), null));
        assertEquals(Duration.ofHours(1), await(start(builder().connector(again).subscribe(StreamSubscription.quotes("AAPL"))), StreamEvent.Reconnecting.class).getDelay(), "a handshake");

        sessionFailure = failure(429, Duration.ofSeconds(315360000L));
        assertEquals(Duration.ofHours(1), await(start(builder().subscribe(StreamSubscription.quotes("AAPL"))), StreamEvent.Reconnecting.class).getDelay(), "a session");
    }

    @Test
    void aSessionRefusedWith429IsRetriedAfterItsRetryAfter() throws Exception {
        sessionFailure = failure(429, Duration.ofSeconds(9));
        StreamEvent.Reconnecting reconnecting = await(start(builder().subscribe(StreamSubscription.quotes("AAPL"))), StreamEvent.Reconnecting.class);
        assertEquals(Duration.ofSeconds(9), reconnecting.getDelay());
        clock.settle();
        assertEquals(0, sessions.get());
    }

    @Test
    void theTwoEndpointsShareOneSessionAtStartAndAfterAReconnectTogether() throws Exception {
        ticketsExpire = true;
        start(builder().subscribe(StreamSubscription.quotes("AAPL")).subscribe(StreamSubscription.ordersAndPositions()));
        FakeStreamConnector.Conn a = connector.awaitConnection(0);
        FakeStreamConnector.Conn b = connector.awaitConnection(1);

        assertEquals(1, sessions.get(), "one request to open a session served both endpoints");
        assertEquals("1", a.ticket.substring(a.ticket.length() - 1));
        assertEquals("1", b.ticket.substring(b.ticket.length() - 1));
        assertNotEquals(a.ticket, b.ticket, "each endpoint has its own ticket");
    }

    @Test
    void aTicketIsNeverUsedTwiceByTheSameEndpoint() throws Exception {
        ticketsExpire = true;
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        connector.awaitConnection(0).serverClose(1000, "bye");
        clock.advance(await(stream, StreamEvent.Reconnecting.class).getDelay());

        assertEquals("market-ticket-2", connector.awaitConnection(1).ticket);
        assertEquals(2, sessions.get());
    }

    @Test
    void aSessionShorterThanTheRenewLeadIsRenewedAtHalfItsLifeAndNeverInALoop() throws Exception {
        connector.hello = hello(Duration.ofSeconds(100));
        StreamSession stream = start(builder().subscribe(StreamSubscription.quotes("AAPL")));
        FakeStreamConnector.Conn socket = connector.awaitConnection(0);
        await(stream, StreamEvent.Hello.class);

        elapse(socket, Duration.ofSeconds(40));
        assertEquals(0, socket.count("\"op\":\"reauthorize\""), "not renewed before half of its life");
        elapse(socket, Duration.ofSeconds(20));
        until(() -> socket.count("\"op\":\"reauthorize\"") == 1);

        // The answer is again shorter than the lead, and one that is already over is renewed ten seconds later, not at once.
        socket.server("{\"type\":\"reauthorized\",\"id\":\"r1\",\"expires_at\":\"" + clock.now().atOffset(ZoneOffset.UTC) + "\"}");
        clock.settle();
        assertEquals(1, socket.count("\"op\":\"reauthorize\""));
        elapse(socket, Duration.ofSeconds(10));
        until(() -> socket.count("\"op\":\"reauthorize\"") == 2);
    }

    @Test
    void aRenewalThatFailsIsRepeatedWithGrowingWaitsAndOneThatCannotWorkIsNotRepeated() throws Exception {
        for (int status : new int[] {503, 403}) {
            FakeStreamConnector fresh = new FakeStreamConnector();
            fresh.hello = hello(Duration.ofMinutes(5));
            StreamSession stream = start(builder().connector(fresh).subscribe(StreamSubscription.quotes("AAPL")));
            FakeStreamConnector.Conn socket = fresh.awaitConnection(0);
            await(stream, StreamEvent.Hello.class);
            sessionFailure = failure(status, null);
            int before = asked.get();

            elapse(socket, Duration.ofSeconds(130));
            elapse(socket, Duration.ofSeconds(130));
            elapse(socket, Duration.ofSeconds(130));

            int renewals = asked.get() - before;
            if (status == 403) {
                assertEquals(1, renewals, "a renewal that cannot work is tried once");
            } else {
                assertTrue(renewals >= 2 && renewals <= 4, "30 s, then 1 and 2 minutes apart, not every 30 s: " + renewals);
            }
            sessionFailure = null;
            stream.close();
        }
    }

    @Test
    void theGatewayEnvironmentVariableIsIgnored() throws Exception {
        assertEquals("wss://environment-gateway.invalid", System.getenv("TRADERSPOST_GATEWAY_URL"), "the test run sets it, to see that the SDK does not read it");
        start(builder().subscribe(StreamSubscription.quotes("AAPL")));

        assertEquals("wss://stream.test/stream/market", connector.awaitConnection(0).url.toString());
    }
}
