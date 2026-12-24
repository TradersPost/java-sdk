package io.traderspost.stream;

import io.traderspost.model.StreamingSession;
import io.traderspost.TradersPostInvalidArgumentException;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;
import java.util.function.DoubleSupplier;
import java.util.function.Supplier;

/**
 * Describes a stream and opens it. Get one from {@code client.stream()}, say what you want, and call {@link #open()}:
 *
 * <pre>{@code
 * StreamSession stream = client.stream()
 *     .quotes("AAPL", "MSFT")        // the market endpoint
 *     .ordersAndPositions()          // the trading endpoint
 *     .open();
 * }</pre>
 *
 * <p>The token needs {@code stream:market} for quotes and {@code stream:trading} for orders and positions. {@link #open()} makes no
 * call: the sessions are opened by the stream's own threads, so a refusal (a bad token, a missing scope, streaming not enabled for
 * the account) arrives as the {@link StreamEvent.Ended} of the endpoint, and the stream then throws it.
 */
public final class StreamBuilder {
    private final StreamConfig config = new StreamConfig();
    private final List<StreamSubscription> subscriptions = new ArrayList<>();

    private HttpClient httpClient;
    private Consumer<StreamSession> opened = session -> { };
    private String gatewayUrl;

    /**
     * Made by {@code client.stream()}: use that.
     *
     * @param sessions opens a session ({@code POST /v1/streaming/sessions}); it is called for every connection and every renewal
     * @param httpClient the client for the WebSockets (the one of the SDK client), or null for a default one
     */
    public StreamBuilder(Supplier<StreamingSession> sessions, HttpClient httpClient) {
        this.config.sessions = sessions;
        this.httpClient = httpClient;
    }

    /**
     * Told of every stream this builder opens: how a client closes its streams with itself.
     *
     * @param listener what to tell
     * @return this builder
     */
    public StreamBuilder onOpen(Consumer<StreamSession> listener) {
        opened = opened.andThen(listener);
        return this;
    }

    /**
     * Subscribes to the quotes of these symbols.
     *
     * @param symbols the symbols
     * @return this builder
     */
    public StreamBuilder quotes(String... symbols) {
        return subscribe(StreamSubscription.quotes(symbols));
    }

    /**
     * Subscribes to the orders and the positions of all your accounts.
     *
     * @return this builder
     */
    public StreamBuilder ordersAndPositions() {
        return subscribe(StreamSubscription.ordersAndPositions());
    }

    /**
     * Subscribes to something; see {@link StreamSubscription} for the ones with a filter or a pace.
     *
     * @param subscription what to ask for
     * @return this builder
     */
    public StreamBuilder subscribe(StreamSubscription subscription) {
        subscriptions.add(subscription);
        return this;
    }

    /**
     * How many events wait for you before {@link Overflow} applies (default 1000).
     *
     * @param capacity at least 1
     * @return this builder
     */
    public StreamBuilder queueCapacity(int capacity) {
        if (capacity < 1) {
            throw new io.traderspost.TradersPostConfigurationException("The queue capacity must be at least 1.");
        }
        config.queueCapacity = capacity;
        return this;
    }

    /**
     * What to do when the queue is full (default {@link Overflow#BLOCK}).
     *
     * @param overflow the policy
     * @return this builder
     */
    public StreamBuilder overflow(Overflow overflow) {
        config.overflow = overflow;
        return this;
    }

    /**
     * Whether to connect again after {@code 4409} (a newer connection replaced this one). Off by default: two programs that both
     * reconnect would replace each other for ever, so the stream raises a {@link io.traderspost.TradersPostStreamException} and you decide.
     *
     * @param reconnect true to reconnect
     * @return this builder
     */
    public StreamBuilder reconnectWhenReplaced(boolean reconnect) {
        config.reconnectWhenReplaced = reconnect;
        return this;
    }

    /**
     * The HttpClient the WebSockets use (proxy, TLS settings). By default the one of the SDK client. It must not follow redirects
     * (HttpClient.Redirect.NEVER, the default): {@link #open()} refuses one that does.
     *
     * @param httpClient the client
     * @return this builder
     */
    public StreamBuilder httpClient(HttpClient httpClient) {
        this.httpClient = httpClient;
        return this;
    }

    /**
     * Connects the sockets to another gateway: a relay, a proxy or a gateway of your own (a local development gateway, a test double).
     * The scheme, host and port of every session address the API hands out are replaced by these and its path is kept, so
     * {@code gatewayUrl("wss://relay.internal:8443")} turns {@code wss://stream.traderspost.io/v1/trading} into
     * {@code wss://relay.internal:8443/v1/trading}. A path on the gateway is kept in front of the stream path, the way the path of
     * the client's {@code baseUrl} is in front of the REST paths: {@code gatewayUrl("wss://proxy.example/tp")} gives
     * {@code wss://proxy.example/tp/v1/trading} (a trailing slash makes no difference). {@code http} and {@code ws} give a plain {@code ws} socket, {@code https} and
     * {@code wss} a TLS one. The ticket is sent to that host, so name only a gateway you trust. No environment variable is read for it. The REST calls (the sessions) go to the
     * client's {@code baseUrl}, not here.
     *
     * <p>A gateway behind your own certificate authority needs that CA in the {@link javax.net.ssl.SSLContext} of the
     * {@link #httpClient(HttpClient)} (see the Java SDK page of the documentation for the recipe).
     *
     * @param gatewayUrl a ws, wss, http or https address with a host, an optional path, and no query or credentials
     * @return this builder
     * @throws io.traderspost.TradersPostConfigurationException when the address is not one of those
     */
    public StreamBuilder gatewayUrl(String gatewayUrl) {
        StreamConfig.parseGateway(gatewayUrl);
        this.gatewayUrl = gatewayUrl;
        return this;
    }

    /**
     * How often the client pings (default 20 seconds) and how long a silent socket is kept (default 60 seconds).
     *
     * @param pingEvery the ping interval
     * @param silenceLimit the longest silence
     * @return this builder
     */
    public StreamBuilder heartbeat(Duration pingEvery, Duration silenceLimit) {
        config.pingEvery = positive(pingEvery, "The ping interval");
        config.silenceLimit = positive(silenceLimit, "The silence limit");
        return this;
    }

    private static Duration positive(Duration time, String what) {
        if (time == null || time.isZero() || time.isNegative()) {
            throw new TradersPostInvalidArgumentException(what + " must be positive.");
        }
        return StreamConfig.capped(time);
    }

    /**
     * How long before the session ends it is renewed (default 3 minutes).
     *
     * @param lead the lead
     * @return this builder
     */
    public StreamBuilder renewLead(Duration lead) {
        config.renewLead = StreamConfig.capped(lead);
        return this;
    }

    /**
     * The back-off between reconnects: {@code min(max, base * 2^n)} plus up to {@code jitter} (defaults 1 s, 30 s, 1 s).
     *
     * @param base the first wait
     * @param max the longest wait
     * @param jitter the most random time added
     * @return this builder
     */
    public StreamBuilder backoff(Duration base, Duration max, Duration jitter) {
        config.backoffBase = StreamConfig.capped(base);
        config.backoffMax = StreamConfig.capped(max);
        config.jitter = StreamConfig.capped(jitter);
        return this;
    }

    /**
     * Replaces the WebSocket connector. For tests: a fake one runs a stream with no network.
     *
     * @param connector the connector
     * @return this builder
     */
    public StreamBuilder connector(WebSocketConnector connector) {
        config.connector = connector;
        return this;
    }

    /**
     * Replaces the clock. For tests: a fake one runs a stream without waiting for real time.
     *
     * @param clock the clock
     * @return this builder
     */
    public StreamBuilder clock(StreamClock clock) {
        config.clock = clock;
        return this;
    }

    /**
     * Replaces the source of the random numbers of the jitter (0 to 1). For tests.
     *
     * @param random the source
     * @return this builder
     */
    public StreamBuilder random(DoubleSupplier random) {
        config.random = random;
        return this;
    }

    /**
     * Starts the stream: one thread for each endpoint you subscribed to. It does not wait for the connection.
     *
     * @return the running stream; close it
     * @throws IllegalStateException when nothing was subscribed to
     */
    public StreamSession open() {
        if (subscriptions.isEmpty()) {
            throw new IllegalStateException("Subscribe to something first: quotes(...), ordersAndPositions() or subscribe(...).");
        }
        String gateway = gatewayUrl;
        if (gateway != null && !gateway.trim().isEmpty()) {
            config.gateway = StreamConfig.parseGateway(gateway);
        }
        if (config.connector == null) {
            config.connector = WebSocketConnector.jdk(httpClient);
        }
        StreamSession session = new StreamSession(config.copy(), subscriptions);
        session.start();
        opened.accept(session);
        return session;
    }
}
