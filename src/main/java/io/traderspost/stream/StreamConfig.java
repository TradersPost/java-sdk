package io.traderspost.stream;

import io.traderspost.model.StreamingSession;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.EnumSet;
import java.util.Set;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.DoubleSupplier;
import java.util.function.Supplier;

/** The settings of one stream, as the builder made them. */
final class StreamConfig {
    Supplier<StreamingSession> sessions;
    WebSocketConnector connector;
    StreamClock clock = StreamClock.system();
    DoubleSupplier random = Math::random;
    Duration pingEvery = Duration.ofSeconds(20);
    Duration silenceLimit = Duration.ofSeconds(60);
    Duration renewLead = Duration.ofMinutes(3);
    Duration backoffBase = Duration.ofSeconds(1);
    Duration backoffMax = Duration.ofSeconds(30);
    Duration jitter = Duration.ofSeconds(1);
    Duration stableAfter = Duration.ofSeconds(30);
    Duration connectTimeout = Duration.ofSeconds(10);
    Duration closeTimeout = Duration.ofSeconds(5);
    /** Scheme, host and port of the gateway to connect to instead of the session's own, or null. Validated by the builder. */
    URI gateway;
    boolean reconnectWhenReplaced;
    int queueCapacity = 1000;
    Overflow overflow = Overflow.BLOCK;

    /** No reconnect, whatever the server or the settings say, comes sooner than this after the last: there is no tight loop. */
    static final Duration MINIMUM_WAIT = Duration.ofMillis(250);

    /** A ticket is shared with the other endpoint only while it has at least this long to live. */
    private static final Duration TICKET_MARGIN = Duration.ofSeconds(10);

    private final ReentrantLock sessionLock = new ReentrantLock();
    private StreamingSession shared;
    private final Set<StreamEndpoint> served = EnumSet.noneOf(StreamEndpoint.class);

    /**
     * A session for the endpoint {@code who}. One request to open a session gives a ticket for each endpoint, so the market and the
     * trading endpoint share it: the last session opened is handed to an endpoint that has not used it yet, while its ticket for that
     * endpoint is still good, and a new one is opened only when it cannot be. A ticket works once, so an endpoint never gets one twice.
     */
    StreamingSession session(StreamEndpoint who) {
        sessionLock.lock();
        try {
            if (shared != null && !served.contains(who) && usable(shared, who)) {
                served.add(who);
                return shared;
            }
            StreamingSession opened = sessions.get();
            shared = opened;
            served.clear();
            served.add(who);
            return opened;
        } finally {
            sessionLock.unlock();
        }
    }

    private boolean usable(StreamingSession session, StreamEndpoint who) {
        io.traderspost.model.StreamingEndpoint ticket = who == StreamEndpoint.MARKET ? session.getEndpoints().getMarket() : session.getEndpoints().getTrading();
        OffsetDateTime expires = ticket == null ? null : ticket.getExpiresAt();
        return expires != null && expires.toInstant().isAfter(clock.now().plus(TICKET_MARGIN));
    }

    /** The address to connect to for a session's: the session's own, or its path on the gateway. */
    URI address(String sessionUrl) {
        URI session = URI.create(sessionUrl);
        if (gateway == null) {
            return session;
        }
        String scheme = "http".equals(gateway.getScheme()) || "ws".equals(gateway.getScheme()) ? "ws" : "wss";
        try {
            return new URI(scheme, null, gateway.getHost(), gateway.getPort(), session.getPath(), session.getQuery(), null);
        } catch (URISyntaxException invalid) {
            throw new io.traderspost.TradersPostConfigurationException("The session's streaming address cannot be moved to the gateway " + gateway + ".", invalid);
        }
    }

    /** Reads a gateway URL: ws, wss, http or https, with a host and no path, query, fragment or credentials. */
    static URI parseGateway(String text) {
        String trimmed = text == null ? "" : text.trim();
        URI parsed;
        try {
            parsed = new URI(trimmed);
        } catch (URISyntaxException invalid) {
            throw invalidGateway(trimmed);
        }
        String scheme = parsed.getScheme() == null ? "" : parsed.getScheme().toLowerCase(java.util.Locale.ROOT);
        boolean pathless = parsed.getRawPath() == null || parsed.getRawPath().isEmpty() || "/".equals(parsed.getRawPath());
        if (!(scheme.equals("ws") || scheme.equals("wss") || scheme.equals("http") || scheme.equals("https")) || parsed.getHost() == null
            || !pathless || parsed.getRawQuery() != null || parsed.getRawFragment() != null || parsed.getRawUserInfo() != null) {
            throw invalidGateway(trimmed);
        }
        try {
            return new URI(scheme, null, parsed.getHost(), parsed.getPort(), null, null, null);
        } catch (URISyntaxException invalid) {
            throw invalidGateway(trimmed);
        }
    }

    private static io.traderspost.TradersPostConfigurationException invalidGateway(String text) {
        return new io.traderspost.TradersPostConfigurationException("The gateway URL \"" + text + "\" is not a ws, wss, http or https address without a path.");
    }
}
