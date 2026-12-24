package io.traderspost.stream;

import io.traderspost.model.StreamingEndpoint;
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
    // The most a close waits for the gateway before it drops the socket.
    Duration closeTimeout = Duration.ofSeconds(1);
    /** Scheme, host, port and path (the prefix of every stream path, no trailing slash) of the gateway to connect to instead of the session's own, or null. Validated by the builder. */
    URI gateway;
    boolean reconnectWhenReplaced;
    int queueCapacity = 1000;
    Overflow overflow = Overflow.BLOCK;

    /** The settings as they are now, for one stream: what the builder is told later is not the stream's. */
    StreamConfig copy() {
        StreamConfig copy = new StreamConfig();
        copy.sessions = sessions;
        copy.connector = connector;
        copy.clock = clock;
        copy.random = random;
        copy.pingEvery = pingEvery;
        copy.silenceLimit = silenceLimit;
        copy.renewLead = renewLead;
        copy.backoffBase = backoffBase;
        copy.backoffMax = backoffMax;
        copy.jitter = jitter;
        copy.stableAfter = stableAfter;
        copy.connectTimeout = connectTimeout;
        copy.closeTimeout = closeTimeout;
        copy.gateway = gateway;
        copy.reconnectWhenReplaced = reconnectWhenReplaced;
        copy.queueCapacity = queueCapacity;
        copy.overflow = overflow;
        return copy;
    }

    /** The longest time taken from a caller: a longer one (an "infinite" one) is cut to this, so no sum of times overflows. */
    static Duration capped(Duration time) {
        Duration longest = Duration.ofDays(365);
        return time.compareTo(longest) > 0 ? longest : time;
    }

    /** No reconnect, whatever the server or the settings say, comes sooner than this after the last: there is no tight loop. */
    static final Duration MINIMUM_WAIT = Duration.ofSeconds(1);

    /** The soonest a session is renewed after it starts or is renewed. */
    static final Duration MINIMUM_RENEW_WAIT = Duration.ofSeconds(10);
    /** A {@code Retry-After} is honoured up to this (one hour): a hostile one of ten years must not stall the stream. */
    static final Duration LONGEST_RETRY_AFTER = Duration.ofHours(1);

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

    /** The session's address and ticket for an endpoint, or null when it has none. */
    static StreamingEndpoint endpoint(StreamingSession session, StreamEndpoint who) {
        if (session.getEndpoints() == null) {
            return null;
        }
        return who == StreamEndpoint.MARKET ? session.getEndpoints().getMarket() : session.getEndpoints().getTrading();
    }

    private boolean usable(StreamingSession session, StreamEndpoint who) {
        StreamingEndpoint ticket = endpoint(session, who);
        OffsetDateTime expires = ticket == null ? null : ticket.getExpiresAt();
        return expires != null && expires.toInstant().isAfter(clock.now().plus(TICKET_MARGIN));
    }

    /** The address to connect to for a session's: the session's own, or its path on the gateway, behind the path the gateway has (a proxy at {@code /tp}). */
    URI address(String sessionUrl) {
        URI session = URI.create(sessionUrl);
        if (gateway == null) {
            return session;
        }
        String scheme = "http".equals(gateway.getScheme()) || "ws".equals(gateway.getScheme()) ? "ws" : "wss";
        try {
            return new URI(scheme, null, gateway.getHost(), gateway.getPort(), (gateway.getPath() == null ? "" : gateway.getPath()) + session.getPath(), session.getQuery(), null);
        } catch (URISyntaxException invalid) {
            throw new io.traderspost.TradersPostConfigurationException("The session's streaming address cannot be moved to the gateway " + gateway + ".", invalid);
        }
    }

    /** Reads a gateway URL: ws, wss, http or https, with a host, and a path if it has one (kept as it is, less its trailing slashes), and no query, fragment or credentials. */
    static URI parseGateway(String text) {
        String trimmed = text == null ? "" : text.trim();
        URI parsed;
        try {
            parsed = new URI(trimmed);
        } catch (URISyntaxException invalid) {
            throw invalidGateway();
        }
        String scheme = parsed.getScheme() == null ? "" : parsed.getScheme().toLowerCase(java.util.Locale.ROOT);
        if (!(scheme.equals("ws") || scheme.equals("wss") || scheme.equals("http") || scheme.equals("https")) || parsed.getHost() == null
            || parsed.getRawQuery() != null || parsed.getRawFragment() != null || parsed.getRawUserInfo() != null) {
            throw invalidGateway();
        }
        try {
            String path = parsed.getPath() == null ? "" : parsed.getPath().replaceAll("/+$", "");
            return new URI(scheme, null, parsed.getHost(), parsed.getPort(), path.isEmpty() ? null : path, null, null);
        } catch (URISyntaxException invalid) {
            throw invalidGateway();
        }
    }

    /** The address is not shown: it may carry credentials. */
    private static io.traderspost.TradersPostConfigurationException invalidGateway() {
        return new io.traderspost.TradersPostConfigurationException("The gateway URL is not a ws, wss, http or https address with a host (and no query, fragment or credentials).");
    }
}
