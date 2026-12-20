package io.traderspost.stream;

import io.traderspost.model.StreamingSession;
import java.net.URI;
import java.net.URISyntaxException;
import java.time.Duration;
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
            throw new IllegalArgumentException("The session's streaming address cannot be moved to the gateway " + gateway + ".", invalid);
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

    private static IllegalArgumentException invalidGateway(String text) {
        return new IllegalArgumentException("The gateway URL \"" + text + "\" is not a ws, wss, http or https address without a path.");
    }
}
