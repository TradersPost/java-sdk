package io.traderspost.stream;

/** One of the two WebSocket endpoints of the streaming API. */
public enum StreamEndpoint {
    /** Quotes: the {@code /stream/market} endpoint, which needs the {@code stream:market} scope. */
    MARKET("market"),
    /** Orders and positions: the {@code /stream/trading} endpoint, which needs the {@code stream:trading} scope. */
    TRADING("trading");

    private final String path;

    StreamEndpoint(String path) {
        this.path = path;
    }

    /**
     * The name the API uses ({@code market} or {@code trading}).
     *
     * @return the name
     */
    public String getName() {
        return path;
    }
}
