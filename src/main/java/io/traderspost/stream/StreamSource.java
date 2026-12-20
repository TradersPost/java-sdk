package io.traderspost.stream;

import io.traderspost.model.TradingMode;

/** Where a message comes from: a connection account (with its mode and broker), or a market data feed of TradersPost. */
public final class StreamSource {
    private final String connectionAccountId;
    private final TradingMode mode;
    private final String brokerSlug;
    private final String platformBrokerSlug;
    private final String source;

    StreamSource(String connectionAccountId, TradingMode mode, String brokerSlug, String platformBrokerSlug, String source) {
        this.connectionAccountId = connectionAccountId;
        this.mode = mode;
        this.brokerSlug = brokerSlug;
        this.platformBrokerSlug = platformBrokerSlug;
        this.source = source;
    }

    /**
     * The connection account, for a message of an account.
     *
     * @return the id, or null for a market data feed
     */
    public String getConnectionAccountId() {
        return connectionAccountId;
    }

    /**
     * Paper or live.
     *
     * @return the mode, or null for a market data feed
     */
    public TradingMode getMode() {
        return mode;
    }

    /**
     * The broker the user sees, such as {@code topstep}.
     *
     * @return the slug, or null for a market data feed
     */
    public String getBrokerSlug() {
        return brokerSlug;
    }

    /**
     * The platform that carries the account's streams, such as {@code projectx} for {@code topstep}.
     *
     * @return the slug, or null for a market data feed
     */
    public String getPlatformBrokerSlug() {
        return platformBrokerSlug;
    }

    /**
     * The id of the market data feed, such as {@code massive}.
     *
     * @return the id, or null for an account
     */
    public String getSource() {
        return source;
    }

    @Override
    public String toString() {
        return source != null ? "StreamSource(source=" + source + ")" : "StreamSource(account=" + connectionAccountId + ", mode=" + mode + ", broker=" + brokerSlug + ")";
    }
}
