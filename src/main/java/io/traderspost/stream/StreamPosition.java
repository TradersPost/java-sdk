package io.traderspost.stream;

/** A position as a snapshot of the stream carries it. Decimals are strings, as everywhere in the API. */
public final class StreamPosition {
    private final String symbol;
    private final String assetClass;
    private final String side;
    private final String quantity;
    private final String averageEntryPrice;
    private final String unrealizedPl;
    private final String marketValue;

    StreamPosition(String symbol, String assetClass, String side, String quantity, String averageEntryPrice, String unrealizedPl, String marketValue) {
        this.symbol = symbol;
        this.assetClass = assetClass;
        this.side = side;
        this.quantity = quantity;
        this.averageEntryPrice = averageEntryPrice;
        this.unrealizedPl = unrealizedPl;
        this.marketValue = marketValue;
    }

    /**
     * The symbol as TradersPost reads it.
     *
     * @return the symbol
     */
    public String getSymbol() {
        return symbol;
    }

    /**
     * The asset class, such as {@code us_equity}.
     *
     * @return the asset class
     */
    public String getAssetClass() {
        return assetClass;
    }

    /**
     * {@code long} or {@code short}.
     *
     * @return the side
     */
    public String getSide() {
        return side;
    }

    /**
     * The size, negative for a short.
     *
     * @return a decimal string
     */
    public String getQuantity() {
        return quantity;
    }

    /**
     * The average price the position was entered at.
     *
     * @return a decimal string
     */
    public String getAverageEntryPrice() {
        return averageEntryPrice;
    }

    /**
     * The profit or loss at the price the broker's positions carry; keep it live from the quotes.
     *
     * @return a decimal string
     */
    public String getUnrealizedPl() {
        return unrealizedPl;
    }

    /**
     * What the position is worth at that price.
     *
     * @return a decimal string
     */
    public String getMarketValue() {
        return marketValue;
    }

    @Override
    public String toString() {
        return "StreamPosition(symbol=" + symbol + ", side=" + side + ", quantity=" + quantity + ")";
    }
}
