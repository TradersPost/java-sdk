package io.traderspost.stream;

/** What changed about one position, as a {@code position} message carries it. Decimals are strings. */
public final class PositionChange {
    private final String symbol;
    private final String assetClass;
    private final String side;
    private final String quantity;
    private final boolean closed;
    private final String averageEntryPrice;

    PositionChange(String symbol, String assetClass, String side, String quantity, boolean closed, String averageEntryPrice) {
        this.symbol = symbol;
        this.assetClass = assetClass;
        this.side = side;
        this.quantity = quantity;
        this.closed = closed;
        this.averageEntryPrice = averageEntryPrice;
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
     * The asset class, such as {@code us_equity}, when the broker says.
     *
     * @return the asset class or null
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
     * The size after the change, negative for a short.
     *
     * @return a decimal string
     */
    public String getQuantity() {
        return quantity;
    }

    /**
     * Whether the position is gone.
     *
     * @return true when it is closed
     */
    public boolean isClosed() {
        return closed;
    }

    /**
     * The average price the position was entered at.
     *
     * @return a decimal string, or null when the broker does not say
     */
    public String getAverageEntryPrice() {
        return averageEntryPrice;
    }

    @Override
    public String toString() {
        return "PositionChange(symbol=" + symbol + ", side=" + side + ", quantity=" + quantity + ", closed=" + closed + ")";
    }
}
