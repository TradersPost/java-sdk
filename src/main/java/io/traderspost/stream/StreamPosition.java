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
    private final String currentPrice;
    private final String underlyingSymbol;
    private final String strikePrice;
    private final String optionType;
    private final String expirationDate;

    StreamPosition(String symbol, String assetClass, String side, String quantity, String averageEntryPrice, String unrealizedPl, String marketValue,
            String currentPrice, String underlyingSymbol, String strikePrice, String optionType, String expirationDate) {
        this.symbol = symbol;
        this.assetClass = assetClass;
        this.side = side;
        this.quantity = quantity;
        this.averageEntryPrice = averageEntryPrice;
        this.unrealizedPl = unrealizedPl;
        this.marketValue = marketValue;
        this.currentPrice = currentPrice;
        this.underlyingSymbol = underlyingSymbol;
        this.strikePrice = strikePrice;
        this.optionType = optionType;
        this.expirationDate = expirationDate;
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

    /**
     * The price of one unit at the broker, null when the broker gives none.
     *
     * @return a decimal string
     */
    public String getCurrentPrice() {
        return currentPrice;
    }

    /**
     * The symbol an option is on, null when the position is not an option.
     *
     * @return the symbol
     */
    public String getUnderlyingSymbol() {
        return underlyingSymbol;
    }

    /**
     * The strike price of an option, null when the position is not an option.
     *
     * @return a decimal string
     */
    public String getStrikePrice() {
        return strikePrice;
    }

    /**
     * {@code call} or {@code put}, null when the position is not an option.
     *
     * @return the option type
     */
    public String getOptionType() {
        return optionType;
    }

    /**
     * The expiration day of an option, null when the position is not an option.
     *
     * @return a YYYY-MM-DD day
     */
    public String getExpirationDate() {
        return expirationDate;
    }

    @Override
    public String toString() {
        return "StreamPosition(symbol=" + symbol + ", side=" + side + ", quantity=" + quantity + ")";
    }
}
