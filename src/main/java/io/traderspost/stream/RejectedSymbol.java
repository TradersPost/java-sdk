package io.traderspost.stream;

/** A symbol a subscription did not take. */
public final class RejectedSymbol {
    private final String symbol;
    private final String code;

    RejectedSymbol(String symbol, String code) {
        this.symbol = symbol;
        this.code = code;
    }

    /**
     * The symbol as it was sent.
     *
     * @return the symbol
     */
    public String getSymbol() {
        return symbol;
    }

    /**
     * Why it was refused, such as {@code invalid_symbol}.
     *
     * @return the code
     */
    public String getCode() {
        return code;
    }
}
