package io.traderspost.stream;

/** The execution that caused an order change. Decimals are strings. */
public final class StreamFill {
    private final String executionId;
    private final String quantity;
    private final String price;

    StreamFill(String executionId, String quantity, String price) {
        this.executionId = executionId;
        this.quantity = quantity;
        this.price = price;
    }

    /**
     * The broker's id of the execution.
     *
     * @return the id, or null when the broker gives none
     */
    public String getExecutionId() {
        return executionId;
    }

    /**
     * How much this fill filled.
     *
     * @return a decimal string
     */
    public String getQuantity() {
        return quantity;
    }

    /**
     * The price of this fill.
     *
     * @return a decimal string
     */
    public String getPrice() {
        return price;
    }

    @Override
    public String toString() {
        return "StreamFill(quantity=" + quantity + ", price=" + price + ")";
    }
}
