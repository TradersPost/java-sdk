package io.traderspost;

/** An argument of a call is wrong (a required one is missing). Nothing was sent. It is not an answer of the API: {@link #getStatus()} is 0. */
public class TradersPostInvalidArgumentException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    /**
     * @param message what is wrong
     * @param cause what went wrong underneath, or null
     */
    public TradersPostInvalidArgumentException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * @param message what is wrong
     */
    public TradersPostInvalidArgumentException(String message) {
        this(message, null);
    }
}
