package io.traderspost;

/** A setting of the client is wrong (no token, a base URL that is not a URL, a timeout that is not positive). Nothing was sent. It is not an answer of the API: {@link #getStatus()} is 0. */
public class TradersPostConfigurationException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    /**
     * @param message what is wrong
     * @param cause what went wrong underneath, or null
     */
    public TradersPostConfigurationException(String message, Throwable cause) {
        super(message, cause);
    }

    /**
     * @param message what is wrong
     */
    public TradersPostConfigurationException(String message) {
        this(message, null);
    }
}
