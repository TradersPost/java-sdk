package io.traderspost;

/** No answer came within the {@code timeout} of the client. A {@link TradersPostConnectionException}, so catch that to handle both. */
public class TradersPostTimeoutException extends TradersPostConnectionException {
    private static final long serialVersionUID = 1L;

    public TradersPostTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
