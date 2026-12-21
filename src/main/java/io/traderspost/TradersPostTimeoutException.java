package io.traderspost;

/** The whole answer (headers and body) did not arrive within the {@code timeout} of the client; a write that timed out may have been applied. */
public class TradersPostTimeoutException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    TradersPostTimeoutException(String message, Throwable cause) {
        super(message, cause);
    }
}
