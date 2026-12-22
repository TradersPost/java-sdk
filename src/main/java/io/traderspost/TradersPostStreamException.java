package io.traderspost;

import io.traderspost.stream.StreamEndpoint;
import io.traderspost.stream.StreamSubscription;

/**
 * A stream ended in a way it will not recover from by itself, and the iteration, {@code next()}, {@code poll(...)} and the publisher
 * of the {@link io.traderspost.stream.StreamSession} raise it: access was removed (close {@code 4403}), the server refused a message
 * of the client ({@code 4400}), a newer connection replaced this one ({@code 4409}, unless {@code reconnectWhenReplaced(true)}), the
 * WebSocket handshake was refused for good ({@link #getStatus()} is its HTTP status), or the session has no endpoint for what was
 * subscribed to, or the server refused a subscription and no other one was accepted or waiting
 * for an answer ({@link #getSubscription()}). Both endpoints are closed. A session the API refuses is raised as its own type, such as
 * {@link TradersPostAuthenticationException}.
 */
public class TradersPostStreamException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    private final StreamEndpoint endpoint;
    private final int closeCode;
    private final transient StreamSubscription subscription;

    /**
     * @param message what happened
     * @param endpoint the endpoint whose socket ended
     * @param closeCode the WebSocket close code
     */
    public TradersPostStreamException(String message, StreamEndpoint endpoint, int closeCode) {
        super(message, (Throwable) null);
        this.endpoint = endpoint;
        this.closeCode = closeCode;
        this.subscription = null;
    }

    /**
     * @param message what happened
     * @param endpoint the endpoint whose handshake was refused
     * @param status the HTTP status of the refusal
     * @param cause what went wrong underneath, or null
     */
    public TradersPostStreamException(String message, StreamEndpoint endpoint, int status, Throwable cause) {
        super(status, null, message, null, null, null, null, cause);
        this.endpoint = endpoint;
        this.closeCode = 0;
        this.subscription = null;
    }

    /**
     * The server refused a subscription and nothing else was left to deliver.
     *
     * @param message what happened
     * @param endpoint the endpoint that refused it
     * @param code the {@code code} of the server's error
     * @param subscription what was refused
     */
    public TradersPostStreamException(String message, StreamEndpoint endpoint, String code, StreamSubscription subscription) {
        super(0, code, message, null, null, null, null, null);
        this.endpoint = endpoint;
        this.closeCode = 0;
        this.subscription = subscription;
    }

    /**
     * The subscription the server refused, when that is why the stream ended ({@link #getCode()} says why); null otherwise.
     *
     * @return the value
     */
    public StreamSubscription getSubscription() {
        return subscription;
    }

    /**
     * The endpoint whose socket ended.
     *
     * @return the value
     */
    public StreamEndpoint getEndpoint() {
        return endpoint;
    }

    /**
     * The WebSocket close code that ended it ({@code 4400}, {@code 4403} or {@code 4409}), or 0 when no close code did.
     *
     * @return the value
     */
    public int getCloseCode() {
        return closeCode;
    }
}
