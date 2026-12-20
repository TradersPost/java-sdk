package io.traderspost.stream;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The type of a message of the stream (the {@code type} member), or of an event the client makes itself.
 *
 * <p>The API may add values, so this is a class and not a Java enum: a value this SDK does not know is read as an instance that keeps
 * the text the API sent. Compare with {@code equals}, or switch on {@link #getValue()}; {@link #isKnown()} says whether it is one of
 * the constants.
 */
public final class StreamMessageType {
    /** The first message of a socket. */
    public static final StreamMessageType HELLO = new StreamMessageType("hello");

    /** The latest quote of a symbol. */
    public static final StreamMessageType QUOTE = new StreamMessageType("quote");

    /** An order, complete, after a change. */
    public static final StreamMessageType ORDER = new StreamMessageType("order");

    /** A change to one position. */
    public static final StreamMessageType POSITION = new StreamMessageType("position");

    /** The full state of the orders or the positions of one account. */
    public static final StreamMessageType SNAPSHOT = new StreamMessageType("snapshot");

    /** The health of one broker account upstream. */
    public static final StreamMessageType ACCOUNT_STATUS = new StreamMessageType("account.status");

    /** The health of one market data feed. */
    public static final StreamMessageType SOURCE_STATUS = new StreamMessageType("source.status");

    /** The answer to a subscribe. */
    public static final StreamMessageType SUBSCRIBED = new StreamMessageType("subscribed");

    /** The answer to an unsubscribe, or the end of a subscription. */
    public static final StreamMessageType UNSUBSCRIBED = new StreamMessageType("unsubscribed");

    /** The answer to a modify. */
    public static final StreamMessageType MODIFIED = new StreamMessageType("modified");

    /** The answer to a reauthorize. */
    public static final StreamMessageType REAUTHORIZED = new StreamMessageType("reauthorized");

    /** The answer to a ping. */
    public static final StreamMessageType PONG = new StreamMessageType("pong");

    /** A command was refused; the socket stays open. */
    public static final StreamMessageType ERROR = new StreamMessageType("error");

    /** The server is about to close the socket. */
    public static final StreamMessageType GOODBYE = new StreamMessageType("goodbye");

    /** The accounts the credential may stream changed. */
    public static final StreamMessageType ACCESS_CHANGED = new StreamMessageType("access.changed");

    /** Made by the client: the socket dropped and a new one will be opened. */
    public static final StreamMessageType RECONNECTING = new StreamMessageType("reconnecting");

    /** Made by the client: the endpoint will not be reconnected. */
    public static final StreamMessageType ENDED = new StreamMessageType("ended");

    private static final List<StreamMessageType> KNOWN = Collections.unmodifiableList(Arrays.asList(HELLO, QUOTE, ORDER, POSITION, SNAPSHOT, ACCOUNT_STATUS, SOURCE_STATUS, SUBSCRIBED, UNSUBSCRIBED, MODIFIED, REAUTHORIZED, PONG, ERROR, GOODBYE, ACCESS_CHANGED, RECONNECTING, ENDED));

    private final String value;

    private StreamMessageType(String value) {
        this.value = value;
    }

    /**
     * The text of the value, as the API sends it.
     *
     * @return the text
     */
    public String getValue() {
        return value;
    }

    /**
     * Whether this is one of the values this version of the SDK knows.
     *
     * @return true for one of the constants
     */
    public boolean isKnown() {
        return KNOWN.contains(this);
    }

    /**
     * The values this version of the SDK knows.
     *
     * @return the constants
     */
    public static List<StreamMessageType> values() {
        return KNOWN;
    }

    /**
     * The value with this text: the constant when there is one, else a value that keeps the text.
     *
     * @param value the text
     * @return the value, or null for null
     */
    public static StreamMessageType fromValue(String value) {
        if (value == null) {
            return null;
        }
        for (StreamMessageType known : KNOWN) {
            if (known.value.equals(value)) {
                return known;
            }
        }
        return new StreamMessageType(value);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof StreamMessageType && ((StreamMessageType) other).value.equals(value);
    }

    @Override
    public int hashCode() {
        return value.hashCode();
    }

    @Override
    public String toString() {
        return value;
    }
}
