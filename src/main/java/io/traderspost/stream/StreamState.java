package io.traderspost.stream;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The state of an upstream connection of the stream, as {@code account.status} and {@code source.status} say it.
 *
 * <p>The API may add values, so this is a class and not a Java enum: a value this SDK does not know is read as an instance that keeps
 * the text the API sent. Compare with {@code equals}, or switch on {@link #getValue()}; {@link #isKnown()} says whether it is one of
 * the constants.
 */
public final class StreamState {
    /** Will become open or fail. */
    public static final StreamState CONNECTING = new StreamState("connecting");

    /** Working. */
    public static final StreamState OPEN = new StreamState("open");

    /** Will become open or fail. */
    public static final StreamState RECONNECTING = new StreamState("reconnecting");

    /** Will not come back without a change on your side. */
    public static final StreamState CLOSED = new StreamState("closed");

    private static final List<StreamState> KNOWN = Collections.unmodifiableList(Arrays.asList(CONNECTING, OPEN, RECONNECTING, CLOSED));

    private final String value;

    private StreamState(String value) {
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
    public static List<StreamState> values() {
        return KNOWN;
    }

    /**
     * The value with this text: the constant when there is one, else a value that keeps the text.
     *
     * @param value the text
     * @return the value, or null for null
     */
    public static StreamState fromValue(String value) {
        if (value == null) {
            return null;
        }
        for (StreamState known : KNOWN) {
            if (known.value.equals(value)) {
                return known;
            }
        }
        return new StreamState(value);
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof StreamState && ((StreamState) other).value.equals(value);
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
