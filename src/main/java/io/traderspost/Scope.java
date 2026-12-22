package io.traderspost;

import java.util.Arrays;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.stream.Collectors;

/** A permission an OAuth app asks for and a token carries. A token acts for one account and only within its scopes. */
public enum Scope {
    /** {@code read:account}. */
    READ_ACCOUNT("read:account"),
    /** {@code read:trading}. */
    READ_TRADING("read:trading"),
    /** {@code write:config}. */
    WRITE_CONFIG("write:config"),
    /** {@code write:trading:paper}. */
    WRITE_TRADING_PAPER("write:trading:paper"),
    /** {@code write:trading:live}: trading with real money, which an app asks for on purpose. */
    WRITE_TRADING_LIVE("write:trading:live"),
    /** {@code stream:market}. */
    STREAM_MARKET("stream:market"),
    /** {@code stream:trading}. */
    STREAM_TRADING("stream:trading");

    private static final List<Scope> DEFAULTS = Collections.unmodifiableList(
        Arrays.asList(READ_ACCOUNT, READ_TRADING, WRITE_CONFIG, WRITE_TRADING_PAPER, STREAM_MARKET, STREAM_TRADING));

    private final String value;

    Scope(String value) {
        this.value = value;
    }

    /**
     * The scope as the API writes it ({@code read:account}).
     *
     * @return the value
     */
    public String getValue() {
        return value;
    }

    /**
     * The scopes to ask for when the app has no reason to ask for more: everything except trading with real money, which an app asks
     * for on purpose with {@link #WRITE_TRADING_LIVE}.
     *
     * @return the six scopes, in a list that cannot be changed
     */
    public static List<Scope> defaults() {
        return DEFAULTS;
    }

    /**
     * The scope that is written {@code value}.
     *
     * @param value the name, such as {@code read:account}
     * @return the scope, or empty when this SDK does not know it
     */
    public static Optional<Scope> fromValue(String value) {
        for (Scope scope : values()) {
            if (scope.value.equals(value)) {
                return Optional.of(scope);
            }
        }
        return Optional.empty();
    }

    /** The scopes as the space-separated list of OAuth. */
    static String join(Collection<Scope> scopes) {
        return scopes.stream().map(Scope::getValue).collect(Collectors.joining(" "));
    }

    @Override
    public String toString() {
        return value;
    }
}
