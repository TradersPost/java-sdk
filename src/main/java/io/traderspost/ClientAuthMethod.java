package io.traderspost;

import java.util.Optional;

/** How an app proves itself at the token endpoint. */
public enum ClientAuthMethod {
    /** A public app: it sends only its client id and relies on PKCE. */
    NONE("none"),
    /** Sends {@code client_id} and {@code client_secret} in the body of the token request. */
    CLIENT_SECRET_POST("client_secret_post"),
    /** Sends them as HTTP Basic: the form-encoded id and secret, joined by a colon, in Base64. */
    CLIENT_SECRET_BASIC("client_secret_basic");

    private final String value;

    ClientAuthMethod(String value) {
        this.value = value;
    }

    /**
     * The method as OAuth writes it ({@code client_secret_post}).
     *
     * @return the value
     */
    public String getValue() {
        return value;
    }

    /**
     * The method that is written {@code value}.
     *
     * @param value the name
     * @return the method, or empty when this SDK does not know it
     */
    public static Optional<ClientAuthMethod> fromValue(String value) {
        for (ClientAuthMethod method : values()) {
            if (method.value.equals(value)) {
                return Optional.of(method);
            }
        }
        return Optional.empty();
    }

    @Override
    public String toString() {
        return value;
    }
}
