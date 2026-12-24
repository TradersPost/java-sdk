package io.traderspost;

import com.fasterxml.jackson.annotation.JsonIgnore;

/**
 * The sign-in page to send the person to, and what to keep until they come back. Keep {@link #getCodeVerifier()} and
 * {@link #getState()} where the redirect can find them (a session on the server, never the browser's address).
 */
public final class AuthorizationRequest {
    private final String url;
    private final String state;
    private final String codeVerifier;

    AuthorizationRequest(String url, String state, String codeVerifier) {
        this.url = url;
        this.state = state;
        this.codeVerifier = codeVerifier;
    }

    /** @return the page to send the person to */
    public String getUrl() {
        return url;
    }

    /** @return what to compare with the {@code state} of the redirect ({@link OAuth#parseCallback} does) */
    public String getState() {
        return state;
    }

    /** @return the secret half of the PKCE pair; {@link OAuth#exchange} sends it. It is left out of JSON of this object: keep it on its own */
    @JsonIgnore
    public String getCodeVerifier() {
        return codeVerifier;
    }

    /** Hides the verifier. */
    @Override
    public String toString() {
        return "AuthorizationRequest{url=" + url + "}";
    }
}
