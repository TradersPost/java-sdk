package io.traderspost;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/** What the token endpoint gives: store it, and use {@link #getAccessToken()} as the token of a {@link TradersPostClient}. */
public final class TokenSet {
    private final String accessToken;
    private final String tokenType;
    private final String refreshToken;
    private final List<String> scopes;
    private final Instant expiresAt;

    /**
     * A token set, for one that was stored and is read back.
     *
     * @param accessToken the access token
     * @param tokenType the type of the token ({@code Bearer})
     * @param refreshToken the refresh token, or null when the grant has none
     * @param scopes what the token may do, as the server writes the scopes
     * @param expiresAt when the access token stops working, or null when not known
     */
    public TokenSet(String accessToken, String tokenType, String refreshToken, List<String> scopes, Instant expiresAt) {
        this.accessToken = accessToken;
        this.tokenType = tokenType;
        this.refreshToken = refreshToken;
        this.scopes = Collections.unmodifiableList(new ArrayList<>(scopes == null ? Collections.<String>emptyList() : scopes));
        this.expiresAt = expiresAt;
    }

    /** @return the access token: send it as the bearer token */
    @JsonIgnore
    public String getAccessToken() {
        return accessToken;
    }

    /** @return the type of the token ({@code Bearer}) */
    public String getTokenType() {
        return tokenType;
    }

    /** @return the refresh token, which renews the access token and is replaced at each renewal (store the new one); null when the grant has none */
    @JsonIgnore
    public String getRefreshToken() {
        return refreshToken;
    }

    /** @return what the token may do, which can be less than was asked, as the server writes the scopes */
    public List<String> getScopes() {
        return scopes;
    }

    /**
     * Whether the token carries a scope.
     *
     * @param scope the scope
     * @return true when it does
     */
    public boolean hasScope(Scope scope) {
        return scopes.contains(scope.getValue());
    }

    /** @return when the access token stops working, counted from the time of the answer; empty when the server did not say */
    @JsonIgnore
    public Optional<Instant> getExpiresAt() {
        return Optional.ofNullable(expiresAt);
    }

    // A plain ObjectMapper writes neither an Optional nor an Instant, and would fail on the whole set.
    @JsonProperty("expiresAt")
    private String expiresAtText() {
        return expiresAt == null ? null : expiresAt.toString();
    }

    /**
     * Whether the access token is past its expiry, or will be within {@code margin} (a lifetime of zero is expired at once; any margin is safe, however large): renew before a call, not after the 401.
     *
     * @param margin how early to count it as expired
     * @return true when it is, false when it is not or has no known expiry
     */
    public boolean expired(Duration margin) {
        if (expiresAt == null) {
            return false;
        }
        // Compared as durations so that a huge margin cannot overflow an Instant.
        Duration remaining = Duration.between(Instant.now(), expiresAt);
        return (margin == null ? Duration.ZERO : margin).compareTo(remaining) >= 0;
    }

    /** Hides the tokens. */
    @Override
    public String toString() {
        return "TokenSet{scopes=" + scopes + ", expiresAt=" + expiresAt + "}";
    }
}
