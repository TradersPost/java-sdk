package io.traderspost;

import java.net.http.HttpHeaders;
import java.time.Duration;

/**
 * What the OAuth helpers ({@link OAuth}) throw when an endpoint refuses the request (RFC 6749 section 5.2: {@link #getCode()} is
 * {@code invalid_grant}, {@code invalid_client}, {@code invalid_scope}, {@code invalid_target}, {@code temporarily_unavailable}...),
 * when the person refused the approval ({@code access_denied} on the redirect), or when the redirect is not the answer to this
 * request ({@link #STATE_MISMATCH}, {@link #ISSUER_MISMATCH}). It is not an answer of the API: it is not a
 * {@link TradersPostApiException}. A failure to reach the server is not one either: it is a {@link TradersPostConnectionException} or
 * a {@link TradersPostTimeoutException}.
 *
 * <p>{@link #isRetryable()} is true exactly for a 429 (the code or refresh token is not used up by it); every other refusal is final.
 * {@link #getStatus()} is the HTTP status of the answer, 0 for an error found on a redirect. The message never holds a token, a
 * secret or a code.
 */
public class TradersPostOAuthException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    /** A redirect whose state is not the one of the authorization request: it belongs to another sign-in, so its code is not used. */
    public static final String STATE_MISMATCH = "state_mismatch";

    /** A redirect from another authorization server than the one asked (RFC 9207), or with no issuer. */
    public static final String ISSUER_MISMATCH = "issuer_mismatch";

    /** A redirect that carries neither a code nor an error. */
    public static final String MISSING_CODE = "missing_code";

    /** An answer of an OAuth endpoint that is not the JSON the standard describes. */
    public static final String BAD_RESPONSE = "bad_response";

    private final String description;
    private final String challenge;

    TradersPostOAuthException(String code, String description, int status, HttpHeaders headers, Duration retryAfter, String challenge) {
        super(status, code, message(code, description, status), null, headers == null ? null : headers.firstValue("X-Request-Id").orElse(null), retryAfter, headers, null);
        this.description = description;
        this.challenge = challenge;
        // A 429 does not spend the code or the refresh token, so the same request may be sent again after the wait; nothing else is.
        retryable(status == 429);
    }

    /** An error found by the client itself, on a redirect or in an answer. */
    TradersPostOAuthException(String code, String description) {
        this(code, description, 0, null, null, null);
    }

    private static String message(String code, String description, int status) {
        StringBuilder message = new StringBuilder("oauth ").append(code);
        if (description != null && !description.isEmpty()) {
            message.append(": ").append(description);
        }
        if (status != 0) {
            message.append(" (HTTP ").append(status).append(')');
        }
        return message.toString();
    }

    /**
     * The {@code error_description}, for a person to read; null when there is none.
     *
     * @return the value
     */
    public String getDescription() {
        return description;
    }

    /**
     * The {@code WWW-Authenticate} header of the answer, which names the scheme a client must authenticate with; null when the answer
     * had none.
     *
     * @return the value
     */
    public String getChallenge() {
        return challenge;
    }
}
