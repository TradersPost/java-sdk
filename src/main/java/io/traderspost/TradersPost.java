package io.traderspost;

/**
 * The hand-written entry point: an {@link ApiClient} that sends the bearer token and identifies this SDK
 * ({@code User-Agent: traderspost-java/<version>}). Use {@code new ApiClient()} instead to configure everything yourself.
 */
public final class TradersPost {
    /** The version of this SDK, sent in the User-Agent. */
    public static final String VERSION = "0.1.0";

    /** The User-Agent every request of {@link #client(String)} carries. */
    public static final String USER_AGENT = "traderspost-java/" + VERSION;

    private TradersPost() {
    }

    /** A client for https://api.traderspost.io that authenticates with the given personal API token or OAuth access token. */
    public static ApiClient client(String token) {
        return new ApiClient().setRequestInterceptor(request -> request
            .header("Authorization", "Bearer " + token)
            .header("User-Agent", USER_AGENT));
    }
}
