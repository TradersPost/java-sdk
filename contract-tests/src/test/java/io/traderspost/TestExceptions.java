package io.traderspost;

import java.time.Duration;

/** Builds the SDK's exceptions for tests, which only the SDK itself may do (their constructors are not public). */
public final class TestExceptions {
    private TestExceptions() {
    }

    public static TradersPostException api(int status, Duration retryAfter) {
        return new TradersPostApiException(status, null, "refused", null, null, retryAfter, null, null);
    }

    public static TradersPostException authentication() {
        return new TradersPostAuthenticationException(401, "unauthenticated", "no", null, null, null, null, null);
    }

    public static TradersPostException configuration() {
        return new io.traderspost.TradersPostConfigurationException("The token provider failed.");
    }
}
