package io.traderspost;

import java.net.http.HttpRequest;
import java.util.regex.Pattern;

/**
 * The operations whose successful answer holds a secret: a webhook address or a stream ticket. No error keeps the body of their 2xx answer, whatever
 * went wrong with it. (The token answers of {@link OAuth} are never kept either.)
 */
final class SecretAnswers {
    private static final Pattern SECRET = Pattern.compile("(POST .*/v1/streaming/sessions|GET .*/v1/strategies/[^/]+/webhook|POST .*/v1/strategies/[^/]+/rotate-webhook)");

    private SecretAnswers() {
    }

    static boolean isRotation(HttpRequest request) {
        return request.method().equals("POST") && request.uri().getRawPath().endsWith("/rotate-webhook");
    }

    static boolean holdsSecret(HttpRequest request) {
        return SECRET.matcher(request.method() + " " + request.uri().getRawPath()).matches();
    }
}
