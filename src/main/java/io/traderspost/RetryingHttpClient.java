package io.traderspost;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.Authenticator;
import java.net.ConnectException;
import java.net.URI;
import java.net.CookieHandler;
import java.net.ProxySelector;
import java.net.http.HttpClient;
import java.net.http.HttpConnectTimeoutException;
import java.net.http.HttpHeaders;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.UnresolvedAddressException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadLocalRandom;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;

/**
 * The HTTP client every call goes through: it gives a write an {@code Idempotency-Key} unless the caller set one, and retries
 * under the same key. A missed order is better than a duplicate, so a write is retried only after a 429, a 503 that carries
 * {@code Retry-After} (and does not say {@code outcome_unknown} or {@code Idempotency-Key-Kept: true}), or a connection that
 * failed before the request was sent; never after a bare 502, a 503 without {@code Retry-After}, a 504 or a timeout waiting for the
 * answer. A read is retried after 429, 502, 503, 504 and any connection failure. The wait is the answer's {@code Retry-After}
 * (at most 30 s) or an exponential backoff with jitter.
 */
final class RetryingHttpClient extends HttpClient {
    /** Sleeps; replaced in tests. */
    interface Sleeper {
        void sleep(Duration duration) throws InterruptedException;
    }

    static final Duration MAX_RETRY_AFTER = Duration.ofSeconds(30);
    private static final Duration BASE_DELAY = Duration.ofMillis(500);
    private static final Duration MAX_DELAY = Duration.ofSeconds(8);

    private final HttpClient delegate;
    private final int maxRetries;
    private final Sleeper sleeper;
    private final String host;

    /** The header the facade sets on the few operations the API never repeats (a close, a modify, an order); it is not sent. */
    static final String NEVER_RETRIED = "X-TradersPost-Never-Retried";

    /** Says which host a failure was for: added to the failure as a suppressed note, as the failure keeps its own type. */
    static final class HostNote extends RuntimeException {
        private static final long serialVersionUID = 1L;

        HostNote(String host) {
            super(host, null, false, false);
        }
    }

    RetryingHttpClient(HttpClient delegate, int maxRetries, String host) {
        this(delegate, maxRetries, host, duration -> Thread.sleep(duration.toMillis()));
    }

    RetryingHttpClient(HttpClient delegate, int maxRetries, String host, Sleeper sleeper) {
        this.delegate = delegate;
        this.maxRetries = maxRetries;
        this.host = host;
        this.sleeper = sleeper;
    }

    @Override
    public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler) throws IOException, InterruptedException {
        boolean never = request.headers().firstValue(NEVER_RETRIED).isPresent();
        HttpRequest keyed = prepared(request);
        boolean write = isWrite(keyed);

        for (int attempt = 0;; attempt++) {
            HttpResponse<T> response;
            try {
                response = delegate.send(keyed, handler);
            } catch (IOException failure) {
                if (attempt >= maxRetries || !retryableFailure(failure, write)) {
                    failure.addSuppressed(new HostNote(host));
                    throw failure;
                }
                sleeper.sleep(backoff(attempt));
                continue;
            }

            if (attempt >= maxRetries) {
                return response;
            }
            if (write && !never && response.statusCode() == 503) {
                response = readable(response);
            }
            if (never ? response.statusCode() != 429 : !retryable(response, write)) {
                return response;
            }

            Duration wait = delay(response, attempt);
            discard(response);
            sleeper.sleep(wait);
        }
    }

    /**
     * Whether a failure to get an answer may be retried. A read may always be; a write only when the request cannot have been
     * sent (the connection was never made), as a missed order is better than a duplicate one.
     */
    static boolean retryableFailure(IOException failure, boolean write) {
        if (failure instanceof SSLException) {
            return false;
        }
        if (!write) {
            return true;
        }
        return failure instanceof ConnectException || failure instanceof HttpConnectTimeoutException
            || failure.getCause() instanceof ConnectException || failure.getCause() instanceof UnresolvedAddressException;
    }

    /** A 503 whose body has been read into memory, so it can be looked at and still be returned. */
    @SuppressWarnings("unchecked")
    private static <T> HttpResponse<T> readable(HttpResponse<T> response) throws IOException {
        if (!(response.body() instanceof InputStream)) {
            return response;
        }
        byte[] bytes = ((InputStream) response.body()).readAllBytes();
        T body = (T) new ByteArrayInputStream(bytes);
        return new HttpResponse<T>() {
            @Override
            public int statusCode() {
                return response.statusCode();
            }

            @Override
            public HttpRequest request() {
                return response.request();
            }

            @Override
            public Optional<HttpResponse<T>> previousResponse() {
                return response.previousResponse();
            }

            @Override
            public HttpHeaders headers() {
                return response.headers();
            }

            @Override
            public T body() {
                return body;
            }

            @Override
            public Optional<SSLSession> sslSession() {
                return response.sslSession();
            }

            @Override
            public URI uri() {
                return response.uri();
            }

            @Override
            public Version version() {
                return response.version();
            }
        };
    }

    /** Not retried: a retry of an asynchronous call is the caller's to make (the SDK sends synchronously). */
    @Override
    public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler) {
        return delegate.sendAsync(prepared(request), handler);
    }

    @Override
    public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler, HttpResponse.PushPromiseHandler<T> pushPromiseHandler) {
        return delegate.sendAsync(prepared(request), handler, pushPromiseHandler);
    }

    /**
     * Whether an answer may be retried. A read: 429, 502, 503, 504. A write: only a 429, or a 503 that carries {@code Retry-After}
     * and does not say the outcome is unknown ({@code "outcome_unknown": true}) or the key kept ({@code Idempotency-Key-Kept: true}).
     */
    static boolean retryable(HttpResponse<?> response, boolean write) {
        int status = response.statusCode();
        if (status == 429) {
            return true;
        }
        if (!write) {
            return status == 502 || status == 503 || status == 504;
        }
        if (status != 503 || response.headers().firstValue("Retry-After").isEmpty()) {
            return false;
        }
        if (response.headers().firstValue("Idempotency-Key-Kept").map("true"::equalsIgnoreCase).orElse(false)) {
            return false;
        }
        if (response.body() instanceof ByteArrayInputStream) {
            ByteArrayInputStream stream = (ByteArrayInputStream) response.body();
            String text = new String(stream.readAllBytes(), StandardCharsets.UTF_8);
            stream.reset();
            return !text.replaceAll("\\s", "").contains("\"outcome_unknown\":true");
        }
        return true;
    }

    static boolean isWrite(HttpRequest request) {
        String method = request.method();
        return method.equals("POST") || method.equals("PUT") || method.equals("PATCH") || method.equals("DELETE");
    }

    /** How long to wait before the next attempt: what {@code Retry-After} says (at most 30 s), else 0.5 s doubling to 8 s, with jitter. */
    static Duration delay(HttpResponse<?> response, int attempt) {
        Duration asked = Errors.retryAfter(response.headers());
        if (asked != null) {
            return asked.compareTo(MAX_RETRY_AFTER) > 0 ? MAX_RETRY_AFTER : asked;
        }
        return backoff(attempt);
    }

    static Duration backoff(int attempt) {
        long millis = Math.min(BASE_DELAY.toMillis() << Math.min(attempt, 10), MAX_DELAY.toMillis());
        return Duration.ofMillis(millis / 2 + ThreadLocalRandom.current().nextLong(millis / 2 + 1));
    }

    private static void discard(HttpResponse<?> response) {
        if (response.body() instanceof InputStream) {
            try {
                ((InputStream) response.body()).close();
            } catch (IOException ignored) {
                // The answer is being dropped anyway.
            }
        }
    }

    /** The request with an {@code Idempotency-Key} when it is a write that has none, and without the header that marks it never to be retried. */
    static HttpRequest prepared(HttpRequest request) {
        boolean missingKey = isWrite(request) && request.headers().firstValue("Idempotency-Key").isEmpty();
        if (!missingKey && request.headers().firstValue(NEVER_RETRIED).isEmpty()) {
            return request;
        }

        HttpRequest.Builder copy = HttpRequest.newBuilder(request.uri())
            .method(request.method(), request.bodyPublisher().orElse(HttpRequest.BodyPublishers.noBody()))
            .expectContinue(request.expectContinue());
        request.headers().map().forEach((name, values) -> {
            if (!name.equalsIgnoreCase(NEVER_RETRIED)) {
                values.forEach(value -> copy.header(name, value));
            }
        });
        request.timeout().ifPresent(copy::timeout);
        request.version().ifPresent(copy::version);
        return missingKey ? copy.header("Idempotency-Key", UUID.randomUUID().toString()).build() : copy.build();
    }

    @Override
    public Optional<CookieHandler> cookieHandler() {
        return delegate.cookieHandler();
    }

    @Override
    public Optional<Duration> connectTimeout() {
        return delegate.connectTimeout();
    }

    @Override
    public Redirect followRedirects() {
        return delegate.followRedirects();
    }

    @Override
    public Optional<ProxySelector> proxy() {
        return delegate.proxy();
    }

    @Override
    public SSLContext sslContext() {
        return delegate.sslContext();
    }

    @Override
    public SSLParameters sslParameters() {
        return delegate.sslParameters();
    }

    @Override
    public Optional<Authenticator> authenticator() {
        return delegate.authenticator();
    }

    @Override
    public Version version() {
        return delegate.version();
    }

    @Override
    public Optional<Executor> executor() {
        return delegate.executor();
    }
}
