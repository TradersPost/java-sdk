package io.traderspost;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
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
import java.net.http.HttpTimeoutException;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.channels.UnresolvedAddressException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.ScheduledThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.zip.GZIPInputStream;
import javax.net.ssl.SSLContext;
import javax.net.ssl.SSLException;
import javax.net.ssl.SSLHandshakeException;
import javax.net.ssl.SSLPeerUnverifiedException;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSession;

/**
 * The HTTP client every call goes through. It never retries: the caller decides what to do about a failure. It gives a write an
 * {@code Idempotency-Key} unless the caller set one, holds the whole answer to the timeout of the request, and notes on every
 * failure what the caller needs to decide.
 *
 * <p>The timeout of the request covers the whole answer, headers and body: the body is read here, inside the attempt and under
 * the deadline that is left, so a body that stalls is a timeout (and a body that breaks a connection failure), and the generated
 * code only ever sees a body that is in memory.
 *
 * <p>{@link #repeatable(HttpResponse, boolean, boolean)} and {@link #repeatableFailure(IOException, boolean, boolean)} are the
 * one place that says whether sending the same call again (with the same {@code Idempotency-Key} for a write) is safe: nothing
 * can have been applied, or it is a read. It is recorded on the answer or the failure and is what
 * {@link TradersPostException#isRetryable()} reports, as advice only.
 */
final class GuardedHttpClient extends HttpClient {
    /** Marks an answer that is not a success with whether repeating the call is safe; read by {@link Errors} and never shown. */
    static final String REPEATABLE = "X-TradersPost-Repeatable";

    /** Marks an answer that is not a success with the {@code Idempotency-Key} the call was sent with; read by {@link Errors} and never shown. */
    static final String KEY_SENT = "X-TradersPost-Key-Sent";

    /** The mark of an error answer: whether the write may have been applied. */
    static final String OUTCOME_UNKNOWN = "X-TradersPost-Outcome-Unknown";

    /**
     * Ends reads that outlast their deadline: closing the stream wakes the thread that waits in it. A deadline that was not needed is
     * cancelled and leaves the queue at once; otherwise every call would keep its task for the whole timeout (30 s by default).
     */
    private static final ScheduledExecutorService WATCHDOG = watchdog();

    private static ScheduledExecutorService watchdog() {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, "traderspost-body-deadline");
            thread.setDaemon(true);
            return thread;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    private final HttpClient delegate;
    private final String host;

    /** The header the facade sets on the few operations the API never repeats (a close, a modify, an order), for which only a 429 is advised to be repeated; it is not sent. */
    static final String NEVER_RETRIED = "X-TradersPost-Never-Retried";

    /** Says which host a failure was for: added to the failure as a suppressed note, as the failure keeps its own type. */
    static final class HostNote extends RuntimeException {
        private static final long serialVersionUID = 1L;

        HostNote(String host) {
            super(host, null, false, false);
        }
    }

    /**
     * Says whether repeating the call that failed is safe, and which {@code Idempotency-Key} it was sent with (null for a read):
     * added to the failure as a suppressed note, as the failure keeps its own type.
     */
    static final class SendNote extends RuntimeException {
        private static final long serialVersionUID = 1L;
        final boolean repeatable;
        final boolean outcomeUnknown;
        final String idempotencyKey;

        SendNote(boolean repeatable, boolean outcomeUnknown, String idempotencyKey) {
            super(String.valueOf(repeatable), null, false, false);
            this.repeatable = repeatable;
            this.outcomeUnknown = outcomeUnknown;
            this.idempotencyKey = idempotencyKey;
        }
    }

    /** A 2xx answer to a write whose body is not a JSON object (a page of a proxy, a body cut short): the write may have been applied. */
    static final class UnreadableAnswer extends IOException {
        private static final long serialVersionUID = 1L;
        private static final ObjectMapper JSON = new ObjectMapper();
        final int status;
        final transient HttpHeaders headers;

        private UnreadableAnswer(int status, HttpHeaders headers) {
            super("The API answered " + status + " to a write with something that could not be read.");
            this.status = status;
            this.headers = headers;
        }

        /** Refuses an answer whose body, read into memory by then, is not a JSON object; the body can be read again afterwards. */
        static void check(HttpResponse<?> response) throws IOException {
            if (!(response.body() instanceof ByteArrayInputStream)) {
                return;
            }
            ByteArrayInputStream body = (ByteArrayInputStream) response.body();
            boolean gzip = response.headers().firstValue("Content-Encoding").map("gzip"::equalsIgnoreCase).orElse(false);
            boolean object;
            try {
                JsonNode tree = JSON.readTree(gzip ? new GZIPInputStream(body) : body);
                object = tree != null && tree.isObject();
            } catch (IOException unreadable) {
                object = false;
            }
            body.reset();
            if (!object) {
                throw new UnreadableAnswer(response.statusCode(), response.headers());
            }
        }
    }

    GuardedHttpClient(HttpClient delegate, String host) {
        this.delegate = delegate;
        this.host = host;
    }

    @Override
    public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler) throws IOException, InterruptedException {
        boolean never = request.headers().firstValue(NEVER_RETRIED).isPresent();
        HttpRequest keyed = prepared(request);
        boolean write = isWrite(keyed);
        // A preview changes nothing: it has no key, and its outcome is never unknown.
        boolean changes = write && !isPreview(keyed);
        String key = changes ? keyed.headers().firstValue("Idempotency-Key").orElse(null) : null;

        RequestOptions options = CallContext.current();
        if (options != null && options.getIdempotencyKey() != null) {
            if (!write) {
                throw new TradersPostInvalidArgumentException("An idempotency key is for a write (POST, PUT, PATCH, DELETE); this call is a read.");
            }
            if (isPreview(keyed)) {
                throw new TradersPostInvalidArgumentException("A preview changes nothing, so it takes no idempotency key.");
            }
        }
        long started = System.nanoTime();
        boolean answered = false;
        HttpResponse<T> response;
        try {
            response = delegate.send(keyed, handler);
            answered = true;
            response = buffered(response, keyed.timeout().orElse(null), started);
        } catch (InterruptedException interrupted) {
            // The request may be on the wire already: a write that is applied has no known outcome.
            interrupted.addSuppressed(new SendNote(!write, changes, key));
            throw interrupted;
        } catch (IOException failure) {
            // A failure once the answer had started may come after the change was made, which only a read can ignore.
            failure.addSuppressed(new HostNote(host));
            failure.addSuppressed(new SendNote(repeatableFailure(failure, write, answered), outcomeUnknownFailure(failure, changes, answered), key));
            throw failure;
        } catch (RuntimeException | Error thrown) {
            // Not the SDK's to replace (a cancellation, an Error): it goes on as it is, and says what a cut off write was sent with.
            if (key != null) {
                TradersPostException note = new TradersPostConnectionException("The call was cut off before its answer was read.", null);
                thrown.addSuppressed(note.outcomeUnknown(true).sent(key, null));
            }
            throw thrown;
        }
        if (options != null && options.getOnResponse() != null) {
            options.getOnResponse().accept(new ResponseMetadata(response.statusCode(), response.headers()));
        }
        if (key != null && response.statusCode() / 100 == 2) {
            try {
                UnreadableAnswer.check(response);
            } catch (UnreadableAnswer unreadable) {
                unreadable.addSuppressed(new SendNote(false, true, key));
                throw unreadable;
            }
            CallContext.applied(key);
        }
        // What the server says about the outcome counts on any status, and then the call is never advised to be repeated.
        boolean said = changes && saysOutcomeUnknown(response);
        boolean repeatable = !said && repeatable(response, write, never);
        return marked(response, repeatable, said || changes && outcomeUnknown(response, write, never, repeatable), key);
    }

    /**
     * The answer with its body read in full into memory, within the time that is left of {@code timeout} (the whole answer, from
     * the start of the attempt, is allowed that long). A body that stalls past it is closed and is an {@link HttpTimeoutException};
     * one that breaks is the {@link IOException} it threw. A body that is not a stream is left as it is.
     */
    @SuppressWarnings("unchecked")
    private static <T> HttpResponse<T> buffered(HttpResponse<T> response, Duration timeout, long started) throws IOException {
        if (!(response.body() instanceof InputStream)) {
            return response;
        }

        InputStream stream = (InputStream) response.body();
        AtomicBoolean expired = new AtomicBoolean();
        ScheduledFuture<?> deadline = null;
        if (timeout != null) {
            long left = timeout.toNanos() - (System.nanoTime() - started);
            deadline = WATCHDOG.schedule(() -> {
                expired.set(true);
                try {
                    stream.close();
                } catch (IOException ignored) {
                    // The body is being abandoned anyway.
                }
            }, Math.max(left, 0), TimeUnit.NANOSECONDS);
        }

        byte[] bytes;
        try {
            bytes = stream.readAllBytes();
        } catch (IOException failure) {
            if (expired.get()) {
                throw timedOut(timeout, failure);
            }
            throw failure;
        } finally {
            if (deadline != null) {
                deadline.cancel(false);
            }
        }
        if (expired.get()) {
            // The stream was closed under the read, which then ended early without an error.
            throw timedOut(timeout, null);
        }
        try {
            stream.close();
        } catch (IOException ignored) {
            // Everything was read.
        }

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

    private static HttpTimeoutException timedOut(Duration timeout, IOException cause) {
        HttpTimeoutException timedOut = new HttpTimeoutException("The answer did not arrive in full within " + timeout.toMillis() + " ms.");
        if (cause != null) {
            timedOut.initCause(cause);
        }
        return timedOut;
    }

    /** A failure answer with the header that says whether the call may be repeated; a success is returned as it is. */
    private static <T> HttpResponse<T> marked(HttpResponse<T> response, boolean repeatable, boolean outcomeUnknown, String key) {
        if (response.statusCode() / 100 == 2) {
            return response;
        }
        Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        headers.putAll(response.headers().map());
        headers.put(REPEATABLE, Collections.singletonList(String.valueOf(repeatable)));
        headers.put(OUTCOME_UNKNOWN, Collections.singletonList(String.valueOf(outcomeUnknown)));
        if (key != null) {
            headers.put(KEY_SENT, Collections.singletonList(key));
        }
        HttpHeaders marked = HttpHeaders.of(headers, (name, value) -> true);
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
                return marked;
            }

            @Override
            public T body() {
                return response.body();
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

    /**
     * Whether a failure to get the whole answer may be repeated: a read always (but a TLS failure), a write only when the request
     * cannot have been sent (the connection was never made), never once the answer had started ({@code afterAnswer}: its body
     * stalled or broke), as a missed order is better than a duplicate one.
     */
    static boolean repeatableFailure(IOException failure, boolean write, boolean afterAnswer) {
        if (isTls(failure)) {
            return false;
        }
        if (!write) {
            return true;
        }
        return !afterAnswer && (failure instanceof ConnectException || failure instanceof HttpConnectTimeoutException
            || failure.getCause() instanceof ConnectException || failure.getCause() instanceof UnresolvedAddressException);
    }

    /** Whether the failure is of the TLS handshake (a certificate that is not trusted), before which nothing was written. */
    private static boolean isHandshake(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof SSLHandshakeException || cause instanceof SSLPeerUnverifiedException) {
                return true;
            }
        }
        return false;
    }

    /** Whether the failure is a TLS one, which some JDKs wrap in a plain {@code IOException}: a certificate that is not trusted is not a failure to repeat. */
    private static boolean isTls(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause() == cause ? null : cause.getCause()) {
            if (cause instanceof SSLException) {
                return true;
            }
        }
        return false;
    }

    /**
     * Whether a write that failed to get the whole answer may have been applied: any write that is not {@linkplain #repeatableFailure
     * repeatable} (the connection was made, or the answer had started), but a failed TLS handshake, which is before anything was
     * sent. Any other TLS failure can come while the answer is awaited. Never a read.
     */
    static boolean outcomeUnknownFailure(IOException failure, boolean write, boolean afterAnswer) {
        return write && !(!afterAnswer && isHandshake(failure)) && !repeatableFailure(failure, write, afterAnswer);
    }

    /**
     * Whether a write that was answered with an error may have been applied: a 408, or a 502, 503 or 504 that
     * {@linkplain #repeatable repeatable} does not clear (a bare one, or a 503 that says so). Never a read, never another 4xx, and
     * never together with {@code repeatable}.
     */
    static boolean outcomeUnknown(HttpResponse<?> response, boolean write, boolean never, boolean repeatable) {
        int status = response.statusCode();
        if (write && never) {
            // An order or position write: any 5xx and a 408 may have reached the broker, whatever Retry-After or the body says.
            return status >= 500 || status == 408;
        }
        return write && !repeatable && (status == 408 || status == 502 || status == 503 || status == 504);
    }

    /** Sent as it is: the SDK sends synchronously. */
    @Override
    public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler) {
        return delegate.sendAsync(prepared(request), handler);
    }

    @Override
    public <T> CompletableFuture<HttpResponse<T>> sendAsync(HttpRequest request, HttpResponse.BodyHandler<T> handler, HttpResponse.PushPromiseHandler<T> pushPromiseHandler) {
        return delegate.sendAsync(prepared(request), handler, pushPromiseHandler);
    }

    /**
     * Whether the same call may be sent again after this answer: the one rule of
     * {@link TradersPostException#isRetryable()}. A read: 429, 502, 503, 504. A write: only a 429, or a 503 that carries
     * {@code Retry-After} and does not say the outcome is unknown ({@code "outcome_unknown": true}) or the key kept
     * ({@code Idempotency-Key-Kept: true}). A write the API never repeats ({@code never}: an order or a position): only a 429.
     * The body of the answer is read in memory by then.
     */
    static boolean repeatable(HttpResponse<?> response, boolean write, boolean never) {
        int status = response.statusCode();
        if (status == 429) {
            return true;
        }
        if (never) {
            return false;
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
        return !saysOutcomeUnknown(response);
    }

    /**
     * Whether the problem of the answer leaves the outcome unknown: it says {@code "outcome_unknown": true}, or it is the 409
     * {@code idempotency_in_progress} of a key in progress or kept, which does not say whether the first call was applied. The body is in
     * memory by then, and can be read again.
     */
    private static boolean saysOutcomeUnknown(HttpResponse<?> response) {
        if (response.statusCode() / 100 == 2 || !(response.body() instanceof ByteArrayInputStream)) {
            return false;
        }
        ByteArrayInputStream body = (ByteArrayInputStream) response.body();
        boolean gzip = response.headers().firstValue("Content-Encoding").map("gzip"::equalsIgnoreCase).orElse(false);
        try {
            JsonNode tree = UnreadableAnswer.JSON.readTree(gzip ? new GZIPInputStream(body) : body);
            return tree != null && (tree.path("outcome_unknown").asBoolean(false)
                || response.statusCode() == 409 && "idempotency_in_progress".equals(tree.path("code").asText()));
        } catch (IOException notJson) {
            return false;
        } finally {
            body.reset();
        }
    }

    static boolean isWrite(HttpRequest request) {
        String method = request.method();
        return method.equals("POST") || method.equals("PUT") || method.equals("PATCH") || method.equals("DELETE");
    }

    /** Whether the request is a dry run (a preview): it changes nothing, so it carries no {@code Idempotency-Key}. */
    static boolean isPreview(HttpRequest request) {
        String query = request.uri().getRawQuery();
        return query != null && ("&" + query + "&").contains("&dry_run=true&");
    }

    /** The request with an {@code Idempotency-Key} when it is a write (not a preview) that has none, and without the header that marks it never to be repeated. */
    static HttpRequest prepared(HttpRequest request) {
        boolean missingKey = isWrite(request) && !isPreview(request) && request.headers().firstValue("Idempotency-Key").isEmpty();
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
