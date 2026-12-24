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
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ExecutionException;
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

    private static final ExecutorService READERS = Executors.newCachedThreadPool(task -> {
        Thread thread = new Thread(task, "traderspost-body");
        thread.setDaemon(true);
        return thread;
    });

    private static ScheduledExecutorService watchdog() {
        ScheduledThreadPoolExecutor executor = new ScheduledThreadPoolExecutor(1, task -> {
            Thread thread = new Thread(task, "traderspost-body-deadline");
            thread.setDaemon(true);
            return thread;
        });
        executor.setRemoveOnCancelPolicy(true);
        return executor;
    }

    /** The longest timeout that is taken: a longer one (an "infinite" one) is cut to this, so no sum of times overflows. */
    static final Duration MAX_TIMEOUT = Duration.ofDays(365);

    /** A stream session is a few hundred bytes: a larger answer is not one, and would be held in memory whole. */
    private static final int MAX_SESSION_BYTES = 1 << 20;

    private final HttpClient delegate;
    private final String host;
    private final String basePath;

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

    /** A 2xx answer whose body is not a JSON object (a page of a proxy, a body cut short): a write may have been applied. */
    static final class UnreadableAnswer extends IOException {
        private static final long serialVersionUID = 1L;
        private static final ObjectMapper JSON = new ObjectMapper();
        final int status;
        final transient HttpHeaders headers;

        /** The body as it came, null when it can hold a secret. */
        final String body;

        private UnreadableAnswer(int status, HttpHeaders headers, boolean write, byte[] kept) {
            super("The API answered " + status + (write ? " to a write" : "") + " with something that could not be read.");
            this.status = status;
            this.headers = headers;
            this.body = kept == null || kept.length == 0 ? null : new String(kept, StandardCharsets.UTF_8);
        }

        /** Refuses an answer whose body, read into memory by then, is not a JSON object; the body can be read again afterwards. */
        static void check(HttpResponse<?> response, boolean write, byte[] kept) throws IOException {
            if (!(response.body() instanceof ByteArrayInputStream)) {
                return;
            }
            ByteArrayInputStream body = (ByteArrayInputStream) response.body();
            boolean gzip = gzipped(response);
            boolean object;
            try {
                JsonNode tree = JSON.readTree(gzip ? new GZIPInputStream(body) : body);
                object = tree != null && tree.isObject();
            } catch (IOException unreadable) {
                object = false;
            }
            body.reset();
            if (!object) {
                throw new UnreadableAnswer(response.statusCode(), response.headers(), write, kept);
            }
        }
    }

    /**
     * Whether the delegate is the SDK's own client, which sends a request once. A client of the caller may repeat it, so how its last
     * attempt failed says nothing of the earlier ones.
     */
    private final boolean own;

    GuardedHttpClient(HttpClient delegate, URI baseUrl, boolean own) {
        this.delegate = delegate;
        this.own = own;
        this.host = baseUrl.getHost();
        this.basePath = baseUrl.getRawPath().replaceAll("/+$", "");
    }

    /** The body of an answer read into memory, decompressed, leaving it to be read again. */
    private static byte[] bytes(HttpResponse<?> response) throws IOException {
        if (!(response.body() instanceof ByteArrayInputStream)) {
            return new byte[0];
        }
        ByteArrayInputStream body = (ByteArrayInputStream) response.body();
        byte[] bytes;
        try {
            bytes = (gzipped(response) ? new GZIPInputStream(body) : body).readAllBytes();
        } catch (IOException notGzip) {
            bytes = new byte[0];
        }
        body.reset();
        return bytes;
    }

    /** What the answer to a rotation says about itself; the address itself is not kept. */
    static final class Rotation {
        /** Whether it is the answer of a write (not a dry run) that has no address. */
        final boolean withoutUrl;
        /** Whether it says the rotation was applied ({@code result.applied}), as the answer to a repeated key does. */
        final boolean applied;

        private Rotation(boolean withoutUrl, boolean applied) {
            this.withoutUrl = withoutUrl;
            this.applied = applied;
        }

        static Rotation of(byte[] body) {
            try {
                JsonNode answer = new ObjectMapper().readTree(body);
                JsonNode result = answer.path("result");
                JsonNode url = result.path("url");
                boolean written = answer.path("dry_run").isBoolean() && !answer.path("dry_run").asBoolean();
                boolean shaped = result.isObject() || result.isNull() || result.isMissingNode();
                return new Rotation(written && shaped && !(url.isTextual() && !url.asText().isEmpty()), result.path("applied").asBoolean(false));
            } catch (IOException notJson) {
                return new Rotation(false, false);
            }
        }
    }

    static Duration capped(Duration timeout) {
        return timeout != null && timeout.compareTo(MAX_TIMEOUT) > 0 ? MAX_TIMEOUT : timeout;
    }

    /** An empty id, "." or ".." would make the path another route: refused before anything is sent. */
    private void checkPath(URI uri) {
        String path = uri.getRawPath().substring(basePath.length());
        for (String segment : path.substring(1).split("/", -1)) {
            if (segment.isEmpty() || segment.equals(".") || segment.equals("..")) {
                throw new TradersPostInvalidArgumentException("An id in the path is empty, \".\" or \"..\": nothing was sent.");
            }
        }
    }

    @Override
    public <T> HttpResponse<T> send(HttpRequest request, HttpResponse.BodyHandler<T> handler) throws IOException, InterruptedException {
        checkPath(request.uri());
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
        // Before anything is on the wire: the JDK would fail the same way, but what it had sent by then is not known.
        if (Thread.interrupted()) {
            InterruptedException interrupted = new InterruptedException("The thread was interrupted before the call was sent.");
            interrupted.addSuppressed(new SendNote(true, false, key));
            throw interrupted;
        }
        long started = System.nanoTime();
        boolean answered = false;
        HttpResponse<T> response;
        try {
            response = delegate.send(keyed, handler);
            answered = true;
            response = buffered(response, keyed, started);
        } catch (InterruptedException interrupted) {
            // The request may be on the wire already: a write that is applied has no known outcome.
            interrupted.addSuppressed(new SendNote(!write, changes, key));
            throw interrupted;
        } catch (IOException failure) {
            // A failure once the answer had started may come after the change was made, which only a read can ignore.
            failure.addSuppressed(new HostNote(host));
            boolean repeat = (own || !write) && repeatableFailure(failure, write, answered);
            boolean unknown = own ? outcomeUnknownFailure(failure, changes, answered) : changes;
            failure.addSuppressed(new SendNote(repeat, unknown, key));
            throw failure;
        } catch (RuntimeException | Error thrown) {
            // Whatever a client of the caller raises for a write, the write may have been applied. It is not chained: what it says is not known
            // to be safe to print.
            if (key != null && thrown instanceof RuntimeException && !(thrown instanceof CancellationException)) {
                TradersPostException failure = new TradersPostConnectionException(
                    "The HTTP client failed before the answer was read (" + thrown.getClass().getName() + "): the write may have been applied.", null);
                throw failure.outcomeUnknown(true).sent(key, null);
            }
            // Not the SDK's to replace (a cancellation, an Error): it goes on as it is, and says what a cut off write was sent with.
            if (key != null) {
                TradersPostException note = new TradersPostConnectionException("The call was cut off before its answer was read.", null);
                thrown.addSuppressed(note.outcomeUnknown(true).sent(key, null));
            }
            throw thrown;
        }
        if (response.statusCode() / 100 == 2) {
            boolean secret = SecretAnswers.holdsSecret(keyed);
            byte[] body = secret ? null : bytes(response);
            try {
                UnreadableAnswer.check(response, changes, body);
            } catch (UnreadableAnswer unreadable) {
                unreadable.addSuppressed(new SendNote(false, changes, key));
                onResponse(options, response, false, changes, key);
                throw unreadable;
            }
            CallContext.answered(response, body, secret && SecretAnswers.isRotation(keyed) ? Rotation.of(bytes(response)) : null);
            if (key != null) {
                CallContext.applied(key);
            }
        }
        // What the server says about the outcome counts on any status, and then the call is never advised to be repeated.
        boolean said = changes && response.statusCode() / 100 != 2
            && (keyKept(response) || saysOutcomeUnknown(response) || response.statusCode() >= 500 && unreadable(response));
        boolean repeatable = !said && repeatable(response, write, never);
        boolean unknown = said || changes && outcomeUnknown(response, write, never, repeatable);
        onResponse(options, response, repeatable, unknown, key);
        return marked(response, repeatable, unknown, key);
    }

    /**
     * Tells the caller's callback of the answer. What it throws goes on as it is. When the API refused the call, its error comes with it as
     * suppressed; after a write that was not refused, it says, as any failure that cuts a write off does, which key was sent and whether the
     * outcome is known. A write that was applied is unknown to a caller who never got its result.
     */
    // The scope is held only for its close(): nothing in the body refers to it.
    @SuppressWarnings("try")
    private static void onResponse(RequestOptions options, HttpResponse<?> response, boolean repeatable, boolean unknown, String key) {
        if (options == null || options.getOnResponse() == null) {
            return;
        }
        try (CallContext.Scope kept = CallContext.keep()) {
            options.getOnResponse().accept(new ResponseMetadata(response.statusCode(), response.headers()));
        } catch (RuntimeException | Error thrown) {
            if (response.statusCode() / 100 != 2) {
                String body = text(response);
                thrown.addSuppressed(Errors.from(response.statusCode(), response.headers(), body).retryable(repeatable).outcomeUnknown(unknown).sent(key, body));
            } else if (key != null) {
                String requestId = response.headers().firstValue("X-Request-Id").orElse(null);
                TradersPostException note = TradersPostConnectionException.afterAnswer("The response callback threw before the call returned.", requestId);
                thrown.addSuppressed(note.outcomeUnknown(true).sent(key, null));
            }
            throw thrown;
        }
    }

    /** The body as text, left to be read again; null when there is none or it cannot be read. */
    private static String text(HttpResponse<?> response) {
        if (!(response.body() instanceof ByteArrayInputStream)) {
            return null;
        }
        ByteArrayInputStream body = (ByteArrayInputStream) response.body();
        try {
            byte[] bytes = (gzipped(response) ? new GZIPInputStream(body) : body).readAllBytes();
            return bytes.length == 0 ? null : new String(bytes, StandardCharsets.UTF_8);
        } catch (IOException unreadable) {
            return null;
        } finally {
            body.reset();
        }
    }

    /** Whether the body is gzipped: the encodings are a list, read as the generated client reads it. */
    private static boolean gzipped(HttpResponse<?> response) {
        return response.headers().allValues("Content-Encoding").stream()
            .flatMap(value -> Arrays.stream(value.split(",")))
            .anyMatch(value -> value.trim().equalsIgnoreCase("gzip"));
    }

    /**
     * The body, read on another thread so that an interrupt of the caller's ends the wait: the response stream of JDK 11 swallows one and goes on
     * blocking. The stream is closed then, and the flag is set again.
     */
    private static byte[] read(InputStream stream, boolean session) throws IOException, InterruptedException {
        CompletableFuture<byte[]> read = new CompletableFuture<>();
        READERS.execute(() -> {
            try {
                read.complete(session ? stream.readNBytes(MAX_SESSION_BYTES + 1) : stream.readAllBytes());
            } catch (IOException | RuntimeException | Error failure) {
                read.completeExceptionally(failure);
            }
        });
        try {
            return read.get();
        } catch (InterruptedException interrupted) {
            try {
                stream.close();
            } catch (IOException ignored) {
                // The body is being abandoned anyway.
            }
            Thread.currentThread().interrupt();
            throw interrupted;
        } catch (ExecutionException failed) {
            Throwable cause = failed.getCause();
            if (cause instanceof IOException) {
                throw (IOException) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            throw (RuntimeException) cause;
        }
    }

    /**
     * The answer with its body read in full into memory, within the time that is left of the timeout of {@code request} (the whole answer, from
     * the start of the attempt, is allowed that long). A body that stalls past it is closed and is an {@link HttpTimeoutException};
     * one that breaks is the {@link IOException} it threw, as is a stream session over its cap. A body that is not a stream is left
     * as it is.
     */
    @SuppressWarnings("unchecked")
    private static <T> HttpResponse<T> buffered(HttpResponse<T> response, HttpRequest request, long started) throws IOException, InterruptedException {
        if (!(response.body() instanceof InputStream)) {
            return response;
        }

        InputStream stream = (InputStream) response.body();
        Duration timeout = request.timeout().orElse(null);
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
            boolean session = request.uri().getPath().endsWith("/v1/streaming/sessions");
            bytes = read(stream, session);
            if (session && bytes.length > MAX_SESSION_BYTES) {
                stream.close();
                throw new IOException("The answer is larger than " + MAX_SESSION_BYTES + " bytes.");
            }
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
    @SuppressWarnings("unchecked")
    private static <T> HttpResponse<T> marked(HttpResponse<T> response, boolean repeatable, boolean outcomeUnknown, String key) throws IOException {
        if (response.statusCode() / 100 == 2) {
            return response;
        }
        // Decompressed here: a body that cannot be is an empty one, and the status and the marks below still reach the caller.
        T plain = gzipped(response) && response.body() instanceof ByteArrayInputStream ? (T) new ByteArrayInputStream(bytes(response)) : response.body();
        Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        headers.putAll(response.headers().map());
        headers.put(REPEATABLE, Collections.singletonList(String.valueOf(repeatable)));
        headers.put(OUTCOME_UNKNOWN, Collections.singletonList(String.valueOf(outcomeUnknown)));
        if (key != null) {
            headers.put(KEY_SENT, Collections.singletonList(key));
        }
        if (plain != response.body()) {
            headers.remove("Content-Encoding");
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
                return plain;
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
     * ({@code Idempotency-Key-Kept: true}; the caller of this method refuses a repeat for that on any status). A write the API never repeats ({@code never}: an order or a position): only a 429.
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
        return !keyKept(response) && !saysOutcomeUnknown(response);
    }

    /**
     * Whether a body arrived encoded and cannot be read: it is not the gzip it says, it is in an encoding the SDK does not unpack, or what
     * it unpacks to is no JSON object. It may have said that the outcome is unknown.
     */
    private static boolean unreadable(HttpResponse<?> response) {
        boolean encoded = response.headers().allValues("Content-Encoding").stream()
            .flatMap(value -> Arrays.stream(value.split(",")))
            .anyMatch(value -> !value.trim().isEmpty() && !value.trim().equalsIgnoreCase("identity"));
        if (!encoded || !(response.body() instanceof ByteArrayInputStream)) {
            return false;
        }
        ByteArrayInputStream body = (ByteArrayInputStream) response.body();
        try {
            JsonNode tree = UnreadableAnswer.JSON.readTree((gzipped(response) ? new GZIPInputStream(body) : body).readAllBytes());
            return tree == null || !tree.isObject();
        } catch (IOException notReadable) {
            return true;
        } finally {
            body.reset();
        }
    }

    /** The server holds the key of a write it could not settle: the write may have been applied, whatever the status. */
    private static boolean keyKept(HttpResponse<?> response) {
        return response.headers().firstValue("Idempotency-Key-Kept").map("true"::equalsIgnoreCase).orElse(false);
    }

    /**
     * Whether the problem of the answer leaves the outcome unknown: it says {@code "outcome_unknown": true}, or it is the 409
     * {@code idempotency_in_progress} of a key in progress or kept, which does not say whether the first call was applied. The body is in
     * memory by then, and can be read again.
     */
    private static boolean saysOutcomeUnknown(HttpResponse<?> response) {
        if (response.statusCode() / 100 == 2) {
            return false;
        }
        // Every 409 the API documents has a code: one without a readable one may be the key in progress.
        boolean conflict = response.statusCode() == 409;
        if (!(response.body() instanceof ByteArrayInputStream)) {
            return conflict;
        }
        ByteArrayInputStream body = (ByteArrayInputStream) response.body();
        boolean gzip = gzipped(response);
        try {
            JsonNode tree = UnreadableAnswer.JSON.readTree(gzip ? new GZIPInputStream(body) : body);
            if (tree != null && tree.path("outcome_unknown").asBoolean(false)) {
                return true;
            }
            String code = tree == null ? "" : tree.path("code").textValue();
            return conflict && (code == null || code.isEmpty() || code.equals("idempotency_in_progress"));
        } catch (IOException notJson) {
            return conflict;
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
        boolean missingKey = isWrite(request) && !isPreview(request) && request.headers().firstValue("Idempotency-Key").map(String::isBlank).orElse(true);
        if (!missingKey && request.headers().firstValue(NEVER_RETRIED).isEmpty()) {
            return request;
        }

        HttpRequest.Builder copy = HttpRequest.newBuilder(request.uri())
            .method(request.method(), request.bodyPublisher().orElse(HttpRequest.BodyPublishers.noBody()))
            .expectContinue(request.expectContinue());
        request.headers().map().forEach((name, values) -> {
            if (!name.equalsIgnoreCase(NEVER_RETRIED) && !(missingKey && name.equalsIgnoreCase("Idempotency-Key"))) {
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
