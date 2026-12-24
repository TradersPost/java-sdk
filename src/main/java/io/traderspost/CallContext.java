package io.traderspost;

import java.net.http.HttpHeaders;
import java.net.http.HttpResponse;
import java.lang.ref.SoftReference;
import java.nio.charset.StandardCharsets;

/** The options of the call this thread is making: set around a call by {@link Errors}, read where the request is built and sent (the SDK sends synchronously). */
final class CallContext {
    private static final ThreadLocal<RequestOptions> CURRENT = new ThreadLocal<>();

    // The Idempotency-Key of the write the last call of this thread got a 2xx for, until the next call: what an answer that turns out
    // to be unreadable after the call returned was sent with.
    private static final ThreadLocal<String> APPLIED = new ThreadLocal<>();

    // The 2xx the last call of this thread got, until the next call.
    private static final ThreadLocal<Answer> ANSWER = new ThreadLocal<>();

    private CallContext() {
    }

    static RequestOptions current() {
        return CURRENT.get();
    }

    /** Makes {@code options} current until the returned scope is closed; the previous ones come back. */
    static Scope enter(RequestOptions options) {
        RequestOptions previous = CURRENT.get();
        APPLIED.remove();
        ANSWER.remove();
        if (options == null) {
            CURRENT.remove();
        } else {
            CURRENT.set(options);
        }
        return () -> {
            if (previous == null) {
                CURRENT.remove();
            } else {
                CURRENT.set(previous);
            }
        };
    }

    /** Notes the 2xx that answered the call, with its body as text unless it holds a secret. */
    static void answered(HttpResponse<?> response, byte[] body, GuardedHttpClient.Rotation rotation) {
        // Not the response, and the body only softly: it would be held until the next call of the thread.
        ANSWER.set(new Answer(response.statusCode(), response.headers(), body, rotation));
    }

    /** The 2xx that answered the last call, or null. */
    static Answer answer() {
        return ANSWER.get();
    }

    /** Notes that a write sent with {@code key} was answered with a 2xx. */
    static void applied(String key) {
        APPLIED.set(key);
    }

    /** The key of the write of the last call that was answered with a 2xx, or null (a read, a preview, a failure). */
    static String appliedKey() {
        return APPLIED.get();
    }

    /** The status and the headers of an answer. */
    static final class Answer {
        final int status;
        final HttpHeaders headers;
        private final boolean secret;
        private final SoftReference<byte[]> body;
        /** What the answer to a rotation says, null for any other. */
        final GuardedHttpClient.Rotation rotation;

        private Answer(int status, HttpHeaders headers, byte[] body, GuardedHttpClient.Rotation rotation) {
            this.rotation = rotation;
            this.status = status;
            this.headers = headers;
            this.secret = body == null;
            this.body = new SoftReference<>(body);
        }

        /** Whether the body was left out because it can hold a secret. */
        boolean isSecret() {
            return secret;
        }

        /** The body as it came, or null when it is secret, empty or gone. */
        String body() {
            byte[] bytes = body.get();
            return bytes == null || bytes.length == 0 ? null : new String(bytes, StandardCharsets.UTF_8);
        }
    }

    /**
     * Keeps what this thread knows of the call it is making until the returned scope is closed: for the caller's code that runs in the middle
     * of a call, which may make calls of its own.
     */
    static Scope keep() {
        String applied = APPLIED.get();
        Answer answer = ANSWER.get();
        return () -> {
            APPLIED.set(applied);
            ANSWER.set(answer);
        };
    }

    interface Scope extends AutoCloseable {
        @Override
        void close();
    }
}
