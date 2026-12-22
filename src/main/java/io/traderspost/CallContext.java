package io.traderspost;

/** The options of the call this thread is making: set around a call by {@link Errors}, read where the request is built and sent (the SDK sends synchronously). */
final class CallContext {
    private static final ThreadLocal<RequestOptions> CURRENT = new ThreadLocal<>();

    // The Idempotency-Key of the write the last call of this thread got a 2xx for, until the next call: what an answer that turns out
    // to be unreadable after the call returned was sent with.
    private static final ThreadLocal<String> APPLIED = new ThreadLocal<>();

    private CallContext() {
    }

    static RequestOptions current() {
        return CURRENT.get();
    }

    /** Makes {@code options} current until the returned scope is closed; the previous ones come back. */
    static Scope enter(RequestOptions options) {
        RequestOptions previous = CURRENT.get();
        APPLIED.remove();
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

    /** Notes that a write sent with {@code key} was answered with a 2xx. */
    static void applied(String key) {
        APPLIED.set(key);
    }

    /** The key of the write of the last call that was answered with a 2xx, or null (a read, a preview, a failure). */
    static String appliedKey() {
        return APPLIED.get();
    }

    interface Scope extends AutoCloseable {
        @Override
        void close();
    }
}
