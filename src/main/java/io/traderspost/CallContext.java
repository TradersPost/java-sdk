package io.traderspost;

/** The options of the call this thread is making: set around a call by {@link Errors}, read where the request is built and sent (the SDK sends synchronously). */
final class CallContext {
    private static final ThreadLocal<RequestOptions> CURRENT = new ThreadLocal<>();

    private CallContext() {
    }

    static RequestOptions current() {
        return CURRENT.get();
    }

    /** Makes {@code options} current until the returned scope is closed; the previous ones come back. */
    static Scope enter(RequestOptions options) {
        RequestOptions previous = CURRENT.get();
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

    interface Scope extends AutoCloseable {
        @Override
        void close();
    }
}
