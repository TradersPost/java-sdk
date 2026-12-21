package io.traderspost.stream;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.TimeUnit;

/**
 * The time of a stream: what it reads to decide a ping is due or a session is about to end, and how it waits. The default is the
 * system clock. A test passes its own to run a stream without waiting for real time.
 */
public interface StreamClock {
    /**
     * The time now.
     *
     * @return the time
     */
    Instant now();

    /**
     * Takes the next item of the queue, waiting at most this long. Every wait of a stream (for a message, for the next ping, for a back-off)
     * is one of these, so interrupting the stream's thread, or putting something in the queue, ends the wait at once.
     *
     * @param queue the queue
     * @param max the longest wait
     * @param <T> the type of the items
     * @return the item, or null when the time passed
     * @throws InterruptedException when the thread is interrupted
     */
    <T> T poll(BlockingQueue<T> queue, Duration max) throws InterruptedException;

    /**
     * The system clock.
     *
     * @return the clock
     */
    static StreamClock system() {
        return new StreamClock() {
            @Override
            public Instant now() {
                return Instant.now();
            }

            @Override
            public <T> T poll(BlockingQueue<T> queue, Duration max) throws InterruptedException {
                return queue.poll(Math.max(0, max.toNanos()), TimeUnit.NANOSECONDS);
            }
        };
    }
}
