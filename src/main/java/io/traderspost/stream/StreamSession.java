package io.traderspost.stream;

import java.time.Duration;
import java.util.Set;
import java.util.EnumSet;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.concurrent.Flow;
import java.util.concurrent.LinkedBlockingDeque;
import java.util.concurrent.SubmissionPublisher;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

/**
 * A running stream: one socket on each endpoint you subscribed to, kept open for as long as you hold it. Read the events in a loop,
 * and close it when you are done:
 *
 * <pre>{@code
 * try (StreamSession stream = client.stream().quotes("AAPL").ordersAndPositions().open()) {
 *     for (StreamEvent event : stream) {
 *         // quotes, orders, positions, snapshots, statuses; and Reconnecting and Ended, which the client makes
 *     }
 * }
 * }</pre>
 *
 * <p>What the client does for you, per socket: opens a new session for every connection (a ticket works once), waits for
 * {@code hello}, subscribes (again after every reconnect), pings every 20 seconds and reconnects after 60 seconds of silence, renews
 * the session before it ends without dropping the stream, and reconnects with a back-off (at least the base, 1 s, whatever the server asks)
 * that honours {@code goodbye} and {@code Retry-After}; the market and trading endpoints share the session a reconnect opens.
 *
 * <p>{@code 4410} (idle) reconnects an endpoint that has a subscription; one with none ends with a {@link StreamEvent.Ended}, until
 * {@link #subscribe(StreamSubscription)} opens it again. The iteration ends when every endpoint has ended or the stream is closed, and
 * an ended stream takes no more subscriptions.
 *
 * <p>Everything else that reconnecting cannot fix ends the whole stream: {@code 4403} (access removed), {@code 4400} (the server
 * refused a message of the client), {@code 4409} (a newer connection replaced this one) unless you asked to reconnect, a session or a
 * handshake refused with a 4xx other than {@code 408} and {@code 429} (a {@code 401} on the handshake is tried once more with a new
 * session), a session with no endpoint for what you subscribed to (one that only {@link #subscribe(StreamSubscription)} asked
 * for, while something else is subscribed, ends alone instead, with its {@code Ended}), and a refused
 * subscription when no other one is accepted or waiting for its answer (while one is, the refusal is only an
 * {@link StreamEvent.ErrorMessage}). After the events that came before it, the {@code Ended} of
 * that endpoint included, the iteration, {@link #next()} and {@link #poll(Duration)} throw, once, and the {@link #publisher()} hands
 * the error to {@code onError}: the API's own exception for a refused session, such as
 * {@code TradersPostAuthenticationException}, and a {@link io.traderspost.TradersPostStreamException} otherwise.
 *
 * <p>The events wait in a bounded queue; {@link Overflow} says what happens when it is full. The iterator, {@link #next()},
 * {@link #poll(Duration)} and {@link #publisher()} all read that one queue: use one of them. The threads are daemon threads, and
 * {@link #close()} ends them all, more than once if you like.
 */
public final class StreamSession implements AutoCloseable, Iterable<StreamEvent> {
    private static final StreamEvent END = new StreamEvent(StreamEndpoint.MARKET, StreamMessageType.ENDED, null, null) { };

    private final StreamConfig config;
    private final LinkedBlockingDeque<StreamEvent> queue;
    private final Map<StreamEndpoint, Link> links = new EnumMap<>(StreamEndpoint.class);
    // The endpoints of the builder: a session without one of them ends the stream.
    private final Set<StreamEndpoint> built = EnumSet.noneOf(StreamEndpoint.class);
    private final List<Thread> threads = new ArrayList<>();
    private static final Duration SUBSCRIBER_GRACE = Duration.ofSeconds(5);
    private final AtomicBoolean closing = new AtomicBoolean();
    private final AtomicInteger running = new AtomicInteger();
    /** What the reader is thrown at the end of the queue; taken by the first that reaches it. */
    private final AtomicReference<RuntimeException> failure = new AtomicReference<>();
    private volatile boolean failed;
    /** Some connection, of either endpoint, has said hello: the client has made its calls, so one that fails now is made again. */
    volatile boolean greeted;
    private final AtomicLong dropped = new AtomicLong();
    private Flow.Publisher<StreamEvent> publisher;
    private boolean started;
    /** Every endpoint has ended: the end is queued and nothing can be added. */
    private boolean ended;
    /** An endpoint is about to end the stream: nothing can be added, though its socket may still be closing. */
    private boolean ending;

    StreamSession(StreamConfig config, List<StreamSubscription> subscriptions) {
        this.config = config;
        this.queue = new LinkedBlockingDeque<>((int) Math.min(Integer.MAX_VALUE, config.queueCapacity + 8L));
        for (StreamSubscription subscription : subscriptions) {
            link(subscription.getEndpoint()).add(subscription);
            built.add(subscription.getEndpoint());
        }
    }

    private synchronized Link link(StreamEndpoint endpoint) {
        Link link = links.get(endpoint);
        if (link == null) {
            link = new Link(this, endpoint, config);
            links.put(endpoint, link);
            running.incrementAndGet();
            Thread thread = new Thread(link, "traderspost-stream-" + endpoint.getName());
            thread.setDaemon(true);
            threads.add(thread);
            if (started) {
                thread.start();
            }
        }
        return link;
    }

    /**
     * Adds a subscription to the running stream. It is sent at once when the socket of its endpoint is ready, otherwise after the
     * {@code hello}, and again after every reconnect. The endpoint of it is opened if it was not.
     *
     * @param subscription what to ask for
     * @throws IllegalStateException when the stream was closed, is ending with an error, or every endpoint has ended
     */
    public synchronized void subscribe(StreamSubscription subscription) {
        if (isClosing() || ending || ended) {
            throw new IllegalStateException("The stream is closed.");
        }
        link(subscription.getEndpoint()).add(subscription);
    }

    /**
     * Ends an endpoint the server closed as idle, unless a subscription is still to be served: the next
     * {@link #subscribe(StreamSubscription)} then opens a new one.
     */
    synchronized boolean retire(Link link) {
        if (link.isLive()) {
            return false;
        }
        links.remove(link.endpoint(), link);
        return true;
    }

    /**
     * Ends an endpoint the session has no address for without ending the stream: one that only {@link #subscribe(StreamSubscription)}
     * asked for, while another endpoint still has a subscription. Its subscriptions go with it.
     */
    synchronized boolean drop(Link link) {
        if (built.contains(link.endpoint()) || links.values().stream().noneMatch(other -> other != link && other.isLive())) {
            return false;
        }
        links.remove(link.endpoint(), link);
        return true;
    }

    /**
     * Stops a subscription of this stream: it is no longer restored after a reconnect, and the server is told to stop sending what it
     * covers (the {@code unsubscribe} command). Pass the same object you gave to {@link #subscribe(StreamSubscription)} or to the
     * builder's {@code subscribe}; {@link #getSubscriptions()} lists the ones the stream holds, those of {@code quotes(...)} and
     * {@code ordersAndPositions()} included. It may be called from any thread. When the subscription was sent but the server has not
     * answered yet, it is stopped when the answer comes. Frames already on their way may still arrive after this returns, and when
     * the last subscription of an endpoint is gone the server may close that socket as idle ({@code 4410}, an {@code Ended} event).
     *
     * @param subscription the subscription to stop
     * @return true when the stream held it, false when it did not (or it was already stopped)
     */
    public boolean unsubscribe(StreamSubscription subscription) {
        Link link;
        synchronized (this) {
            link = links.get(subscription.getEndpoint());
        }
        return link != null && link.remove(subscription);
    }

    /**
     * The subscriptions the stream holds: those of the builder and those added with {@link #subscribe(StreamSubscription)}, less those
     * stopped with {@link #unsubscribe(StreamSubscription)}.
     *
     * @return a copy of the list
     */
    public List<StreamSubscription> getSubscriptions() {
        List<StreamSubscription> all = new ArrayList<>();
        synchronized (this) {
            for (Link link : links.values()) {
                all.addAll(link.subscriptions());
            }
        }
        return all;
    }

    /**
     * The next event, waiting for it.
     *
     * @return the event, or null when the stream is over (closed, or every endpoint ended) and everything was read
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.traderspost.TradersPostException when the stream ended with an error, after the events before it
     */
    public StreamEvent next() throws InterruptedException {
        StreamEvent event = queue.takeFirst();
        return finish(event);
    }

    /**
     * The next event, waiting at most this long.
     *
     * @param timeout how long to wait
     * @return the event, or null when none came in time (check {@link #isOver()} to tell that from the end)
     * @throws InterruptedException when the calling thread is interrupted
     * @throws io.traderspost.TradersPostException when the stream ended with an error, after the events before it
     */
    public StreamEvent poll(Duration timeout) throws InterruptedException {
        StreamEvent event = queue.pollFirst(StreamConfig.capped(timeout).toNanos(), TimeUnit.NANOSECONDS);
        return event == null ? null : finish(event);
    }

    private StreamEvent finish(StreamEvent event) {
        if (event == END) {
            queue.offerFirst(END);
            RuntimeException raised = failure.getAndSet(null);
            if (raised != null) {
                throw raised;
            }
            return null;
        }
        return event;
    }

    /**
     * Whether the stream is over and everything was read: it was closed or every endpoint ended.
     *
     * @return true when {@link #next()} will answer null
     */
    public boolean isOver() {
        return queue.peekFirst() == END;
    }

    /**
     * An iterator over the events, which ends when the stream does. If the thread is interrupted while it waits, the iteration ends
     * and the interrupt flag stays set.
     *
     * @return the iterator
     */
    @Override
    public Iterator<StreamEvent> iterator() {
        return new Iterator<StreamEvent>() {
            private StreamEvent ahead;
            private boolean done;

            @Override
            public boolean hasNext() {
                if (ahead == null && !done) {
                    try {
                        ahead = StreamSession.this.next();
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                    }
                    done = ahead == null;
                }
                return ahead != null;
            }

            @Override
            public StreamEvent next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                StreamEvent event = ahead;
                ahead = null;
                return event;
            }
        };
    }

    /**
     * The events as a {@link Flow.Publisher}: the first subscriber starts a thread that reads the queue and submits to the subscribers,
     * so nothing is read before there is someone to give it to (a slow subscriber slows it, and the {@link Overflow} policy applies
     * behind it). Do not mix it with the iterator.
     *
     * @return the publisher
     */
    public synchronized Flow.Publisher<StreamEvent> publisher() {
        if (publisher == null) {
            SubmissionPublisher<StreamEvent> submissions = new SubmissionPublisher<>();
            AtomicBoolean reading = new AtomicBoolean();
            publisher = subscriber -> {
                submissions.subscribe(subscriber);
                if (reading.compareAndSet(false, true)) {
                    pump(submissions);
                }
            };
        }
        return publisher;
    }

    private void pump(SubmissionPublisher<StreamEvent> submissions) {
        Thread pump = new Thread(() -> {
            try {
                StreamEvent event;
                while ((event = next()) != null && room(submissions)) {
                    submissions.submit(event);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
            } catch (RuntimeException error) {
                submissions.closeExceptionally(error);
            } finally {
                submissions.close();
            }
        }, "traderspost-stream-publisher");
        pump.setDaemon(true);
        pump.start();
    }

    /**
     * Waits until every subscriber has room, so that {@code submit} never blocks: that wait cannot be interrupted. False when the stream
     * was closed and a subscriber still asked for nothing for five seconds: the rest is left unsubmitted.
     */
    private boolean room(SubmissionPublisher<StreamEvent> submissions) throws InterruptedException {
        long closedAt = 0;
        while (submissions.estimateMaximumLag() >= submissions.getMaxBufferCapacity()) {
            if (isClosed()) {
                closedAt = closedAt == 0 ? System.nanoTime() : closedAt;
                if (System.nanoTime() - closedAt > SUBSCRIBER_GRACE.toNanos()) {
                    return false;
                }
            }
            Thread.sleep(10);
        }
        return true;
    }

    /**
     * How many quotes were dropped under {@link Overflow#DROP_OLDEST}.
     *
     * @return the count
     */
    public long getDroppedEvents() {
        return dropped.get();
    }

    /**
     * Whether {@link #close()} was called.
     *
     * @return true when closed
     */
    public boolean isClosed() {
        return closing.get();
    }

    /**
     * Closes the stream: each socket gets a normal close (and an abort after a few seconds if the server does not answer), the
     * waiting back-offs end, the threads stop, and the iteration ends once what is queued was read. It may be called again and from
     * any thread.
     */
    @Override
    public void close() {
        if (!closing.compareAndSet(false, true)) {
            return;
        }
        List<Thread> toJoin;
        synchronized (this) {
            for (Link link : links.values()) {
                link.wake();
                link.interruptOpening();
            }
            toJoin = new ArrayList<>(threads);
        }
        boolean interrupted = false;
        for (Thread thread : toJoin) {
            try {
                thread.join(config.closeTimeout.toMillis() + 2000);
            } catch (InterruptedException wasInterrupted) {
                interrupted = true;
                thread.interrupt();
            }
            if (thread.isAlive()) {
                thread.interrupt();
            }
        }
        end();
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    boolean isClosing() {
        return closing.get() || failed;
    }

    /** Refuses every subscribe from here on: one accepted while the stream ends would never be sent. */
    synchronized void ending() {
        ending = true;
    }

    /**
     * {@link #ending()} unless an endpoint has a subscription that is accepted or waiting for its answer, decided together so that no
     * subscribe falls between the two.
     */
    synchronized boolean endUnlessLive() {
        if (links.values().stream().anyMatch(Link::isLive)) {
            return false;
        }
        ending = true;
        return true;
    }

    /** Ends every endpoint; the reader is thrown the error when it has read what is queued. */
    void fail(RuntimeException error) {
        failure.set(error);
        failed = true;
        synchronized (this) {
            for (Link link : links.values()) {
                link.wake();
            }
        }
    }

    synchronized void linkDone() {
        if (running.decrementAndGet() <= 0) {
            ended = true;
            end();
        }
    }

    private void end() {
        if (!queue.offerLast(END)) {
            queue.pollFirst();
            queue.offerLast(END);
        }
    }

    /** Puts an event in the queue, by the policy; {@code whileWaiting} runs while a full queue holds it back. */
    void deliver(StreamEvent event, Runnable whileWaiting) {
        try {
            while (queue.size() >= config.queueCapacity && !isClosing()) {
                if (config.overflow == Overflow.DROP_OLDEST && dropOldestQuote()) {
                    continue;
                }
                whileWaiting.run();
                Thread.sleep(10);
            }
            // The deque has room to spare, but an event it refuses is never lost: it waits, unless the stream is being closed.
            while (!queue.offerLast(event) && !isClosing()) {
                whileWaiting.run();
                Thread.sleep(10);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    /** Only a quote may be lost: the next one of its symbol replaces it. False when none is waiting. */
    private boolean dropOldestQuote() {
        for (java.util.Iterator<StreamEvent> waiting = queue.iterator(); waiting.hasNext();) {
            if (waiting.next() instanceof StreamEvent.QuoteUpdate) {
                waiting.remove();
                dropped.incrementAndGet();
                return true;
            }
        }
        return false;
    }

    void start() {
        List<Thread> toStart;
        synchronized (this) {
            started = true;
            toStart = new ArrayList<>(threads);
        }
        for (Thread thread : toStart) {
            thread.start();
        }
    }
}
