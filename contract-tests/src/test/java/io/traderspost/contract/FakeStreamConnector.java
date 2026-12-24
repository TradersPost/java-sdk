package io.traderspost.contract;

import io.traderspost.stream.StreamClock;
import io.traderspost.stream.StreamConnectException;
import io.traderspost.stream.WebSocketConnector;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.List;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** A gateway that lives in memory: the stream's connector and the clock it waits on, both under the test's hand. */
final class FakeStreamConnector implements WebSocketConnector {
    /** One socket the stream opened, with the server's side of it. */
    final class Conn implements Connection {
        final URI url;
        final String subprotocol;
        final String ticket;
        final Handler handler;
        final List<String> sent = new CopyOnWriteArrayList<>();
        final AtomicInteger requests = new AtomicInteger();
        volatile boolean aborted;
        volatile int closeCode = -1;
        volatile boolean answerClose = true;
        String chosenSubprotocol;

        Conn(URI url, String subprotocol, String ticket, Handler handler) {
            this.url = url;
            this.subprotocol = subprotocol;
            this.ticket = ticket;
            this.handler = handler;
            this.chosenSubprotocol = subprotocol;
        }

        @Override
        public String getSubprotocol() {
            return chosenSubprotocol;
        }

        @Override
        public CompletableFuture<Void> sendText(String text) {
            sent.add(text);
            onSend.accept(this, text);
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void request() {
            requests.incrementAndGet();
        }

        @Override
        public void sendClose(int code, String reason) {
            closeCode = code;
            if (answerClose) {
                handler.onClose(code, reason);
            }
        }

        @Override
        public void abort() {
            aborted = true;
        }

        /** The server sends a message. */
        void server(String json) {
            handler.onText(json);
        }

        /** The server closes the socket. */
        void serverClose(int code, String reason) {
            handler.onClose(code, reason);
        }

        long count(String fragment) {
            return sent.stream().filter(s -> s.contains(fragment)).count();
        }
    }

    final List<Conn> connections = new CopyOnWriteArrayList<>();
    final Deque<Object> plan = new ArrayDeque<>();
    volatile String hello = "";
    volatile Consumer<Conn> onConnect = conn -> conn.server(hello);
    /** Runs on the stream's thread as it sends a command. */
    volatile java.util.function.BiConsumer<Conn, String> onSend = (conn, text) -> { };

    @Override
    public synchronized Connection connect(URI url, String subprotocol, String ticket, Handler handler, Duration timeout) throws java.io.IOException {
        Object next = plan.poll();
        if (next instanceof StreamConnectException) {
            throw (StreamConnectException) next;
        }
        Conn conn = new Conn(url, subprotocol, ticket, handler);
        connections.add(conn);
        notifyAll();
        onConnect.accept(conn);
        return conn;
    }

    /** Waits for the nth socket to be opened. */
    synchronized Conn awaitConnection(int index) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (connections.size() <= index) {
            long left = TimeUnit.NANOSECONDS.toMillis(until - System.nanoTime());
            if (left <= 0) {
                throw new AssertionError("socket " + index + " was never opened; opened: " + connections.size());
            }
            wait(left);
        }
        return connections.get(index);
    }

    /** A clock that moves only when the test says so; a wait ends after a millisecond of real time at most, so the stream reads the time again at once. */
    static final class Clock implements StreamClock {
        private volatile Instant now = Instant.parse("2026-01-02T15:00:00Z");
        private final java.util.concurrent.ConcurrentHashMap<Thread, Integer> visits = new java.util.concurrent.ConcurrentHashMap<>();

        @Override
        public Instant now() {
            return now;
        }

        @Override
        public <T> T poll(BlockingQueue<T> queue, Duration max) throws InterruptedException {
            // Only a poll that finds nothing queued is counted: at that point the thread has handled all it was given.
            visits.merge(Thread.currentThread(), queue.isEmpty() ? 1 : 0, Integer::sum);
            return queue.poll(Math.min(max.toNanos(), TimeUnit.MILLISECONDS.toNanos(1)), TimeUnit.NANOSECONDS);
        }

        void advance(Duration by) {
            now = now.plus(by);
        }

        /**
         * Returns once every stream thread that is alive has twice since the call come to its clock with nothing left in its inbox, so
         * it has looked at the current time and handled everything delivered before the call: what a test asserts "has not
         * happened" against. It waits for those polls and for no length of time. The 30 s is only the bound of a failure.
         */
        void settle() throws InterruptedException {
            java.util.Map<Thread, Integer> before = new java.util.HashMap<>(visits);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
            for (java.util.Map.Entry<Thread, Integer> seen : before.entrySet()) {
                while (seen.getKey().isAlive() && visits.getOrDefault(seen.getKey(), 0) < seen.getValue() + 2) {
                    if (System.nanoTime() > until) {
                        throw new AssertionError("a stream thread never came back to its clock: " + seen.getKey().getName());
                    }
                    Thread.sleep(1);
                }
            }
        }
    }
}
