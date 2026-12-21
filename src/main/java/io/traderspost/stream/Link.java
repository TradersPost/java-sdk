package io.traderspost.stream;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.traderspost.TradersPostAuthenticationException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostNotFoundException;
import io.traderspost.TradersPostPermissionException;
import io.traderspost.TradersPostValidationException;
import io.traderspost.model.StreamingEndpoint;
import io.traderspost.model.StreamingSession;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * One endpoint of a stream, for good: one thread that opens a session, connects with its ticket, waits for {@code hello}, subscribes,
 * pings, renews, reads, and when the socket ends decides what the close code means and connects again with a NEW session (a ticket
 * works once). It owns every wait, and every one is a poll of its inbox, so closing the stream or interrupting the thread ends it.
 */
final class Link implements Runnable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final int TEXT = 1;
    private static final int CLOSED = 2;
    private static final int FAILED = 3;
    private static final int WAKE = 4;

    /** What happened on a socket, put in the inbox by the connector's thread and read by this link's thread. */
    private static final class In {
        final int kind;
        final int generation;
        final String text;
        final int code;
        final Throwable error;

        In(int kind, int generation, String text, int code, Throwable error) {
            this.kind = kind;
            this.generation = generation;
            this.text = text;
            this.code = code;
            this.error = error;
        }
    }

    /** How a socket ended and what to do next. */
    private static final class Outcome {
        final int code;
        final String reason;
        final boolean stop;
        final RuntimeException cause;
        final Duration retryAfter;
        final boolean stable;

        Outcome(int code, String reason, boolean stop, RuntimeException cause, Duration retryAfter, boolean stable) {
            this.code = code;
            this.reason = reason;
            this.stop = stop;
            this.cause = cause;
            this.retryAfter = retryAfter;
            this.stable = stable;
        }
    }

    private final StreamSession owner;
    private final StreamEndpoint endpoint;
    private final StreamConfig config;
    private final List<StreamSubscription> subscriptions = new CopyOnWriteArrayList<>();
    private final BlockingQueue<In> inbox = new LinkedBlockingQueue<>();
    private final ConcurrentLinkedQueue<StreamSubscription> leaving = new ConcurrentLinkedQueue<>();
    // Touched by this link's thread only: what the socket in use knows (a new socket knows nothing).
    private final Map<String, StreamSubscription> awaiting = new HashMap<>();
    private final Map<StreamSubscription, String> serverIds = new IdentityHashMap<>();
    private final Map<StreamSubscription, Boolean> unsubscribeOnAck = new IdentityHashMap<>();
    private volatile int generation;
    private int commandCounter;
    private int sent;
    private boolean hello;
    private Long goodbyeReconnectMs;
    private Instant lastSeen;
    private Instant nextPing;
    private Instant renewAt;
    private int renewals;
    private int refusals;

    Link(StreamSession owner, StreamEndpoint endpoint, StreamConfig config) {
        this.owner = owner;
        this.endpoint = endpoint;
        this.config = config;
    }

    void add(StreamSubscription subscription) {
        subscriptions.add(subscription);
        wake();
    }

    /** The subscriptions held for this endpoint, less those asked to leave. */
    List<StreamSubscription> subscriptions() {
        List<StreamSubscription> held = new ArrayList<>(subscriptions);
        held.removeAll(new ArrayList<>(leaving));
        return held;
    }

    /** Asks the link to stop this subscription; false when it is not one of its own. */
    boolean remove(StreamSubscription subscription) {
        // Under the lock the link thread takes a leaver out of both lists with, so a second call never sees it in the held list after it left `leaving`.
        synchronized (leaving) {
            for (StreamSubscription held : subscriptions) {
                if (held == subscription && !leaving.contains(subscription)) {
                    leaving.add(subscription);
                    wake();
                    return true;
                }
            }
            return false;
        }
    }

    void wake() {
        inbox.offer(new In(WAKE, -1, null, 0, null));
    }

    @Override
    public void run() {
        int attempt = 0;
        try {
            while (!owner.isClosing()) {
                Outcome outcome;
                try {
                    outcome = connectAndServe();
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
                if (owner.isClosing()) {
                    return;
                }
                if (outcome.stop) {
                    owner.deliver(new StreamEvent.Ended(endpoint, outcome.code, outcome.reason, outcome.cause), this::keepAlive);
                    return;
                }
                attempt = outcome.stable ? 1 : attempt + 1;
                Duration delay = delay(outcome, attempt - 1);
                Instant until = config.clock.now().plus(delay);
                owner.deliver(new StreamEvent.Reconnecting(endpoint, attempt, delay, outcome.code, outcome.reason), this::keepAlive);
                if (!sleep(until)) {
                    return;
                }
            }
        } finally {
            owner.linkDone();
        }
    }

    /** The wait before the next connection: what the server asked or the back-off gives, and never less than the minimum. */
    private Duration delay(Outcome outcome, int attempt) {
        Duration wanted = wanted(outcome, attempt);
        Duration floor = config.backoffBase.compareTo(StreamConfig.MINIMUM_WAIT) > 0 ? config.backoffBase : StreamConfig.MINIMUM_WAIT;
        return wanted.compareTo(floor) < 0 ? floor : wanted;
    }

    private Duration wanted(Outcome outcome, int attempt) {
        if (goodbyeReconnectMs != null) {
            long millis = (long) (goodbyeReconnectMs * (1 + config.random.getAsDouble() * 0.5));
            goodbyeReconnectMs = null;
            return Duration.ofMillis(millis);
        }
        if (outcome.retryAfter != null) {
            return outcome.retryAfter;
        }
        long base = config.backoffBase.toMillis() * (1L << Math.min(Math.max(attempt, 0), 20));
        return Duration.ofMillis(Math.min(config.backoffMax.toMillis(), base) + (long) (config.random.getAsDouble() * config.jitter.toMillis()));
    }

    /** Waits until then (the delay was counted from before the event was handed over); false when the stream was closed meanwhile. */
    private boolean sleep(Instant until) {
        try {
            while (!owner.isClosing()) {
                Duration remaining = Duration.between(config.clock.now(), until);
                if (remaining.isNegative() || remaining.isZero()) {
                    return true;
                }
                config.clock.poll(inbox, remaining);
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
        return false;
    }

    private Outcome connectAndServe() throws InterruptedException {
        StreamingSession session;
        try {
            session = config.session(endpoint);
        } catch (TradersPostAuthenticationException | TradersPostPermissionException | TradersPostValidationException | TradersPostNotFoundException fatal) {
            return new Outcome(0, "The session was refused: " + fatal.getMessage(), true, fatal, null, false);
        } catch (TradersPostException failure) {
            if (cannotBeFixedByWaiting(failure.getStatus())) {
                return new Outcome(0, "The session was refused: " + failure.getMessage(), true, failure, null, false);
            }
            return new Outcome(0, "The session could not be opened (" + failure.getClass().getSimpleName() + ").", false, null, failure.getRetryAfter().orElse(null), false);
        } catch (RuntimeException failure) {
            return new Outcome(0, "The session could not be opened (" + failure.getClass().getSimpleName() + ").", false, null, null, false);
        }
        StreamingEndpoint target = endpoint == StreamEndpoint.MARKET ? session.getEndpoints().getMarket() : session.getEndpoints().getTrading();
        if (target == null) {
            String reason = endpoint == StreamEndpoint.TRADING
                ? "The session has no trading endpoint: the token lacks the stream:trading scope, or none of its accounts carries orders and positions (TradersPost Paper carries quotes only; a broker's own paper account streams orders). Poll the orders and positions over REST."
                : "The session has no market endpoint: the token lacks the stream:market scope.";
            return new Outcome(0, reason, true, null, null, false);
        }
        int mine = ++generation;
        inbox.clear();
        WebSocketConnector.Connection connection;
        try {
            connection = config.connector.connect(config.address(target.getUrl()), session.getSubprotocol(), target.getTicket(), new Pipe(mine), config.connectTimeout);
        } catch (StreamConnectException refused) {
            // A 401 may be a ticket that ran out: a new session may fix it once. Any other refusal that waiting cannot fix ends the endpoint at
            // once, and so does a second refusal in a row, whatever its status (the count starts again after a connection that reached hello).
            int status = refused.getStatus();
            boolean fatal = cannotBeFixedByWaiting(status) && status != 401;
            boolean again = refusals > 0 && status >= 400 && status < 500;
            if (status == 401) {
                refusals++;
            }
            if (fatal || again) {
                return new Outcome(0, refused.getMessage(), true, null, null, false);
            }
            return new Outcome(0, refused.getMessage(), false, null, refused.getRetryAfter(), false);
        } catch (IOException | RuntimeException failure) {
            return new Outcome(0, "Could not connect (" + failure.getClass().getSimpleName() + ").", false, null, null, false);
        }
        if (!session.getSubprotocol().equals(connection.getSubprotocol())) {
            connection.abort();
            return new Outcome(0, "The server did not choose the subprotocol " + session.getSubprotocol() + ".", true, null, null, false);
        }
        return serve(connection, mine);
    }

    /** A 4xx answer other than 408 and 429 (a bad or revoked token, no access, a refused request): asking again gets the same answer. */
    private static boolean cannotBeFixedByWaiting(int status) {
        return status >= 400 && status < 500 && status != 408 && status != 429;
    }

    /** Hands what a socket does to the inbox. */
    private final class Pipe implements WebSocketConnector.Handler {
        private final int mine;

        Pipe(int mine) {
            this.mine = mine;
        }

        @Override
        public void onText(String text) {
            inbox.offer(new In(TEXT, mine, text, 0, null));
        }

        @Override
        public void onClose(int code, String reason) {
            inbox.offer(new In(CLOSED, mine, reason, code, null));
        }

        @Override
        public void onError(Throwable error) {
            inbox.offer(new In(FAILED, mine, null, 1006, error));
        }
    }

    private Outcome serve(WebSocketConnector.Connection connection, int mine) throws InterruptedException {
        Instant opened = config.clock.now();
        lastSeen = opened;
        nextPing = opened.plus(config.pingEvery);
        renewAt = null;
        renewals = 0;
        hello = false;
        sent = 0;
        awaiting.clear();
        serverIds.clear();
        unsubscribeOnAck.clear();
        goodbyeReconnectMs = null;
        while (true) {
            if (owner.isClosing()) {
                return closeGracefully(connection, mine);
            }
            Instant now = config.clock.now();
            if (now.isAfter(lastSeen.plus(config.silenceLimit))) {
                connection.abort();
                return ended(1006, "Nothing arrived for " + config.silenceLimit.getSeconds() + " seconds.", opened);
            }
            maintain(connection, now);
            In item = config.clock.poll(inbox, until(now));
            if (item == null || item.generation != mine) {
                if (item != null && item.kind == WAKE) {
                    sendNewSubscriptions(connection);
                }
                continue;
            }
            if (item.kind == CLOSED) {
                return ended(item.code, "The server closed the socket" + (item.text == null || item.text.isEmpty() ? "." : ": " + item.text), opened);
            }
            if (item.kind == FAILED) {
                return ended(1006, "The socket failed (" + item.error.getClass().getSimpleName() + ").", opened);
            }
            lastSeen = config.clock.now();
            // The next message is released before this one is handed over, so the JDK is never kept waiting on a slow consumer while its
            // socket has news (it can miss that the peer went away then); the read-ahead is one message.
            connection.request();
            handle(connection, item.text);
        }
    }

    private Duration until(Instant now) {
        Instant due = nextPing;
        if (renewAt != null && renewAt.isBefore(due)) {
            due = renewAt;
        }
        Instant silent = lastSeen.plus(config.silenceLimit).plusMillis(1);
        if (silent.isBefore(due)) {
            due = silent;
        }
        Duration wait = Duration.between(now, due);
        return wait.isNegative() ? Duration.ZERO : wait;
    }

    private void maintain(WebSocketConnector.Connection connection, Instant now) {
        if (!now.isBefore(nextPing)) {
            send(connection, "{\"op\":\"ping\",\"id\":\"p\"}");
            nextPing = now.plus(config.pingEvery);
        }
        if (renewAt != null && !now.isBefore(renewAt)) {
            // The next try waits longer each time the answer does not come (30 s, 1, 2, 4 minutes), and not at all when it cannot work.
            renewAt = now.plusSeconds(30L << Math.min(renewals++, 3));
            renew(connection);
        }
    }

    /** Called while a full queue keeps the delivery waiting: the stream is alive, only the consumer is slow. */
    private void keepAlive() {
        lastSeen = config.clock.now();
    }

    private void renew(WebSocketConnector.Connection connection) {
        try {
            StreamingSession next = config.session(endpoint);
            StreamingEndpoint target = endpoint == StreamEndpoint.MARKET ? next.getEndpoints().getMarket() : next.getEndpoints().getTrading();
            if (target != null) {
                ObjectNode command = JSON.createObjectNode();
                command.put("op", "reauthorize");
                command.put("id", "r" + (++commandCounter));
                command.put("ticket", target.getTicket());
                send(connection, command.toString());
            }
        } catch (TradersPostException failed) {
            if (cannotBeFixedByWaiting(failed.getStatus())) {
                renewAt = null;
            } else if (failed.getRetryAfter().isPresent()) {
                Instant asked = config.clock.now().plus(failed.getRetryAfter().get());
                renewAt = renewAt == null || renewAt.isBefore(asked) ? asked : renewAt;
            }
            // Otherwise the socket ends with its session and the loop connects again; the next try waits longer than the last.
        } catch (RuntimeException failed) {
            // The same: the next try waits longer than the last.
        }
    }

    private void handle(WebSocketConnector.Connection connection, String text) throws InterruptedException {
        StreamEvent event = StreamParser.parse(endpoint, text);
        if (event instanceof StreamEvent.Hello) {
            hello = true;
            refusals = 0;
            renewAt = renewTime(((StreamEvent.Hello) event).getExpiresAt());
            sendNewSubscriptions(connection);
        } else if (event.getType().equals(StreamMessageType.SUBSCRIBED)) {
            StreamEvent.Acknowledgement ack = (StreamEvent.Acknowledgement) event;
            StreamSubscription asked = ack.getId() == null ? null : awaiting.remove(ack.getId());
            if (asked != null && ack.getSubscriptionId() != null) {
                if (unsubscribeOnAck.remove(asked) != null) {
                    sendUnsubscribe(connection, ack.getSubscriptionId());
                } else {
                    serverIds.put(asked, ack.getSubscriptionId());
                }
            }
        } else if (event instanceof StreamEvent.ErrorMessage && ((StreamEvent.ErrorMessage) event).getId() != null) {
            StreamSubscription refused = awaiting.remove(((StreamEvent.ErrorMessage) event).getId());
            if (refused != null) {
                unsubscribeOnAck.remove(refused);
            }
        } else if (event.getType().equals(StreamMessageType.REAUTHORIZED)) {
            renewAt = renewTime(((StreamEvent.Acknowledgement) event).getExpiresAt());
            renewals = 0;
        } else if (event instanceof StreamEvent.Goodbye) {
            goodbyeReconnectMs = ((StreamEvent.Goodbye) event).getReconnectAfterMs();
        }
        owner.deliver(event, this::keepAlive);
    }

    private Instant renewTime(java.time.OffsetDateTime expiresAt) {
        if (expiresAt == null) {
            return null;
        }
        Instant at = expiresAt.toInstant().minus(config.renewLead);
        return at.isBefore(config.clock.now()) ? config.clock.now() : at;
    }

    private void sendNewSubscriptions(WebSocketConnector.Connection connection) {
        takeLeaving(connection);
        if (!hello) {
            return;
        }
        while (sent < subscriptions.size()) {
            StreamSubscription subscription = subscriptions.get(sent++);
            String id = "s" + (++commandCounter);
            awaiting.put(id, subscription);
            send(connection, subscription.command(id));
        }
    }

    /** Takes the subscriptions asked to leave out of the list (so a reconnect does not restore them) and tells the server of the ones it has. */
    private void takeLeaving(WebSocketConnector.Connection connection) {
        while (true) {
            StreamSubscription leaver;
            int index = -1;
            synchronized (leaving) {
                leaver = leaving.poll();
                if (leaver == null) {
                    return;
                }
                for (int i = 0; i < subscriptions.size(); i++) {
                    if (subscriptions.get(i) == leaver) {
                        index = i;
                        break;
                    }
                }
                if (index >= 0) {
                    subscriptions.remove(index);
                }
            }
            if (index < 0) {
                continue;
            }
            if (index < sent) {
                sent--;
                String id = serverIds.remove(leaver);
                if (id != null) {
                    sendUnsubscribe(connection, id);
                } else if (awaiting.containsValue(leaver)) {
                    unsubscribeOnAck.put(leaver, Boolean.TRUE);
                }
            }
        }
    }

    private void sendUnsubscribe(WebSocketConnector.Connection connection, String subscriptionId) {
        ObjectNode command = JSON.createObjectNode();
        command.put("op", "unsubscribe");
        command.put("id", "u" + (++commandCounter));
        command.put("subscription_id", subscriptionId);
        send(connection, command.toString());
    }

    private void send(WebSocketConnector.Connection connection, String json) {
        try {
            connection.sendText(json);
        } catch (RuntimeException failed) {
            // The socket is going; its close or error reaches the inbox.
        }
    }

    private Outcome closeGracefully(WebSocketConnector.Connection connection, int mine) throws InterruptedException {
        try {
            connection.sendClose(1000, "");
        } catch (RuntimeException ignored) {
            connection.abort();
            return new Outcome(1000, "Closed.", true, null, null, true);
        }
        Instant until = config.clock.now().plus(config.closeTimeout);
        while (config.clock.now().isBefore(until)) {
            In item = config.clock.poll(inbox, Duration.between(config.clock.now(), until));
            if (item != null && item.generation == mine && (item.kind == CLOSED || item.kind == FAILED)) {
                return new Outcome(1000, "Closed.", true, null, null, true);
            }
        }
        connection.abort();
        return new Outcome(1000, "Closed.", true, null, null, true);
    }

    /** What a close code means: which end the stream for good, and which are reconnected. */
    private Outcome ended(int code, String reason, Instant opened) {
        boolean stable = Duration.between(opened, config.clock.now()).compareTo(config.stableAfter) >= 0;
        if (code == 4403 || code == 4400) {
            return new Outcome(code, code == 4403 ? "Access was removed (4403)." : "The server refused a message of the client (4400): this is a bug to report.", true, null, null, stable);
        }
        if (code == 4410) {
            return new Outcome(code, "The connection was idle (4410): connect again when there is something to watch.", true, null, null, stable);
        }
        if (code == 4409 && !config.reconnectWhenReplaced) {
            return new Outcome(code, "A newer connection replaced this one (4409).", true, null, null, stable);
        }
        return new Outcome(code, reason, false, null, null, stable);
    }
}
