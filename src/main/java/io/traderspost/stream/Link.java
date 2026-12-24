package io.traderspost.stream;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.traderspost.TradersPostAuthenticationException;
import io.traderspost.TradersPostConfigurationException;
import io.traderspost.TradersPostException;
import io.traderspost.TradersPostNotFoundException;
import io.traderspost.TradersPostPermissionException;
import io.traderspost.TradersPostStreamException;
import io.traderspost.TradersPostValidationException;
import io.traderspost.model.StreamingEndpoint;
import io.traderspost.model.StreamingSession;
import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;

/**
 * One endpoint of a stream, for good: one thread that opens a session, connects with its ticket, waits for {@code hello}, subscribes,
 * pings, renews, reads, and when the socket ends decides what the close code means and connects again with a NEW session (a ticket
 * works once). It owns every wait, and every one is a poll of its inbox, so closing the stream or interrupting the thread ends it.
 */
final class Link implements Runnable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String SUBPROTOCOL = "traderspost.v1";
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
        /** What was thrown by an attempt that will be made again; null when a socket closed. */
        Throwable failure;

        /** The session has no address for the endpoint. */
        boolean missing;

        Outcome missing() {
            missing = true;
            return this;
        }

        Outcome failed(Throwable thrown) {
            failure = thrown;
            return this;
        }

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
    /** Commands written at once, and how often one is after that: under the gateway's limit, as the network bunches them. */
    private static final int COMMAND_BURST = 15;
    private static final Duration COMMAND_INTERVAL = Duration.ofMillis(125);

    private final StreamEndpoint endpoint;
    private final StreamConfig config;
    /** One subscribe of the caller's: the same object given twice is two of these, as the gateway keeps two. */
    private static final class Entry {
        final StreamSubscription subscription;
        // The rest is the link thread's: the account filter still to be asked for, and what the socket in use knows of this one.
        List<String> accounts;
        boolean sentOnce;
        /** The filter the last subscribe named: the one to compare with when the gateway refuses it. */
        List<String> sentAccounts;
        /** Revoked altogether while disconnected: sent once more, so that the refusal tells the caller, and then let go. */
        boolean revoked;
        String serverId;
        boolean unsubscribeOnAck;

        Entry(StreamSubscription subscription) {
            this.subscription = subscription;
            this.accounts = subscription.accountFilter();
        }
    }

    private final List<Entry> subscriptions = new CopyOnWriteArrayList<>();
    private final BlockingQueue<In> inbox = new LinkedBlockingQueue<>();
    private final ConcurrentLinkedQueue<Entry> leaving = new ConcurrentLinkedQueue<>();
    // Touched by this link's thread only: what the socket in use knows (a new socket knows nothing).
    private final Map<String, Entry> awaiting = new HashMap<>();
    // What the server refused on the socket in use; the other link reads it to know whether anything is left.
    private final Set<Entry> refused = ConcurrentHashMap.newKeySet();
    /** The accounts ({@code id:mode}) the credential may stream, as the last {@code hello} and the changes since listed them. */
    private Set<String> granted = new HashSet<>();
    private volatile boolean done;
    private volatile int generation;
    private int commandCounter;
    private int sent;
    // What waits to be written on the socket in use: the gateway takes 20 commands at once, then 10 a second, and closes a socket that
    // keeps asking. Subscriptions not written yet are those from sent on.
    private final Deque<String> unsubscribing = new ArrayDeque<>();
    private final Deque<Entry> resubscribing = new ArrayDeque<>();
    private String reauthorizing;
    /** When the allowance is full again; each command puts it one interval further. */
    private Instant allowanceFull;
    private boolean hello;
    /** When the socket said hello: only the time after it counts as having stayed up. */
    private Instant helloAt;
    private Long goodbyeReconnectMs;
    /** The thread while it opens a session and a socket, and whether {@code close()} interrupted it there. */
    private Thread openingThread;
    private boolean interrupted;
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
        subscriptions.add(new Entry(subscription));
        wake();
    }

    /** The subscriptions held for this endpoint, less those asked to leave. */
    List<StreamSubscription> subscriptions() {
        // Both lists at one moment: a leaver taken out of them in between the two reads would still be listed, and look live.
        synchronized (leaving) {
            List<StreamSubscription> held = new ArrayList<>();
            for (Entry entry : subscriptions) {
                if (!leaving.contains(entry)) {
                    held.add(entry.subscription);
                }
            }
            return held;
        }
    }

    /** Asks the link to stop this subscription; false when it is not one of its own. */
    boolean remove(StreamSubscription subscription) {
        // Under the lock the link thread takes a leaver out of both lists with, so a second call never sees it in the held list after it left `leaving`.
        synchronized (leaving) {
            for (Entry held : subscriptions) {
                if (held.subscription == subscription && !leaving.contains(held)) {
                    leaving.add(held);
                    wake();
                    return true;
                }
            }
            return false;
        }
    }

    /** Whether a subscription here is accepted or waiting for its answer. */
    boolean isLive() {
        synchronized (leaving) {
            return !done && subscriptions.stream().anyMatch(held -> !leaving.contains(held) && !refused.contains(held));
        }
    }

    StreamEndpoint endpoint() {
        return endpoint;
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
                    // Before the event, so that its reader may subscribe the endpoint again.
                    boolean alone = outcome.missing && owner.drop(this);
                    if (outcome.cause != null && !alone) {
                        // Before the event too: a full queue holds it back while a subscribe would still be taken.
                        owner.ending();
                    }
                    owner.deliver(new StreamEvent.Ended(endpoint, outcome.code, outcome.reason, outcome.cause), this::keepAlive);
                    // Only an idle close has no cause: every other stop is an error, and ends the whole stream unless the endpoint ends alone.
                    if (outcome.cause != null && !alone) {
                        owner.fail(outcome.cause);
                    }
                    return;
                }
                attempt = outcome.stable ? 1 : attempt + 1;
                Duration delay = delay(outcome, attempt - 1);
                Instant until = config.clock.now().plus(delay);
                owner.deliver(new StreamEvent.Reconnecting(endpoint, attempt, delay, outcome.code, outcome.reason, outcome.failure), this::keepAlive);
                if (!sleep(until)) {
                    return;
                }
            }
        } catch (RuntimeException | Error failure) {
            // Nothing expected, an Error included: the reader is told, as a stream that just stopped would look like one that was closed.
            String message = "The " + endpoint.getName() + " stream failed (" + failure.getClass().getSimpleName() + ").";
            TradersPostStreamException raised = new TradersPostStreamException(message, endpoint, 0, failure);
            owner.fail(raised);
            owner.deliver(new StreamEvent.Ended(endpoint, 0, message, raised), this::keepAlive);
        } finally {
            done = true;
            owner.linkDone();
        }
    }

    /** The wait before the next connection: what the server asked or the back-off gives, and never less than the minimum. */
    private Duration delay(Outcome outcome, int attempt) {
        Duration wanted = wanted(outcome, attempt);
        return wanted.compareTo(StreamConfig.MINIMUM_WAIT) < 0 ? StreamConfig.MINIMUM_WAIT : wanted;
    }

    private Duration wanted(Outcome outcome, int attempt) {
        long base = config.backoffBase.toMillis() * (1L << Math.min(Math.max(attempt, 0), 20));
        Duration backoff = Duration.ofMillis(Math.min(config.backoffMax.toMillis(), base) + (long) (config.random.getAsDouble() * config.jitter.toMillis()));
        // What the server asked can only make the wait longer: one that keeps saying 1 s is not asked again every second.
        if (goodbyeReconnectMs != null) {
            Duration goodbye = Duration.ofMillis((long) (goodbyeReconnectMs * (1 + config.random.getAsDouble() * 0.5)));
            goodbyeReconnectMs = null;
            return longer(goodbye, backoff);
        }
        return outcome.retryAfter == null ? backoff : longer(outcome.retryAfter, backoff);
    }

    /** What the server asked, at most an hour of it, or the back-off when that is longer. */
    private static Duration longer(Duration asked, Duration backoff) {
        Duration capped = asked.compareTo(StreamConfig.LONGEST_RETRY_AFTER) > 0 ? StreamConfig.LONGEST_RETRY_AFTER : asked;
        return capped.compareTo(backoff) > 0 ? capped : backoff;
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
        beginOpening();
        try {
            return openThenServe();
        } finally {
            endOpening();
        }
    }

    /**
     * Lets {@code close()} end what blocks before there is a socket to talk to: the session call and the handshake, which a wake of the
     * inbox does not reach.
     */
    synchronized void interruptOpening() {
        if (openingThread != null) {
            interrupted = true;
            openingThread.interrupt();
        }
    }

    private void beginOpening() throws InterruptedException {
        synchronized (this) {
            openingThread = Thread.currentThread();
        }
        if (owner.isClosing()) {
            throw new InterruptedException();
        }
    }

    /** An interrupt that came too late for the handshake is cleared, so that the socket it opened is still closed properly. */
    private synchronized void endOpening() {
        openingThread = null;
        if (interrupted) {
            interrupted = false;
            Thread.interrupted();
        }
    }

    private Outcome openThenServe() throws InterruptedException {
        StreamingSession session;
        try {
            session = config.session(endpoint);
        } catch (TradersPostAuthenticationException | TradersPostPermissionException | TradersPostValidationException | TradersPostNotFoundException fatal) {
            return new Outcome(0, "The session was refused: " + fatal.getMessage(), true, fatal, null, false);
        } catch (TradersPostException failure) {
            // A client that cannot make its first call (a token provider that fails) is not fixed by waiting; once the stream has
            // connected, the provider is asked again with the back-off.
            if (cannotBeFixedByWaiting(failure.getStatus()) || failure instanceof TradersPostConfigurationException && !owner.greeted) {
                return new Outcome(0, "The session was refused: " + failure.getMessage(), true, failure, null, false);
            }
            return new Outcome(0, "The session could not be opened (" + failure.getClass().getSimpleName() + ").", false, null, failure.getRetryAfter().orElse(null), false).failed(failure);
        } catch (RuntimeException failure) {
            return new Outcome(0, "The session could not be opened (" + failure.getClass().getSimpleName() + ").", false, null, null, false).failed(failure);
        }
        // An answer with no endpoints at all says nothing of the token's scopes: it is no session, and is asked for again.
        if (session.getEndpoints() == null) {
            TradersPostException empty = new TradersPostStreamException("The answer to the request for a session has no endpoints.", endpoint, 0);
            return new Outcome(0, "The session could not be opened (no endpoints).", false, null, null, false).failed(empty);
        }
        StreamingEndpoint target = StreamConfig.endpoint(session, endpoint);
        if (target == null) {
            String reason = endpoint == StreamEndpoint.TRADING
                ? "The session has no trading endpoint: the token lacks the stream:trading scope, or none of its accounts carries orders and positions (TradersPost Paper carries quotes only; a broker's own paper account streams orders). Poll the orders and positions over REST."
                : "The session has no market endpoint: the token lacks the stream:market scope.";
            return new Outcome(0, reason, true, new TradersPostStreamException(reason, endpoint, 0), null, false).missing();
        }
        String subprotocol = session.getSubprotocol() == null ? SUBPROTOCOL : session.getSubprotocol();
        int mine = ++generation;
        inbox.clear();
        WebSocketConnector.Connection connection;
        try {
            connection = config.connector.connect(config.address(target.getUrl()), subprotocol, target.getTicket(), new Pipe(mine), config.connectTimeout);
        } catch (StreamConnectException refused) {
            // A 401 may be a ticket that ran out: a new session may fix it once. Any other refusal that waiting cannot fix ends the endpoint at
            // once, and so does a second refusal in a row, whatever its status (the count starts again after a connection that reached hello).
            int status = refused.getStatus();
            boolean fatal = cannotBeFixedByWaiting(status) && status != 401;
            boolean again = refusals > 0 && cannotBeFixedByWaiting(status);
            if (status == 401) {
                refusals++;
            }
            if (fatal || again) {
                return new Outcome(0, refused.getMessage(), true, new TradersPostStreamException(refused.getMessage(), endpoint, status, refused), null, false);
            }
            return new Outcome(0, refused.getMessage(), false, null, refused.getRetryAfter(), false).failed(refused);
        } catch (IOException | RuntimeException failure) {
            return new Outcome(0, "Could not connect (" + failure.getClass().getSimpleName() + ").", false, null, null, false).failed(failure);
        }
        if (!subprotocol.equals(connection.getSubprotocol())) {
            connection.abort();
            String mismatch = "The server did not choose the subprotocol " + subprotocol + ".";
            return new Outcome(0, mismatch, true, new TradersPostStreamException(mismatch, endpoint, 0), null, false);
        }
        endOpening();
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
        helloAt = null;
        sent = 0;
        awaiting.clear();
        unsubscribing.clear();
        resubscribing.clear();
        reauthorizing = null;
        allowanceFull = opened;
        for (Entry entry : subscriptions) {
            entry.serverId = null;
            entry.unsubscribeOnAck = false;
        }
        refused.clear();
        goodbyeReconnectMs = null;
        while (true) {
            if (owner.isClosing()) {
                return closeGracefully(connection, mine);
            }
            Instant now = config.clock.now();
            if (now.isAfter(lastSeen.plus(config.silenceLimit))) {
                connection.abort();
                return ended(1006, "Nothing arrived for " + config.silenceLimit.getSeconds() + " seconds.");
            }
            maintain(connection, now);
            In item = config.clock.poll(inbox, until(config.clock.now()));
            if (item == null || item.generation != mine) {
                if (item != null && item.kind == WAKE) {
                    sendNewSubscriptions(connection);
                }
                continue;
            }
            if (item.kind == CLOSED) {
                return ended(item.code, "The server closed the socket" + (item.text == null || item.text.isEmpty() ? "." : ": " + item.text));
            }
            if (item.kind == FAILED) {
                return ended(1006, "The socket failed (" + item.error.getClass().getSimpleName() + ").");
            }
            lastSeen = config.clock.now();
            // The next message is released before this one is handed over, so the JDK is never kept waiting on a slow consumer while its
            // socket has news (it can miss that the peer went away then); the read-ahead is one message.
            connection.request();
            Outcome end = handle(connection, item.text);
            if (end != null) {
                closeGracefully(connection, mine);
                return end;
            }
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
        if (commandWaits() && nextCommandAt().isBefore(due)) {
            due = nextCommandAt();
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
            Duration retry = Duration.ofSeconds(30L << Math.min(renewals++, 3));
            renewAt = now.plus(retry);
            renew(connection);
            // The call can take long, and nothing was read meanwhile: that time is not the server's silence, and the next try waits from its end.
            Instant answered = config.clock.now();
            lastSeen = lastSeen.plus(Duration.between(now, answered));
            if (renewAt != null && renewAt.isBefore(answered.plus(retry))) {
                renewAt = answered.plus(retry);
            }
        }
        // The time again: a renewal is waited for, and an allowance counted from before it would let twice the burst out.
        flush(connection, config.clock.now());
    }

    private boolean commandWaits() {
        return reauthorizing != null || !unsubscribing.isEmpty() || !resubscribing.isEmpty() || hello && sent < subscriptions.size();
    }

    private Instant nextCommandAt() {
        return allowanceFull.minus(COMMAND_INTERVAL.multipliedBy(COMMAND_BURST - 1));
    }

    /** Writes what waits, as far as the allowance goes: the new ticket first, then what frees a subscription, then the subscribes. */
    private void flush(WebSocketConnector.Connection connection, Instant now) {
        takeLeaving(connection);
        while (commandWaits() && !now.isBefore(nextCommandAt())) {
            if (reauthorizing != null) {
                ObjectNode command = JSON.createObjectNode();
                command.put("op", "reauthorize");
                command.put("id", "r" + (++commandCounter));
                command.put("ticket", reauthorizing);
                reauthorizing = null;
                send(connection, command.toString());
            } else if (!unsubscribing.isEmpty()) {
                sendUnsubscribe(connection, unsubscribing.poll());
            } else if (!resubscribing.isEmpty()) {
                Entry again = resubscribing.poll();
                synchronized (leaving) {
                    if (!subscriptions.contains(again) || leaving.contains(again)) {
                        continue;
                    }
                }
                subscribe(connection, again);
            } else {
                subscribe(connection, subscriptions.get(sent++));
            }
            // Read again: the thread may have stood still since the last look.
            now = config.clock.now();
            allowanceFull = (allowanceFull.isAfter(now) ? allowanceFull : now).plus(COMMAND_INTERVAL);
        }
    }

    /** Called while a full queue keeps the delivery waiting: the stream is alive, only the consumer is slow. */
    private void keepAlive() {
        lastSeen = config.clock.now();
    }

    private void renew(WebSocketConnector.Connection connection) {
        try {
            beginOpening();
            StreamingSession next = config.session(endpoint);
            StreamingEndpoint target = StreamConfig.endpoint(next, endpoint);
            if (target != null) {
                reauthorizing = target.getTicket();
            }
        } catch (TradersPostException failed) {
            if (cannotBeFixedByWaiting(failed.getStatus())) {
                renewAt = null;
            } else if (failed.getRetryAfter().isPresent()) {
                Duration longest = StreamConfig.LONGEST_RETRY_AFTER;
                Duration waits = failed.getRetryAfter().get();
                Instant asked = config.clock.now().plus(waits.compareTo(longest) > 0 ? longest : waits);
                renewAt = renewAt == null || renewAt.isBefore(asked) ? asked : renewAt;
            }
            // Otherwise the socket ends with its session and the loop connects again; the next try waits longer than the last.
        } catch (InterruptedException closing) {
            // close() came first: the loop sees it next and closes the socket.
        } catch (RuntimeException failed) {
            // The same: the next try waits longer than the last.
        } finally {
            endOpening();
        }
    }

    /** Hands a message over; answers how the stream ends when this one ends it, else null. */
    private Outcome handle(WebSocketConnector.Connection connection, String text) throws InterruptedException {
        StreamEvent event = StreamParser.parse(endpoint, text);
        if (event instanceof StreamEvent.Hello) {
            hello = true;
            if (helloAt == null) {
                helloAt = config.clock.now();
            }
            owner.greeted = true;
            refusals = 0;
            renewAt = renewTime(((StreamEvent.Hello) event).getExpiresAt());
            listed(json(text).path("accounts"));
            sendNewSubscriptions(connection);
        } else if (event.getType().equals(StreamMessageType.SUBSCRIBED)) {
            StreamEvent.Acknowledgement ack = (StreamEvent.Acknowledgement) event;
            Entry asked = ack.getId() == null ? null : awaiting.remove(ack.getId());
            if (asked != null && ack.getSubscriptionId() != null) {
                if (asked.unsubscribeOnAck) {
                    asked.unsubscribeOnAck = false;
                    unsubscribing.add(ack.getSubscriptionId());
                } else {
                    asked.serverId = ack.getSubscriptionId();
                }
            }
        } else if (event.getType().equals(StreamMessageType.UNSUBSCRIBED)) {
            // The answer to an unsubscribe, or the gateway ending a subscription the token no longer covers: either way it is not asked for again.
            ended(((StreamEvent.Acknowledgement) event).getSubscriptionId());
        } else if (event instanceof StreamEvent.ErrorMessage && ((StreamEvent.ErrorMessage) event).getId() != null) {
            StreamEvent.ErrorMessage error = (StreamEvent.ErrorMessage) event;
            Entry asked = awaiting.remove(error.getId());
            if (asked != null) {
                // Asked to leave counts too: the caller was told so, though this thread has not taken it out yet.
                boolean withdrawn = asked.unsubscribeOnAck || leaving.contains(asked);
                asked.unsubscribeOnAck = false;
                // Sent before the change that took an account away and read after it: asked again with what is left, or let go.
                if ("not_found".equals(error.getCode()) && !asked.sentAccounts.equals(asked.accounts)) {
                    if (!withdrawn) {
                        synchronized (leaving) {
                            if (subscriptions.contains(asked)) {
                                resubscribing.add(asked);
                            }
                        }
                    }
                    return null;
                }
                return refuse(error, asked, withdrawn);
            }
        } else if (event.getType().equals(StreamMessageType.REAUTHORIZED)) {
            renewAt = renewTime(((StreamEvent.Acknowledgement) event).getExpiresAt());
            renewals = 0;
        } else if (event.getType().equals(StreamMessageType.ACCESS_CHANGED)) {
            accessChanged(json(text));
        } else if (event instanceof StreamEvent.Goodbye) {
            goodbyeReconnectMs = ((StreamEvent.Goodbye) event).getReconnectAfterMs();
        }
        owner.deliver(event, this::keepAlive);
        return null;
    }

    /** Takes out the subscription the server has ended; one the caller asked to leave is out already. */
    private void ended(String subscriptionId) {
        synchronized (leaving) {
            for (int i = 0; i < subscriptions.size(); i++) {
                if (subscriptionId != null && subscriptionId.equals(subscriptions.get(i).serverId)) {
                    drop(i);
                    return;
                }
            }
        }
    }

    private void drop(int index) {
        subscriptions.remove(index);
        if (index < sent) {
            sent--;
        }
    }

    private static JsonNode json(String text) {
        try {
            return JSON.readTree(text);
        } catch (IOException notJson) {
            return JSON.createObjectNode();
        }
    }

    private static String key(JsonNode account) {
        return account.path("connection_account_id").asText() + ":" + account.path("mode").asText();
    }

    private static Set<String> ids(Set<String> keys) {
        Set<String> ids = new HashSet<>();
        for (String key : keys) {
            ids.add(key.substring(0, key.lastIndexOf(':')));
        }
        return ids;
    }

    /** A {@code hello} lists what may be streamed now: an account an earlier one listed and this one does not was revoked in between. */
    private void listed(JsonNode accounts) {
        if (!accounts.isArray()) {
            return;
        }
        Set<String> now = new HashSet<>();
        accounts.forEach(account -> now.add(key(account)));
        Set<String> gone = ids(granted);
        gone.removeAll(ids(now));
        granted = now;
        // With nothing left to name, the subscription is sent as it was: the server refuses it, which the caller is told.
        narrow(gone, false);
    }

    private void accessChanged(JsonNode message) {
        Set<String> gone = new HashSet<>();
        for (JsonNode account : message.path("removed")) {
            granted.remove(key(account));
            gone.add(account.path("connection_account_id").asText());
        }
        message.path("added").forEach(account -> granted.add(key(account)));
        // An id that is still granted in another mode stays: a filter names ids, not modes.
        gone.removeAll(ids(granted));
        narrow(gone, true);
    }

    /**
     * Takes the revoked accounts out of the filters that are asked for again after a reconnect (never of the caller's object, and never of a
     * subscription without a filter). One with no account and no source left has ended: it is never sent without a filter, which means all.
     */
    private void narrow(Set<String> gone, boolean endEmpty) {
        synchronized (leaving) {
            for (int i = subscriptions.size() - 1; i >= 0; i--) {
                Entry entry = subscriptions.get(i);
                if (!entry.sentOnce || entry.accounts.isEmpty()) {
                    continue;
                }
                List<String> left = new ArrayList<>(entry.accounts);
                left.removeAll(gone);
                if (!left.isEmpty() || entry.subscription.namesSources()) {
                    entry.accounts = left;
                } else if (endEmpty) {
                    // Emptied all the same, so that a refusal of a subscribe on its way is seen for what it is.
                    entry.accounts = left;
                    drop(i);
                } else {
                    entry.revoked = true;
                }
            }
        }
    }

    /** A refused subscribe: a message while anything else is live, and the end of the stream when nothing is. */
    private Outcome refuse(StreamEvent.ErrorMessage error, Entry entry, boolean withdrawn) {
        refused.add(entry);
        StreamSubscription asked = entry.subscription;
        if (entry.revoked) {
            synchronized (leaving) {
                int index = subscriptions.indexOf(entry);
                if (index >= 0) {
                    drop(index);
                }
            }
        }
        StreamEvent.ErrorMessage named = error.refusing(asked);
        owner.deliver(named, this::keepAlive);
        // One the caller has withdrawn since is no reason to end anything.
        if (withdrawn || !owner.endUnlessLive()) {
            return null;
        }
        String message = "The server refused the " + asked.describe() + " subscription (" + named.getCode() + "): " + named.getMessage();
        return new Outcome(0, message, true, new TradersPostStreamException(message, endpoint, named.getCode(), asked), null, true);
    }

    private Instant renewTime(java.time.OffsetDateTime expiresAt) {
        // No end, or one that is not ahead: nothing to renew before it. The gateway closes the connection at the end and the reconnect takes over.
        if (expiresAt == null || !expiresAt.toInstant().isAfter(config.clock.now())) {
            return null;
        }
        // The lead ahead of the end, but never sooner than half the time left or ten seconds from now: a session that lasts less than
        // the lead (or a client clock that runs ahead) must not be renewed in a loop.
        Instant now = config.clock.now();
        Duration left = Duration.between(now, expiresAt.toInstant());
        Duration wait = left.minus(config.renewLead);
        if (wait.compareTo(left.dividedBy(2)) < 0) {
            wait = left.dividedBy(2);
        }
        return now.plus(wait.compareTo(StreamConfig.MINIMUM_RENEW_WAIT) < 0 ? StreamConfig.MINIMUM_RENEW_WAIT : wait);
    }

    private void sendNewSubscriptions(WebSocketConnector.Connection connection) {
        takeLeaving(connection);
        if (!hello) {
            return;
        }
        // Due from now on, written as the allowance lets them: a revoked account is taken out of one that still waits, too.
        for (int i = sent; i < subscriptions.size(); i++) {
            subscriptions.get(i).sentOnce = true;
        }
    }

    private void subscribe(WebSocketConnector.Connection connection, Entry entry) {
        String id = "s" + (++commandCounter);
        awaiting.put(id, entry);
        entry.sentOnce = true;
        entry.sentAccounts = entry.accounts;
        send(connection, entry.subscription.command(id, entry.accounts));
    }

    /** Takes the subscriptions asked to leave out of the list (so a reconnect does not restore them) and tells the server of the ones it has. */
    private void takeLeaving(WebSocketConnector.Connection connection) {
        while (true) {
            Entry leaver;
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
                String id = leaver.serverId;
                leaver.serverId = null;
                if (id != null) {
                    unsubscribing.add(id);
                } else if (awaiting.containsValue(leaver)) {
                    leaver.unsubscribeOnAck = true;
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
            if (item != null && item.generation == mine) {
                if (item.kind == CLOSED || item.kind == FAILED) {
                    return new Outcome(1000, "Closed.", true, null, null, true);
                }
                // A message that was on its way: the server's answer to the close is behind it.
                if (item.kind == TEXT) {
                    connection.request();
                }
            }
        }
        connection.abort();
        return new Outcome(1000, "Closed.", true, null, null, true);
    }

    /** A close that ends the whole stream: the reader is thrown this after the {@code Ended} event. */
    private Outcome failed(int code, String message, boolean stable) {
        return new Outcome(code, message, true, new TradersPostStreamException(message, endpoint, code), null, stable);
    }

    /** What a close code means: which end the stream for good, and which are reconnected. */
    private Outcome ended(int code, String reason) {
        boolean stable = helloAt != null && Duration.between(helloAt, config.clock.now()).compareTo(config.stableAfter) >= 0;
        if (code == 4403 || code == 4400) {
            return failed(code, code == 4403 ? "Access was removed (4403)." : "The server refused a message of the client (4400): this is a bug to report.", stable);
        }
        // Idle: connect again while there is something to watch.
        if (code == 4410 && owner.retire(this)) {
            return new Outcome(code, "The connection was idle (4410): connect again when there is something to watch.", true, null, null, stable);
        }
        if (code == 4409 && !config.reconnectWhenReplaced) {
            return failed(code, "A newer connection replaced this one (4409).", stable);
        }
        return new Outcome(code, reason, false, null, null, stable);
    }
}
