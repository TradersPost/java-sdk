package io.traderspost.stream;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpResponse;
import java.net.http.WebSocket;
import java.net.http.WebSocketHandshakeException;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

/**
 * {@link WebSocketConnector} over {@code java.net.http.WebSocket}. What it takes care of, because the JDK leaves it to the program:
 * the demand ({@code request(1)} after the open, for every control frame, for every fragment and for every message, whose pace is kept by
 * the stage the listener returns until the stream asks for the next), fragments put together, one {@code sendText} in flight at a time, and no callback after {@code abort()}.
 */
final class JdkWebSocketConnector implements WebSocketConnector {
    private final HttpClient http;

    JdkWebSocketConnector(HttpClient http) {
        this.http = http != null ? http : HttpClient.newHttpClient();
    }

    @Override
    public Connection connect(URI url, String subprotocol, String ticket, Handler handler, Duration timeout) throws IOException, InterruptedException {
        AtomicReference<WebSocket> socket = new AtomicReference<>();
        AtomicReference<CompletableFuture<Void>> pending = new AtomicReference<>();
        CompletableFuture<WebSocket> opening = http.newWebSocketBuilder()
            .header("Authorization", "Bearer " + ticket)
            .subprotocols(subprotocol)
            .connectTimeout(timeout)
            .buildAsync(url, new Listener(socket, handler, pending));
        try {
            WebSocket opened = opening.get(timeout.toMillis() + 5000, TimeUnit.MILLISECONDS);
            return new JdkConnection(opened, pending);
        } catch (ExecutionException failure) {
            throw refused(failure.getCause());
        } catch (TimeoutException late) {
            opening.cancel(true);
            throw new StreamConnectException("The WebSocket did not open in time.", late);
        }
    }

    private static IOException refused(Throwable cause) {
        if (cause instanceof WebSocketHandshakeException) {
            HttpResponse<?> response = ((WebSocketHandshakeException) cause).getResponse();
            Duration retryAfter = response.headers().firstValue("Retry-After").map(JdkWebSocketConnector::seconds).orElse(null);
            return new StreamConnectException("The server refused the WebSocket handshake: HTTP " + response.statusCode() + ".", response.statusCode(), retryAfter, null);
        }
        return new StreamConnectException("Could not open the WebSocket: " + cause.getClass().getSimpleName() + ".", cause);
    }

    private static Duration seconds(String text) {
        try {
            return Duration.ofSeconds(Math.max(0, Long.parseLong(text.trim())));
        } catch (NumberFormatException notSeconds) {
            return null;
        }
    }

    private static final class Listener implements WebSocket.Listener {
        private final AtomicReference<WebSocket> socket;
        private final Handler handler;
        private final AtomicReference<CompletableFuture<Void>> pending;
        private final StringBuilder fragments = new StringBuilder();

        Listener(AtomicReference<WebSocket> socket, Handler handler, AtomicReference<CompletableFuture<Void>> pending) {
            this.socket = socket;
            this.handler = handler;
            this.pending = pending;
        }

        @Override
        public void onOpen(WebSocket webSocket) {
            socket.set(webSocket);
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            fragments.append(data);
            if (!last) {
                webSocket.request(1);
                return null;
            }
            String text = fragments.toString();
            fragments.setLength(0);
            // The pace of the consumer is kept by the stage this returns (the JDK calls onText again only when it completes, which is
            // Connection.request()), and not by withholding demand: the JDK loses the end of a connection that arrives while it has no
            // demand, so a dropped socket would go unnoticed. The demand is asked for here, so there is always one outstanding.
            CompletableFuture<Void> consumed = new CompletableFuture<>();
            pending.set(consumed);
            webSocket.request(1);
            handler.onText(text);
            return consumed;
        }

        @Override
        public CompletionStage<?> onBinary(WebSocket webSocket, java.nio.ByteBuffer data, boolean last) {
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onPing(WebSocket webSocket, java.nio.ByteBuffer message) {
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onPong(WebSocket webSocket, java.nio.ByteBuffer message) {
            webSocket.request(1);
            return null;
        }

        @Override
        public CompletionStage<?> onClose(WebSocket webSocket, int statusCode, String reason) {
            handler.onClose(statusCode, reason);
            return null;
        }

        @Override
        public void onError(WebSocket webSocket, Throwable error) {
            handler.onError(error);
        }
    }

    private static final class JdkConnection implements Connection {
        private final WebSocket socket;
        private final AtomicReference<CompletableFuture<Void>> pending;
        private CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);

        JdkConnection(WebSocket socket, AtomicReference<CompletableFuture<Void>> pending) {
            this.socket = socket;
            this.pending = pending;
        }

        @Override
        public String getSubprotocol() {
            return socket.getSubprotocol();
        }

        @Override
        public synchronized CompletableFuture<Void> sendText(String text) {
            CompletableFuture<Void> sent = tail.handle((done, failure) -> null).thenCompose(ignored -> socket.sendText(text, true)).thenApply(ignored -> null);
            tail = sent;
            return sent;
        }

        @Override
        public void request() {
            CompletableFuture<Void> consumed = pending.getAndSet(null);
            if (consumed != null) {
                consumed.complete(null);
            }
        }

        @Override
        public void sendClose(int code, String reason) {
            socket.sendClose(code, reason);
        }

        @Override
        public void abort() {
            socket.abort();
        }
    }
}
