package io.traderspost.stream;

import io.traderspost.TradersPostConfigurationException;
import io.traderspost.internal.RetryAfter;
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

/**
 * {@link WebSocketConnector} over {@code java.net.http.WebSocket}. What it takes care of, because the JDK leaves it to the program:
 * the demand ({@code request(1)} after the open, for every control frame and every fragment; for a whole message only when the stream asks
 * for the next, which is what stops the reading while the consumer is behind), fragments put together, one {@code sendText} in flight at a
 * time, and no callback after {@code abort()}.
 */
final class JdkWebSocketConnector implements WebSocketConnector {
    /** The largest message a socket takes; the gateway splits what it sends far below this. */
    private static final int MAX_MESSAGE_BYTES = 1 << 20;

    private final HttpClient http;

    JdkWebSocketConnector(HttpClient http) {
        if (http != null && http.followRedirects() != HttpClient.Redirect.NEVER) {
            throw new TradersPostConfigurationException("The HttpClient of a stream must not follow redirects (HttpClient.Redirect.NEVER): the ticket is only for the address of its session.");
        }
        this.http = http != null ? http : HttpClient.newHttpClient();
    }

    @Override
    public Connection connect(URI url, String subprotocol, String ticket, Handler handler, Duration timeout) throws IOException, InterruptedException {
        Listener listener = new Listener(handler);
        CompletableFuture<WebSocket> opening = http.newWebSocketBuilder()
            .header("Authorization", "Bearer " + ticket)
            .subprotocols(subprotocol)
            .connectTimeout(timeout)
            .buildAsync(url, listener);
        try {
            WebSocket opened = opening.get(timeout.toMillis() + 5000, TimeUnit.MILLISECONDS);
            return new JdkConnection(opened);
        } catch (ExecutionException failure) {
            throw refused(failure.getCause());
        } catch (InterruptedException interrupted) {
            abandon(opening, listener);
            throw interrupted;
        } catch (TimeoutException late) {
            abandon(opening, listener);
            throw new StreamConnectException("The WebSocket did not open in time.", late);
        }
    }

    /**
     * Nobody waits for this socket any more: it is aborted once it opens. The handshake is not cancelled, as before Java 16 that only drops
     * the future and leaves the connection open with nothing to close it; the connect timeout ends one that is never answered.
     */
    private static void abandon(CompletableFuture<WebSocket> opening, Listener listener) {
        listener.abandoned = true;
        opening.thenAccept(WebSocket::abort);
    }

    private static IOException refused(Throwable cause) {
        if (cause instanceof WebSocketHandshakeException) {
            HttpResponse<?> response = ((WebSocketHandshakeException) cause).getResponse();
            Duration retryAfter = RetryAfter.of(response.headers());
            return new StreamConnectException("The server refused the WebSocket handshake: HTTP " + response.statusCode() + ".", response.statusCode(), retryAfter, null);
        }
        return new StreamConnectException("Could not open the WebSocket: " + cause.getClass().getSimpleName() + ".", cause);
    }

    private static final class Listener implements WebSocket.Listener {
        private final Handler handler;
        private final StringBuilder fragments = new StringBuilder();
        private int bytes;
        private volatile boolean abandoned;

        Listener(Handler handler) {
            this.handler = handler;
        }

        @Override
        public void onOpen(WebSocket webSocket) {
            if (abandoned) {
                webSocket.abort();
                return;
            }
            webSocket.request(1);
        }

        @Override
        public CompletionStage<?> onText(WebSocket webSocket, CharSequence data, boolean last) {
            bytes += utf8Length(data);
            if (bytes > MAX_MESSAGE_BYTES) {
                fragments.setLength(0);
                webSocket.abort();
                handler.onError(new IOException("A WebSocket message was larger than " + MAX_MESSAGE_BYTES + " bytes."));
                return null;
            }
            fragments.append(data);
            if (!last) {
                webSocket.request(1);
                return null;
            }
            String text = fragments.toString();
            fragments.setLength(0);
            bytes = 0;
            // No demand here: the JDK does not wait for the stage a listener returns, so only Connection.request() holds it back.
            handler.onText(text);
            return null;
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

    /** The bytes of {@code text} on the wire; a surrogate pair, which a fragment may split, counts two for each half. */
    private static int utf8Length(CharSequence text) {
        int length = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            length += c < 0x80 ? 1 : c < 0x800 || Character.isSurrogate(c) ? 2 : 3;
        }
        return length;
    }

    private static final class JdkConnection implements Connection {
        private final WebSocket socket;
        private CompletableFuture<Void> tail = CompletableFuture.completedFuture(null);

        JdkConnection(WebSocket socket) {
            this.socket = socket;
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
            socket.request(1);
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
