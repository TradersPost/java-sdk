package io.traderspost.stream;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;

/**
 * Opens the WebSocket of a stream. The default one is built on {@code java.net.http.WebSocket} (see {@link #jdk(HttpClient)}); a test
 * passes a fake one to {@link StreamBuilder#connector(WebSocketConnector)} to run a stream with no network.
 *
 * <p>The contract is pull based, as the JDK's: the connector hands the handler one complete text message at a time and sends the next
 * only after {@link Connection#request()} was called, so the stream itself decides how fast it reads.
 *
 * <p><b>The seam for tests and custom hosts.</b> This interface is the only place the stream touches the network. Implement it to
 * run a stream against a fake (with {@link StreamBuilder#clock(StreamClock)} no real time passes either), or to connect some other way
 * (a SOCKS proxy, a pinned certificate, another WebSocket library). A test double needs five behaviours: {@code connect} returns a
 * {@link Connection} whose {@link Connection#getSubprotocol()} is the one offered ({@code traderspost.v1}); the handler then gets the
 * {@code hello} text (it may be delivered before {@code connect} returns, so be ready), and one message per {@link Connection#request()};
 * {@code sendText} records what the stream sends (the subscribe, ping and reauthorize commands, as JSON); {@code onClose(4403, ...)}
 * and the other close codes drive the reconnect rules; refuse a handshake by throwing {@link StreamConnectException}. To move the
 * sockets to another host while keeping the JDK transport, use {@link StreamBuilder#gatewayUrl(String)} instead of a connector. The
 * ticket is a credential: never log it.
 *
 * <pre>{@code
 * StreamSession stream = client.stream().quotes("AAPL")
 *     .connector((url, subprotocol, ticket, handler, timeout) -> myFakeConnection(handler))
 *     .clock(fakeClock)
 *     .open();
 * }</pre>
 */
public interface WebSocketConnector {
    /** What the connection tells the stream. Called on the connector's own threads: do not block. */
    interface Handler {
        /**
         * A complete text message arrived (fragments already put together). No other arrives until {@link Connection#request()}.
         *
         * @param text the message
         */
        void onText(String text);

        /**
         * The server closed the socket, with this code and reason.
         *
         * @param code the close code
         * @param reason the reason
         */
        void onClose(int code, String reason);

        /**
         * The socket failed (it dropped without a close).
         *
         * @param error what failed
         */
        void onError(Throwable error);
    }

    /** An open socket. */
    interface Connection {
        /**
         * The subprotocol the server chose.
         *
         * @return the subprotocol, or an empty text
         */
        String getSubprotocol();

        /**
         * Sends a text message. Calls are put in order: one is in flight at a time.
         *
         * @param text the message
         * @return a future that completes when it was sent
         */
        CompletableFuture<Void> sendText(String text);

        /** Lets the next message be delivered to the handler. */
        void request();

        /**
         * Starts a normal close: sends the close frame and keeps reading until the server answers.
         *
         * @param code the close code
         * @param reason the reason
         */
        void sendClose(int code, String reason);

        /** Drops the connection now. No handler method is called afterwards. */
        void abort();
    }

    /**
     * Opens a socket and returns when the handshake is done.
     *
     * @param url the address, as the session gives it
     * @param subprotocol the subprotocol to offer
     * @param ticket the ticket to send as {@code Authorization: Bearer} (never log it)
     * @param handler where the socket's messages go
     * @param timeout how long the connection may take
     * @return the open socket
     * @throws IOException when the socket cannot be opened; a {@link StreamConnectException} for a handshake the server refused
     * @throws InterruptedException when the waiting thread is interrupted
     */
    Connection connect(URI url, String subprotocol, String ticket, Handler handler, Duration timeout) throws IOException, InterruptedException;

    /**
     * The connector over {@code java.net.http.WebSocket}, which needs no dependency.
     *
     * @param httpClient the client to use (proxy, TLS), or null for a default one
     * @return the connector
     */
    static WebSocketConnector jdk(HttpClient httpClient) {
        return new JdkWebSocketConnector(httpClient);
    }
}
