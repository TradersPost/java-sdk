package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConfigurationException;
import io.traderspost.TradersPostException;
import io.traderspost.model.CreateOrderInput;
import io.traderspost.model.CreateStrategyInput;
import io.traderspost.model.OrderSide;
import io.traderspost.model.OrderType;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import javax.net.ssl.SSLException;
import org.junit.jupiter.api.Test;

/** One call is one request, and a failure after the request left is never said to have changed nothing. */
class OneCallOneRequestTest {
    private static final String ACCOUNT = "9a4c2e17-3d58-4b60-a1f9-7c0e5d8b3a26";

    private static final Consumer<TradersPostClient> CREATE_ORDER = client -> client.orders().create(ACCOUNT,
        new CreateOrderInput().symbol("AAPL").side(OrderSide.BUY).orderType(OrderType.MARKET).quantity("10")).execute();
    private static final Consumer<TradersPostClient> CANCEL_ORDER = client -> client.orders().cancel(ACCOUNT, "order-1").execute();
    private static final Consumer<TradersPostClient> CREATE_STRATEGY = client -> client.strategies().create(new CreateStrategyInput().name("x")).execute();

    /** Answers the first request of a connection, then reads the next one and closes without a word; counts every request. */
    private static void dropsTheSecondRequest(ServerSocket server, AtomicInteger received) {
        Thread thread = new Thread(() -> {
            while (!server.isClosed()) {
                try {
                    Socket socket = server.accept();
                    Thread connection = new Thread(() -> serve(socket, received));
                    connection.setDaemon(true);
                    connection.start();
                } catch (IOException closed) {
                    return;
                }
            }
        });
        thread.setDaemon(true);
        thread.start();
    }

    private static void serve(Socket socket, AtomicInteger received) {
        try (socket) {
            InputStream in = socket.getInputStream();
            while (readRequest(in)) {
                if (received.incrementAndGet() == 2) {
                    return;
                }
                socket.getOutputStream().write("HTTP/1.1 500 Internal Server Error\r\nContent-Type: application/problem+json\r\nContent-Length: 2\r\n\r\n{}".getBytes(StandardCharsets.US_ASCII));
                socket.getOutputStream().flush();
            }
        } catch (IOException gone) {
            // The client closed the connection.
        }
    }

    private static boolean readRequest(InputStream in) throws IOException {
        ByteArrayOutputStream head = new ByteArrayOutputStream();
        while (!head.toString(StandardCharsets.US_ASCII).endsWith("\r\n\r\n")) {
            int next = in.read();
            if (next < 0) {
                return false;
            }
            head.write(next);
        }
        for (String line : head.toString(StandardCharsets.US_ASCII).split("\r\n")) {
            if (line.toLowerCase(java.util.Locale.ROOT).startsWith("content-length:")) {
                in.readNBytes(Integer.parseInt(line.substring(15).trim()));
            }
        }
        return true;
    }

    private static void sentOncePerCall(Consumer<TradersPostClient> write) throws IOException {
        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            AtomicInteger received = new AtomicInteger();
            dropsTheSecondRequest(server, received);
            TradersPostClient client = TradersPostClient.builder().token("t").baseUrl("http://127.0.0.1:" + server.getLocalPort()).timeout(Duration.ofSeconds(10)).build();

            assertThrows(TradersPostException.class, () -> write.accept(client));
            TradersPostException dropped = assertThrows(TradersPostException.class, () -> write.accept(client));

            assertEquals(2, received.get(), "requests sent by two calls");
            assertTrue(dropped.isOutcomeUnknown());
            assertFalse(dropped.isRetryable());
        }
    }

    @Test
    void anOrderOnAReusedConnectionThatDiesIsNotSentAgain() throws IOException {
        sentOncePerCall(CREATE_ORDER);
    }

    @Test
    void aCancelOnAReusedConnectionThatDiesIsNotSentAgain() throws IOException {
        sentOncePerCall(CANCEL_ORDER);
    }

    @Test
    void aWriteOnAReusedConnectionThatDiesIsNotSentAgain() throws IOException {
        sentOncePerCall(CREATE_STRATEGY);
    }

    /** A TLS failure that is not the handshake can come while the answer is awaited: nothing says what the server did. */
    @Test
    void aTlsFailureAfterTheHandshakeLeavesTheOutcomeOfAWriteUnknown() {
        FakeHttpClient http = new FakeHttpClient().fail(new SSLException("Connection reset"));
        TradersPostClient client = TradersPostClient.builder().token("t").baseUrl("http://localhost").httpClient(http).build();

        TradersPostException error = assertThrows(TradersPostException.class, () -> CREATE_ORDER.accept(client));

        assertTrue(error.isOutcomeUnknown());
        assertFalse(error.isRetryable());
    }

    @Test
    void aTokenThatCannotBeSentInAHeaderIsRefusedWithoutShowingIt() {
        TradersPostException error = assertThrows(TradersPostConfigurationException.class, () -> TradersPostClient.builder().token("secret\ntoken").build().account().get());

        assertFalse(error.getMessage().contains("secret"));
    }
}
