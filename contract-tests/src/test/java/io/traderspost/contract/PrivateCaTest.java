package io.traderspost.contract;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpsConfigurator;
import com.sun.net.httpserver.HttpsServer;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.model.StreamingEndpoint;
import io.traderspost.model.StreamingEndpoints;
import io.traderspost.model.StreamingSession;
import io.traderspost.stream.StreamBuilder;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSession;
import io.traderspost.stream.StreamSubscription;
import java.io.InputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.KeyStore;
import java.security.cert.Certificate;
import java.security.cert.CertificateFactory;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.KeyManagerFactory;
import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.ResourceAccessMode;
import org.junit.jupiter.api.parallel.ResourceLock;

/**
 * A dev stack with a private certificate authority: the REST client and the stream socket both trust that CA, and only that CA, when
 * the {@code HttpClient} is given an {@code SSLContext} that does (the README's way). The CA and the server certificate are made
 * here once for the class, with the JDK's {@code keytool}, and thrown away.
 */
class PrivateCaTest {
    private static final char[] PASSWORD = "changeit".toCharArray();

    private final List<AutoCloseable> toClose = new ArrayList<>();
    private static Path directory;
    private static SSLContext server;
    private static HttpClient trusting;

    @BeforeAll
    static void makeTheAuthority(@TempDir Path temp) throws Exception {
        directory = temp;
        // EC keys: an RSA pair takes a young JVM a second to make.
        keytool("-genkeypair", "-alias", "ca", "-keyalg", "EC", "-keysize", "256", "-dname", "CN=Throwaway CA", "-ext", "bc:c", "-validity", "2", "-keystore", "ca.p12", "-storetype", "PKCS12", "-storepass", "changeit");
        keytool("-genkeypair", "-alias", "server", "-keyalg", "EC", "-keysize", "256", "-dname", "CN=localhost", "-validity", "2", "-keystore", "server.p12", "-storetype", "PKCS12", "-storepass", "changeit");
        keytool("-certreq", "-alias", "server", "-keystore", "server.p12", "-storepass", "changeit", "-file", "server.csr");
        keytool("-gencert", "-alias", "ca", "-keystore", "ca.p12", "-storepass", "changeit", "-infile", "server.csr", "-outfile", "server.pem", "-rfc", "-ext", "san=dns:localhost,ip:127.0.0.1", "-validity", "2");
        keytool("-exportcert", "-alias", "ca", "-keystore", "ca.p12", "-storepass", "changeit", "-rfc", "-file", "dev-ca.pem");

        // The server's key with its chain, put together here: two more keytool runs would do the same.
        KeyStore generated = load("server.p12");
        KeyStore identity = KeyStore.getInstance("PKCS12");
        identity.load(null, null);
        identity.setKeyEntry("server", generated.getKey("server", PASSWORD), PASSWORD, new Certificate[] {certificate("server.pem"), certificate("dev-ca.pem")});
        KeyManagerFactory keys = KeyManagerFactory.getInstance(KeyManagerFactory.getDefaultAlgorithm());
        keys.init(identity, PASSWORD);
        server = SSLContext.getInstance("TLS");
        server.init(keys.getKeyManagers(), null, null);

        // The README's code, as it is: trust the CA in dev-ca.pem and nothing else.
        var certificates = CertificateFactory.getInstance("X.509");
        var trust = KeyStore.getInstance(KeyStore.getDefaultType());
        trust.load(null, null);
        try (InputStream pem = Files.newInputStream(directory.resolve("dev-ca.pem"))) {
            int n = 0;
            for (Certificate certificate : certificates.generateCertificates(pem)) {
                trust.setCertificateEntry("dev-ca-" + n++, certificate);
            }
        }
        var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
        managers.init(trust);
        var tls = SSLContext.getInstance("TLS");
        tls.init(null, managers.getTrustManagers(), null);
        trusting = HttpClient.newBuilder().sslContext(tls).build();
    }

    @AfterEach
    void close() throws Exception {
        for (AutoCloseable closeable : toClose) {
            closeable.close();
        }
    }

    private static KeyStore load(String file) throws Exception {
        KeyStore store = KeyStore.getInstance("PKCS12");
        try (InputStream in = Files.newInputStream(directory.resolve(file))) {
            store.load(in, PASSWORD);
        }
        return store;
    }

    private static Certificate certificate(String file) throws Exception {
        try (InputStream pem = Files.newInputStream(directory.resolve(file))) {
            return CertificateFactory.getInstance("X.509").generateCertificate(pem);
        }
    }

    private static void keytool(String... arguments) throws Exception {
        List<String> command = new ArrayList<>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "keytool").toString());
        // A JVM that lives for a second starts sooner when it does not optimise.
        command.add("-J-XX:TieredStopAtLevel=1");
        command.addAll(List.of(arguments));
        Process process = new ProcessBuilder(command).directory(directory.toFile()).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertEquals(0, process.waitFor(), "keytool " + String.join(" ", arguments) + ": " + output);
    }

    private int apiPort() throws Exception {
        HttpsServer https = HttpsServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        https.setHttpsConfigurator(new HttpsConfigurator(server));
        https.createContext("/v1/account", exchange -> {
            byte[] body = "{\"name\":\"Fake\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            exchange.getResponseBody().write(body);
            exchange.close();
        });
        https.start();
        toClose.add(() -> https.stop(0));
        return https.getAddress().getPort();
    }

    @Test
    void theRestClientTrustsThePrivateCaThroughTheHttpClientItIsGiven() throws Exception {
        int port = apiPort();

        var account = TradersPostClient.builder().token("t").baseUrl("https://localhost:" + port).httpClient(trusting).build().account().get();

        assertEquals("Fake", account.getName());
    }

    @Test
    void withoutTheCaTheCertificateIsRefused() throws Exception {
        int port = apiPort();

        TradersPostConnectionException refused = assertThrows(TradersPostConnectionException.class,
            () -> TradersPostClient.builder().token("t").baseUrl("https://localhost:" + port).build().account().get());

        boolean tls = false;
        for (Throwable cause = refused.getCause(); cause != null; cause = cause.getCause()) {
            tls |= cause instanceof javax.net.ssl.SSLException;
        }
        assertTrue(tls, "the TLS failure is the cause (JDK 11 wraps it in an IOException): " + refused.getCause());
        assertTrue(!refused.isRetryable(), "a certificate that is not trusted is not a failure to repeat");
    }

    private StreamBuilder streamTo(FakeGateway gateway, HttpClient http) {
        return new StreamBuilder(() -> {
            gateway.validTickets.add("tls-ticket");
            return new StreamingSession().subprotocol("traderspost.v1").endpoints(new StreamingEndpoints()
                .market(new StreamingEndpoint().url(gateway.url("localhost")).ticket("tls-ticket")));
        }, null).httpClient(http).backoff(Duration.ofMillis(50), Duration.ofMillis(200), Duration.ZERO);
    }

    private static <T extends StreamEvent> T await(StreamSession session, Class<T> type) throws InterruptedException {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (System.nanoTime() < until) {
            StreamEvent event = session.poll(Duration.ofMillis(100));
            if (type.isInstance(event)) {
                return type.cast(event);
            }
        }
        throw new AssertionError("no " + type.getSimpleName() + " came");
    }

    @Test
    @ResourceLock(value = "stream-threads", mode = ResourceAccessMode.READ)
    void theStreamSocketTrustsThePrivateCaToo() throws Exception {
        FakeGateway gateway = new FakeGateway(server.getServerSocketFactory(), "wss");
        toClose.add(gateway);

        StreamSession stream = streamTo(gateway, trusting).subscribe(StreamSubscription.quotes("AAPL")).open();
        toClose.add(stream);

        await(stream, StreamEvent.Hello.class);
        assertEquals("191.68", await(stream, StreamEvent.QuoteUpdate.class).getQuote().getBid());
    }

    @Test
    @ResourceLock(value = "stream-threads", mode = ResourceAccessMode.READ)
    void theStreamSocketRefusesACertificateOfAnAuthorityItDoesNotTrust() throws Exception {
        FakeGateway gateway = new FakeGateway(server.getServerSocketFactory(), "wss");
        toClose.add(gateway);

        StreamSession stream = streamTo(gateway, HttpClient.newHttpClient()).subscribe(StreamSubscription.quotes("AAPL")).open();
        toClose.add(stream);

        StreamEvent.Reconnecting refused = await(stream, StreamEvent.Reconnecting.class);
        assertTrue(refused.getReason() != null);
        assertEquals(0, gateway.connections, "no WebSocket was ever upgraded");
    }
}
