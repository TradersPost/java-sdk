import com.sun.net.httpserver.HttpServer;
import io.traderspost.AuthorizationRequest;
import io.traderspost.OAuth;
import io.traderspost.Scope;
import io.traderspost.TokenSet;
import io.traderspost.TradersPostClient;
import io.traderspost.TradersPostConnectionException;
import io.traderspost.TradersPostOAuthException;
import io.traderspost.TradersPostTimeoutException;
import java.io.IOException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.time.Duration;

/** The web-callback flow, end to end, against a stub server on this machine: no real credentials, nothing leaves the computer. */
public class Main {
    private static final String REDIRECT_URI = "https://app.example/callback";

    public static void main(String[] args) throws IOException {
        // A stand-in for the authorization server. A real app uses the default address and its own client id.
        HttpServer stub = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
        stub.createContext("/oauth/token", exchange -> {
            exchange.getRequestBody().readAllBytes();
            byte[] answer = "{\"access_token\":\"fake-access\",\"token_type\":\"Bearer\",\"expires_in\":3600,\"refresh_token\":\"fake-refresh\",\"scope\":\"read:account read:trading\"}".getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, answer.length);
            exchange.getResponseBody().write(answer);
            exchange.close();
        });
        stub.start();
        String server = "http://127.0.0.1:" + stub.getAddress().getPort();

        try {
            // 1. Make the helpers with the app. They need no token and no client.
            OAuth oauth = OAuth.builder()
                .baseUrl(server)
                .clientId("fake-client-id")
                .authorizationEndpoint(server + "/oauth/authorize")
                .timeout(Duration.ofSeconds(10))
                .build();

            // 2. Build the authorization request. Keep the state and the code verifier in the person's session on your server.
            AuthorizationRequest request = oauth.newAuthorizationRequest(REDIRECT_URI, Scope.defaults());
            System.out.println("Send the person to " + request.getUrl());

            // 3. The person approves and is sent back with a code, the state and the issuer of the server (here, made up).
            String redirect = REDIRECT_URI + "?code=fake-code&state=" + URLEncoder.encode(request.getState(), StandardCharsets.UTF_8)
                + "&iss=" + URLEncoder.encode(server, StandardCharsets.UTF_8);

            // 4. Read the redirect: it gives the code only for this sign-in and this server.
            String code = OAuth.parseCallback(redirect, request.getState(), server);

            // 5. Trade the code for tokens.
            TokenSet tokens = oauth.exchange(code, REDIRECT_URI, request.getCodeVerifier());

            // 6. Use the access token as the token of a client.
            try (TradersPostClient client = TradersPostClient.builder().token(tokens.getAccessToken()).build()) {
                System.out.println("Signed in with " + tokens.getScopes() + "; a client is ready: " + (client != null));
            }

            // 7. Renew when it is (nearly) expired. The margin here is two hours, so the fake token (3600 seconds) takes the refresh
            // path; a real app uses a minute or so. The refresh token is replaced at each renewal: store the new one.
            if (tokens.expired(Duration.ofHours(2)) && tokens.getRefreshToken() != null) {
                tokens = oauth.refresh(tokens.getRefreshToken());
                System.out.println("Renewed, with " + tokens.getScopes());
            }
        } catch (TradersPostOAuthException error) {
            // The server's refusal (invalid_grant, access_denied...), or a redirect that is not the answer to this request.
            System.out.println("Refused: " + error.getCode() + ": " + error.getDescription());
            throw error;
        } catch (TradersPostConnectionException | TradersPostTimeoutException error) {
            // The server could not be reached, or did not answer in time.
            System.out.println("Not reached: " + error.getMessage());
            throw error;
        } finally {
            stub.stop(0);
        }
    }
}
