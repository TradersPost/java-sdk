# TradersPost Java SDK

The Java client for the [TradersPost API](https://docs.traderspost.io). Use it to
read and change your account, strategies, subscriptions, orders and positions from Java code.

| Property | Value |
|---|---|
| Package | Maven artifact `io.traderspost:traderspost-sdk` (packages `io.traderspost` for the client and its errors, `io.traderspost.model` for the data, `io.traderspost.stream` for streaming) |
| Requires | Java 11 or newer (the client uses `java.net.http`); built and tested on JDK 11 and 21 |
| API | `https://api.traderspost.io`, version 1 (`/v1`) |
| Status | **Preview.** Version 0.5.0 is published to Maven Central. |

## Install

Requires JDK 11 or newer. With Maven:

```xml
<dependency>
  <groupId>io.traderspost</groupId>
  <artifactId>traderspost-sdk</artifactId>
  <version>0.5.0</version>
</dependency>
```

With Gradle:

```kotlin
implementation("io.traderspost:traderspost-sdk:0.5.0")
```

## Authentication

Every call sends `Authorization: Bearer <token>`. A token is one of:

- a **personal API token**, made in your account settings, for your own account;
- an **OAuth access token**, which a trader's approval gives your app, for the accounts that approved it.

A token acts for one account and carries the scopes it was given. Live trading needs `write:trading:live`; the default scopes
cover reading, configuration and paper trading. Keep tokens out of source control: read them from the environment. When you
pass no token, `TradersPostClient.builder().build()` reads `TRADERSPOST_TOKEN`; with neither, building the client throws a `TradersPostConfigurationException`,
and no call ever sends an empty bearer.

**The default API is production.** Unless you point it elsewhere with `baseUrl(...)`, the client talks to `https://api.traderspost.io`, and a token for a live account trades with real money: set it before you run an example against a
development or staging host, or the token goes to production. The only environment variable the client reads for its
settings is `TRADERSPOST_TOKEN`: no variable changes the address, so a stray one cannot send your token to another server.
A token without `write:trading:live` cannot place a live order whatever the address.

## Sign in with OAuth

An app that acts for other people asks each person to approve it instead of asking for their tokens: the OAuth 2.1 authorization code
flow with PKCE (`S256`), which the API supports with refresh tokens and apps that register themselves. The result is an OAuth access
token for [Authentication](#authentication): the account of the person who approved, and the scopes they approved.
`OAuth` has one call for each step and needs neither a token nor a client. It sends nothing for the steps that need no server.

1. **Make the helpers** with your app: `OAuth.builder().clientId(clientId).build()`. An app is a client id you registered (`oauth.register(name, redirectUris)`), or the
   `https` address of a file it hosts (`ClientMetadataDocument` writes it). A server other than production says where its sign-in
   page is: read it with `oauth.discover()` and give it to the helpers with `OAuth.builder().withMetadata(metadata)`. Reading it checks that
   the server's `issuer` is exactly the address you asked, character for character. The helpers use `https` for every address; plain
   `http` is accepted only for `localhost`, `127.0.0.1` and `[::1]`.
2. **Build the authorization request** with `oauth.newAuthorizationRequest(redirectUri, scopes)`: the address to send the person to, the redirect address you
   registered, and the scopes you ask for (`Scope` and `Scope.defaults()`; leave them out and the request names none, which the API reads as the
   two read scopes only; the helpers' default set, which you pass yourself, is read, configuration, paper trading and the two streams,
   never live trading). It returns `getUrl()`, `getState()` and `getCodeVerifier()`. Keep the state and the
   code verifier on your server, in the person's session, **never in the address or the browser**.
3. **Send the person to the address.** They sign in to TradersPost and approve or refuse.
4. **Read the redirect** with `OAuth.parseCallback(callbackUrl, state, issuer)`: it gives the code only when the state is the one you kept and the answer
   comes from the authorization server you asked (the `iss` of RFC 9207). A redirect that repeats `state`, `iss` or `code` is refused.
   When the person said no, or anything is wrong, it raises `TradersPostOAuthException`, and the code is not used.
5. **Trade the code for tokens** with `oauth.exchange(code, redirectUri, codeVerifier)` and the code verifier. A code works once: using it twice is an
   `invalid_grant` that also revokes the tokens it gave. If the call ends without an answer (a connection or timeout error, or a call
   you cancelled or aborted), or with an answer that cannot be used (a proxy's 5xx, not JSON, too large), the server may already have
   spent the code: start the sign-in again rather than send it twice.
6. **Use the access token** as the token of the client, where you would pass a personal API token ([Authentication](#authentication)).
7. **Renew it** with `oauth.refresh(refreshToken)` before it ends (`tokens.expired(margin)` says when). The refresh token changes at each renewal:
   **store the new one**, and keep the tokens like passwords. A renewal may ask for fewer scopes than the approval gave, never more.
   A renewal that ends without an answer (a connection or timeout error, or a call you cancelled or aborted), or with an answer that
   cannot be used (a proxy's 5xx, not JSON, too large), may already have spent the old refresh token, and sending a spent one again
   revokes the whole grant: sign the person in again instead of retrying with it.
   A program that renews by itself (a token provider) therefore forgets the refresh token before it sends it, and keeps the new tokens in
   memory before it stores them, so a failure of either step never sends a spent token. It lets a renewal that has started finish and
   keeps its tokens, also when the caller that needed them gives up or the program is about to end.
   Programs that share one stored token need a lock that all of them take. Under it, each reads the stored tokens again and renews only
   if those have expired. It stores them **without** the refresh token before it sends it, so none is there to be sent twice, and stores
   the new tokens before it lets the lock go. If the renewal fails, it puts the old token back and never sends it again itself: another
   program, or a restart, may try it once. A program that finds no refresh token signs the person in again.

The tokens come back as `TokenSet`. The SDK does not store them, does not renew them by itself and does not listen for the
redirect: your app does, in the way its kind of app does it (a web page, a command line tool on a loopback address, a private-use
address scheme on a phone). Printing a `TokenSet` or turning it into JSON leaves the
tokens out on purpose, so store the access token, the refresh token, the expiry and the scopes yourself
(in an encrypted store, like a password) and rebuild the `TokenSet` from them with `new TokenSet(accessToken, "Bearer", refreshToken, scopes, expiresAt)`.

**A server-side app with a secret** (a confidential app) passes it to the helpers (`OAuth.builder().clientSecret(secret)`, with `.clientAuth(ClientAuthMethod.CLIENT_SECRET_BASIC)` for HTTP Basic), which send it in the body of the
token request, or as HTTP Basic when you choose that: never both. Keep the secret out of source control, as for a token. A public app (a program people
install, a single-page app) has no secret and relies on PKCE.

**Errors.** Every refusal of an OAuth endpoint is `TradersPostOAuthException`, and it is not an error of a call of the API. It carries
`getCode()`, `getDescription()`, `getStatus()`, `getRetryAfter()` and `getChallenge()`: `invalid_grant` (a code or refresh token that is used, expired or revoked: sign the person in again),
`invalid_client` (a wrong secret), `invalid_scope`, `invalid_target`, and `temporarily_unavailable` with the wait it asks for when the
token endpoint's limit of 30 requests a minute for each app and address is passed. A server that cannot be reached is the connection or
timeout error of the SDK, as for any call. The helpers never follow a redirect, because a token request carries a secret: an answer that is
a redirect is a `bad_response`. If you give the helpers your own HTTP client, it must not follow redirects either.

```java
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
```

[`examples/oauth-sign-in/src/main/java/Main.java`](examples/oauth-sign-in/src/main/java/Main.java) is compiled by CI.

### Keeping the access token fresh

An access token lasts about an hour. Give the client a **token provider** instead of a fixed token, and a program or a stream that runs longer
keeps working. The client asks it before every request and before every streaming session is opened (the first connection, a renewal, a
reconnect), caches nothing and refreshes nothing itself. The provider below has a thread of its own that only `close()` ends, and the program
does not end before it, so keep the provider in a variable and close it:
`try (CurrentToken provider = new CurrentToken(oauth, tokens, save); TradersPostClient client = TradersPostClient.builder().tokenProvider(provider).build()) { ... }`.

```java
import java.util.concurrent.*;
import java.util.function.*;

final class CurrentToken implements Supplier<String>, AutoCloseable {
    // A refresh runs here: no interrupt of a caller or of a closing stream reaches it, so its answer is not lost.
    private final ExecutorService refreshes = Executors.newSingleThreadExecutor();
    private Future<String> current; // shared by every call that needs a token
    private final OAuth oauth;
    private final Consumer<TokenSet> save;
    private TokenSet tokens;
    private String unsent; // the refresh token that was never sent, or null

    CurrentToken(OAuth oauth, TokenSet tokens, Consumer<TokenSet> save) {
        this.oauth = oauth;
        this.save = save;
        this.tokens = tokens;
        this.unsent = tokens.getRefreshToken();
    }

    @Override
    public String get() {
        Future<String> token;
        synchronized (this) {
            if (current == null || current.isDone()) {
                current = refreshes.submit(this::accessToken);
            }
            token = current;
        }
        try {
            return token.get();
        } catch (InterruptedException interrupted) { // only the wait ends, and nothing is sent with this token
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the access token.", interrupted);
        } catch (ExecutionException failed) {
            throw new IllegalStateException(failed.getCause().getMessage(), failed.getCause());
        }
    }

    // Only the refresh thread runs this.
    private String accessToken() {
        if (tokens.expired(Duration.ofSeconds(60))) {
            String spent = unsent;
            if (spent == null) {
                throw new IllegalStateException("Sign in again: there is no refresh token that is safe to send.");
            }
            unsent = null; // never sent twice
            tokens = oauth.refresh(spent); // in memory first
            unsent = tokens.getRefreshToken();
            try {
                save.accept(tokens);
            } catch (RuntimeException error) {
                System.err.println("The new tokens are not stored: " + error);
            }
        }
        return tokens.getAccessToken();
    }

    // Before the program ends: a refresh that is still running holds the only copy of the new tokens.
    @Override
    public void close() {
        refreshes.shutdown();
        Future<String> running;
        synchronized (this) {
            running = current;
        }
        if (running == null) {
            return;
        }
        try {
            running.get(1, TimeUnit.MINUTES);
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt(); // the thread is no daemon: the program still waits for it when main returns
        } catch (ExecutionException | TimeoutException failed) {
            System.err.println("The access token was not renewed: " + failed);
        }
    }
}
```

**Never send a refresh token twice.** Each one works once, and using a spent one revokes the whole sign-in. So the class forgets it before it
sends it (a refresh that fails may have spent it: the person signs in again), and keeps the new tokens in memory before it stores them (a
store that fails leaves the program with the good ones). Close it after the client (in `try`-with-resources, declare it first), so the program
waits for a refresh that is still running.

The refresh thread covers one process: programs that share a store take a lock of their own, as the renewal step above describes. An
interrupt ends `refresh` at once, which is why the class runs it on a thread of its own.

## Quick start

```java
import io.traderspost.TradersPostClient;
import io.traderspost.model.Strategy;

public class Main {
    public static void main(String[] args) {
        var client = TradersPostClient.builder()
            .token(System.getenv("TRADERSPOST_TOKEN"))
            .build();

        var strategies = client.strategies()
            .list()
            .owned(true)
            .execute();

        for (Strategy strategy : strategies.getData()) {
            System.out.println(strategy.getName());
        }
    }
}
```

[`examples/quickstart/src/main/java/Main.java`](examples/quickstart/src/main/java/Main.java) is this snippet, and CI compiles it.
[`examples/dry-run-order/src/main/java/Main.java`](examples/dry-run-order/src/main/java/Main.java) previews an order and handles the error.

## The client

`TradersPostClient` is the entry point. It has one accessor per group of the API (`account()`, `brokers()`, `connectionAccounts()`, `connections()`, `options()`, `orders()`, `positions()`, `quotes()`, `signals()`, `strategies()`, `streaming()`, `subscriptions()`, `tickers()` and `trades()`) with one method per operation, named for what it does: the name the `tp` command line gives the operation.

Required parameters are arguments; the optional ones (filters, `limit`, your own `Idempotency-Key`) are set by name on the request the
method returns, which `execute()` sends. A call answers the model of the result and throws nothing you have to declare:

```java
var client = TradersPostClient.builder().build();

client.account().get();                                          // the account of the token
client.strategies().list().owned(true).limit(10).execute();      // one page of strategies
client.strategies().get(strategyId);                             // one strategy
client.strategies().enable(strategyId).execute();                // a write: answers what it did
client.orders().list(accountId).execute();
```

Each accessor answers an interface (`TradersPostClient.StrategiesResource`...).

Each request is a public class of its own in `io.traderspost`, named after the group and the call: `OrdersCancelRequest`, `StrategiesListRequest`, and `OrdersPreviewCreateRequest` for a preview. Its constructor is not public: the resource methods make it. To test code that takes a request, mock the class.

The generated plumbing under `io.traderspost.internal` is not exported by the library's `module-info.java`, so a modular application cannot see it, and the Javadoc does not list it. Java cannot hide a public class from code on the class path: there the package name is the only boundary, and nothing in it is supported.

**Clearing a setting.** A nullable optional field of a request has three states: never set, it is left out; set to `null`, it is sent as `null`, which clears it; set to a value, it is sent as that value. So pass `null` only when you mean to clear.

```java
client.strategies().update(strategyId)
    .body(new UpdateStrategyInput()
        .quantityCalculationMethod(QuantityCalculationMethod.AMOUNT_PER_POSITION)
        .amountPerPosition("1000")
        .quantity((String) null))     // "quantity": null
    .execute();
```

In an order (`CreateOrderInput`, `ModifyOrderInput`) `null` says nothing: it is left out, so a repeat with the same idempotency key is the same request. The models use `jackson-databind-nullable`; an `ObjectMapper` of your own that writes or reads them needs its `JsonNullableModule` (`findAndRegisterModules()` finds it).

## Configuration

```java
var client = TradersPostClient.builder()
    .token(System.getenv("TRADERSPOST_TOKEN"))   // default: the TRADERSPOST_TOKEN environment variable
    .baseUrl("https://api.traderspost.io")       // default
    .timeout(Duration.ofSeconds(30))             // default: how long one attempt may take for the whole answer, headers and body
    .httpClient(myHttpClient)                    // your java.net.http.HttpClient: proxy, executor, TLS, or a fake
    .userAgentSuffix("my-bot/1.2")               // appended to User-Agent: traderspost-java/<version>
    .build();
```

`tokenProvider(supplier)` takes the place of `token(...)` for a token that changes while the client lives (see [keeping the access token
fresh](#keeping-the-access-token-fresh)). Set one of the two: both, or neither and no `TRADERSPOST_TOKEN`, is a `TradersPostConfigurationException`.
When the supplier throws or answers nothing, the call fails with that exception (what it threw is its cause) before anything is sent.
The `timeout` does not cover the supplier: one that blocks holds the call, so give it a time limit of its own.

`new TradersPostClient(token)` is the same with the defaults. `baseUrl` must be an `http` or `https` URL with a host (and is
production when you do not set it): anything else throws a `TradersPostConfigurationException` from `build()`, not from the first
call.

The same in every SDK:

- **Token.** Pass it as `.token(...)`, or set `TRADERSPOST_TOKEN`; [Authentication](#authentication) says what happens with neither.
- **Production by default.** The client calls `https://api.traderspost.io` unless you set `.baseUrl(...)`; [Another environment](#another-environment-development-and-testing) shows the options and the opt-in helper that read an address.
- **Gateway.** `.gatewayUrl(...)` moves the streams only (a path on it, such as a proxy at `/tp`, is kept in front of the stream path); left out, a stream connects to the address its streaming session names. The ticket is sent to that host: name only one you trust.
- **Timeout.** 30 seconds by default, for the headers and the body of one request.
- **Sharing.** The client is immutable and safe to share between threads: make one and reuse it. It is `AutoCloseable`: `close()` closes the streams the client opened, then ends the threads of the `HttpClient` the SDK made for itself on JDK 21 and later (an `HttpClient` you passed in is yours to close).

## Types

Requests and answers are typed models. In every SDK ids are strings (a broker's order id is not a UUID: pass a model's `id` back as it
is), decimal amounts such as prices and quantities are strings in the answers, so no digit is lost, and a value the API adds to an enum
later never fails reading an answer ([Versioning](#versioning)). How a request writes a decimal is under [Decimals](#decimals). Java spells the rest as follows.

Ids are `String`s in the models, and every argument or filter that takes a record id takes the `String` or a `java.util.UUID` (sent lowercase and hyphenated), so `strategy.getId()` goes straight into `strategies().get(...)`, and so does a `UUID`. (A bare `null` is ambiguous between the two: write `get((String) null)`.) Broker order ids are not UUIDs and stay `String`s.

The API's enums (`OrderSide`, `StrategyStyle`...) are final classes with constants (`OrderSide.BUY`), not Java `enum`s (see Versioning for a value the API adds later):
`getValue()` is the text the API sent. Compare with `equals` (`side.equals(OrderSide.BUY)`) or switch on the text
(`switch (side.getValue()) { case "buy": ... }`); `isKnown()` says whether it is one of the constants, and `values()` lists them.
`toString()` of a model is one line, `Strategy(id=..., name=...)`, safe to log. The webhook URL (`strategies().getWebhook(...)`, `rotateWebhook`) and the stream tickets (`streaming().open()`) are hidden in `toString()` only: JSON of a `WebhookUrl`, `StreamingEndpoint` or `StreamingSession` holds them in full.

A `symbols` filter takes a `List<String>` or the comma separated `String` (the symbols `quotes().list(accountId, symbols)` asks for are the comma separated `String` only). Filters named `start` and `end` take a `String` (a date or a date and time) or a `java.time.LocalDate`; they need
`dateRange(DateRange.CUSTOM)`.

## Another environment (development and testing)

A client talks to production unless you say otherwise ([Authentication](#authentication)). Pointing it elsewhere is always explicit, in one of
three ways, and the SDK never reads an address from the environment on its own.

1. **Options**: `.baseUrl(...)` for the API and `.gatewayUrl(...)` for the stream gateway (see [Configuration](#configuration)).
2. **The opt-in helper** `TradersPostClient.fromEnvironment()` reads `TRADERSPOST_TOKEN`, `TRADERSPOST_BASE_URL` and `TRADERSPOST_GATEWAY_URL`, and nothing else, when you call it. What you set on the builder it returns wins over the variable. An empty variable counts as unset. It is for development, tests and the CI of your own app; a customer-facing app uses the plain `builder()`.
3. **A private certificate authority** (a development stack with its own CA): give the client an `HttpClient` that trusts it, as in [your own certificate authority](#your-own-certificate-authority). The REST calls **and** the stream socket use that one `HttpClient` (the stream can take a different one with `client.stream().httpClient(...)`), so one `SSLContext` covers both; the tests of this SDK run both against a local TLS server signed by a throwaway authority.

Trust the CA rather than turning certificate verification off: the token travels in every request.

```java
import io.traderspost.TradersPostClient;

public class Main {
    public static void main(String[] args) {
        // 1. Options: the address of the API, and the address of the stream gateway
        var client = TradersPostClient.builder()
            .token("test-token")
            .baseUrl("https://api.dev.example")
            .gatewayUrl("wss://gateway.dev.example")    // default: the address the streaming session names
            .build();

        // 2. fromEnvironment(): reads TRADERSPOST_TOKEN, TRADERSPOST_BASE_URL and TRADERSPOST_GATEWAY_URL, and nothing else, when you call it
        var fromTheEnvironment = TradersPostClient.fromEnvironment().build();
        var overridden = TradersPostClient.fromEnvironment().baseUrl("https://api.dev.example").build();   // what you set wins

        System.out.println(client.account().get().getName());
        System.out.println(fromTheEnvironment.account().get().getName());
        System.out.println(overridden.account().get().getName());
    }
}
```

[`examples/another-environment/src/main/java/Main.java`](examples/another-environment/src/main/java/Main.java) is this snippet, and CI compiles it.

### Your own certificate authority

A gateway or API host behind a private certificate authority (a local development stack, a TLS-inspecting proxy) needs that CA to be trusted.
The simplest way is no code: import it into a trust store and start the JVM with `-Djavax.net.ssl.trustStore=dev-trust.jks
-Djavax.net.ssl.trustStorePassword=...`; the REST calls and the WebSocket both use it. In code, give the client one `HttpClient` with an `SSLContext`; the stream
uses the same one by default, so the REST calls **and** the WebSocket trust the CA. This `SSLContext` trusts only the CAs you load: add the public roots to the store too
when the same client also calls `api.traderspost.io`. The SDK has no option that turns certificate verification off: trust the CA.

```java
var certificates = CertificateFactory.getInstance("X.509");
var trust = KeyStore.getInstance(KeyStore.getDefaultType());
trust.load(null, null);
try (InputStream pem = Files.newInputStream(Path.of("dev-ca.pem"))) {
    int n = 0;
    for (Certificate certificate : certificates.generateCertificates(pem)) {
        trust.setCertificateEntry("dev-ca-" + n++, certificate);
    }
}
var managers = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
managers.init(trust);
var tls = SSLContext.getInstance("TLS");
tls.init(null, managers.getTrustManagers(), null);

var http = HttpClient.newBuilder().sslContext(tls).build();
var client = TradersPostClient.builder()
    .baseUrl("https://api.dev.example")      // default: production; no environment variable is read
    .httpClient(http)                         // the REST calls, and by default the WebSocket
    .build();
var stream = client.stream()
    .quotes("AAPL")
    .httpClient(http)                         // the WebSocket only: a different client than the REST calls' is possible
    .gatewayUrl("wss://gateway.dev.example")  // default: the gateway the API names; no environment variable is read
    .open();

// The OAuth helpers are separate from the client: give them the same HttpClient (it must not follow redirects; this one does not).
var oauth = OAuth.builder().baseUrl("https://api.dev.example").clientId("...").httpClient(http).build();
```

## Pagination

A list call answers one page: `getData()` holds the items and `getPagination()` the cursor of the next page, as `getNextCursor()`. To walk every item without handling cursors, use `autoPagingIterable()` in place of `execute()` at the end of the request: an `Iterable` over every item of every page. It requests a page only when the loop needs one, so you can stop early and the requests stop with you: nothing is read ahead, and no helper collects everything (each page is one request, so you decide how many to make). It keeps the filters you set, `limit` sets the size of a page, and the walk ends when the API says there is no next page or a page repeats its cursor. An error from the API throws the `TradersPostException` from the loop. Quotes and the expirations and strikes of options are not paged, so there is no next page to ask for: a call quotes at most 25 symbols, and strikes are the 12 rows nearest the current price unless you ask for more (200 at most).

```java
for (Strategy strategy : client.strategies().list().owned(true).autoPagingIterable()) {
    System.out.println(strategy.getName());
}
```

## Per-call options

The options of a call apply to that call only; the client is untouched.

`execute(...)` (and the method of a call that has no request, like `client.strategies().get(id, options)`) takes `RequestOptions` as its last, optional argument:

| Option | Meaning |
|---|---|
| `timeout(Duration)` | This call's deadline, for the headers **and** the body, instead of the client's. |
| `idempotencyKey(String)` | A write only: the key this call is sent with, instead of the random one. A read or a preview given one is an invalid-argument error, since a key means nothing there. The request of a preview has no `idempotencyKey(...)` setter either. |
| `header(name, value)` | Extra request headers for this call (a trace id). `Authorization`, `Content-Type`, `Accept`, `User-Agent` and `Idempotency-Key` are the SDK's (add to the User-Agent with the client's own option): naming one is an invalid-argument error, and nothing is sent. It throws a `TradersPostInvalidArgumentException` when you build the options. |
| `onResponse(...)` | A callback that receives the status, the headers and the request id of the final answer, an error answer included. It runs before the call returns or throws. What it throws goes on as it is, with the details of the call among its suppressed exceptions: the `TradersPostApiException` of a refusal, or for an accepted write a `TradersPostConnectionException` with the key and the request id (an answer did come). |
| Cancelling: interrupting the thread | The call ends with a `TradersPostConnectionException` whose cause is the `InterruptedException`, and the interrupt flag stays set. |

```java
var options = RequestOptions.builder()
    .timeout(Duration.ofSeconds(5))                  // this call's deadline, headers and body; replaces the client's
    .idempotencyKey("signal-4711")                   // a write only: replaces the automatic key (a read or a preview refuses one)
    .header("X-Trace-Id", "4bf92f35")                // extra request headers; never Authorization, Content-Type, Accept, User-Agent or Idempotency-Key
    .onResponse(answer -> System.out.println(answer.getStatusCode() + " " + answer.getRequestId().orElse("-")))
    .build();

client.orders().create(accountId, order).execute(options);
client.strategies().get(strategyId, options);
```

`autoPagingIterable(options)` passes the options to every page request. There is no per-call retry option: the SDK never retries.

## Dry runs

An operation that changes something and can be previewed comes as two methods: `enable` does it and answers what
it came to, and `previewEnable` sends the same request as a dry run (`dry_run=true`), changes **nothing** and answers
what the call would do. The API wraps a dry run as `{dry_run, result, preview}`; the SDK takes the member out for you, so a preview
is a model of its own (such as `StrategyTogglePreview`), never an envelope you have to take apart. A preview needs the same scopes
as the write. It changes nothing, so it takes no idempotency key.

```java
var plan = client.strategies().previewEnable(strategyId).execute();   // what would change
var done = client.strategies().enable(strategyId).execute();          // what changed
```

Preview an order before you send it with `client.orders().previewCreate(accountId, order).execute()`.
[`examples/dry-run-order/src/main/java/Main.java`](examples/dry-run-order/src/main/java/Main.java) previews an order and handles the error; CI compiles it.

## Errors

Everything the SDK throws is a `TradersPostException`, which is unchecked: `catch (TradersPostException error)` catches it all, and a call does not have to declare it.

API errors share the branch `TradersPostApiException`, with a subclass for each status in the table below; any other status is `TradersPostApiException` itself, so no refusal is lost. Connection, timeout, configuration and invalid-argument errors are outside that branch: no whole answer arrived, or nothing was sent.

| Status | Exception | When |
|---|---|---|
| 400 | `TradersPostBadRequestException` | the request is malformed (a cursor that is not one, a body that is not JSON) |
| 401 | `TradersPostAuthenticationException` | the token is missing, wrong, expired or revoked |
| 402 | `TradersPostPaymentRequiredException` | the plan does not include it |
| 403 | `TradersPostPermissionException` | the token lacks a scope (`getRequiredScopes()` names them), or the account may not do this |
| 404 | `TradersPostNotFoundException` | there is no such thing on this account |
| 409 | `TradersPostConflictException` | the call conflicts with the state, or its `Idempotency-Key` is in use by a call still running (`idempotency_in_progress`) |
| 422 | `TradersPostValidationException` | a value is refused: `getErrors()` lists each field and why; the list is empty when the whole request is refused (`order_refused`, `idempotency_key_reused`), so switch on the code |
| 429 | `TradersPostRateLimitException` | too many requests; `getRetryAfter()` says how long the API asks to wait |
| 5xx | `TradersPostServerException` | the API or a broker behind it failed |
| any other (405, 410, 413, ...) | `TradersPostApiException` itself | a refusal without a kind of its own |
| none | `TradersPostConnectionException` | no whole answer arrived: refused, reset, cut off, DNS, TLS |
| none | `TradersPostTimeoutException` | the deadline passed, before the headers or while the body was read |
| none | `TradersPostConfigurationException` | the client was built without a token, or with an option that cannot work: nothing was sent |
| none | `TradersPostInvalidArgumentException` | an argument the client refuses before sending it: nothing was sent |

```java
try {
    client.orders().create(accountId, order).execute();
} catch (TradersPostValidationException error) {
    for (FieldError field : error.getErrors()) {
        System.out.println(field.getField() + ": " + field.getMessage());
    }
} catch (TradersPostRateLimitException error) {
    System.out.println("slow down for " + error.getRetryAfter().orElse(Duration.ofSeconds(1)));
} catch (TradersPostAuthenticationException error) {
    System.out.println("check the token");
} catch (TradersPostNotFoundException error) {
    System.out.println("no such account");
} catch (TradersPostException error) {
    System.out.println(error.getStatus() + " " + error.getCode() + " " + error.getRequestId());
}
```

What an error holds (the status, the headers, the body and the problem only when the API answered):

| Member | Holds |
|---|---|
| `getStatus()` | the HTTP status (`0` when nothing answered) |
| `getCode()` | the API's stable problem code (`not_found`, `validation_failed`, `rate_limited`, ...): switch on it, not on the message |
| `getMessage()` | what happened in a sentence: the problem's `detail`, else its `title`. It never holds the headers or the body, so it is safe to log. |
| `getProblem()` | the parsed `application/problem+json` body |
| `getRequestId()` | the id to quote to TradersPost support (the problem's, else the `X-Request-Id` header) |
| `getRetryAfter()` | how long the API asked to wait, from `Retry-After` as seconds or as an HTTP date (an `Optional<Duration>`, empty when absent) |
| `getHeaders()` | all the headers of the answer |
| `getBody()` | the body of the answer, not parsed |
| `getIdempotencyKey()` | for a write, the `Idempotency-Key` it was sent with (yours, or the one the SDK made), also when no whole answer came; empty for a read |
| `isRetryable()` | advice: whether sending the same call again is safe (below) |
| `isOutcomeUnknown()` | whether a write may have been applied (below) |

All the getters are on `TradersPostException` itself, so the root answers them for any error (`getStatus()` is 0 and `getHeaders()` empty when nothing answered). `getBody()` is the raw text (`null` when there was none), `getHeaders()` has lower-case names, and `getIdempotencyKey()` is an `Optional<String>` (empty for a read). `getCause()` is the `IOException` of a `TradersPostConnectionException`, and the cause of a `TradersPostTimeoutException` is kept. `TradersPostConfigurationException` is no token, a base URL that is not a URL or a timeout that is not positive; `TradersPostInvalidArgumentException` a required argument that is missing. `TradersPostStreamException` is a stream that ended for good: close 4400, 4403 or 4409, a refused handshake, or a session with no endpoint for a subscription. The API exceptions are made by the SDK: their constructors are not public.

An answer that cannot be read keeps its text on `getBody()`, and no message repeats it. The exception is an operation whose successful answer holds a secret (the webhook address, the stream ticket, an OAuth token): the body of its 2xx answer is never kept, whatever went wrong with it. An error answer that says it is gzip and cannot be unpacked has no body: it keeps its status, and after a `5xx` to a write the outcome is unknown.

`retryable` is advice only: the SDK never retries a call, you decide. **`outcome_unknown`** is true only for a write that may have been applied and for which there is no definitive answer: a problem body that says `outcome_unknown: true` marks a write so on any status, a `4xx` included, as is a write answered `409` `idempotency_in_progress` (or a `409` whose body names no code), and a read and a preview never are; [Retries and idempotency](#retries-and-idempotency) says when, and what to do then.

## Retries and idempotency

**The SDK never retries a call: handle a failure yourself.** One call is one request: no repeat, no backoff, no sleeping on `Retry-After`, and no
option to turn retries on. Whether to repeat a call, when and how many times is yours to decide. A timeout, a `429`, a `5xx` or a lost connection
fails the call at once with an error (`TradersPostException`), and it holds what you need to decide (see [Errors](#errors)). A connection or timeout failure has the `java.io.IOException` as `getCause()`, and a body that stalls is a `TradersPostTimeoutException`, not a hang. The timeout covers
the whole answer, headers and body.

Every write (`POST`, `PUT`, `PATCH`, `DELETE`) carries an `Idempotency-Key`: a random UUID for each call, or yours (`.idempotencyKey("...")` on the request). The error of a
failed write names the key it was sent with (`error.getIdempotencyKey()`). To repeat a write, send it again with the **same** key: the API answers the first
result if the call was applied and applies it once if not, so nothing is done twice. A new key is a new call. The API keeps a key for 24 hours and answers a
repeated key with the first result and the header `Idempotent-Replayed: true`. One answer is not repeated in full: the new URL of a rotated
strategy webhook is a secret, so a repeated key of that call says the rotation was applied and leaves the URL out, and the SDK reports it as an
error with the code `secret_not_replayed`. Read the URL with the get-webhook call (`GET /v1/strategies/{id}/webhook`); do not
rotate again with a new key, which replaces the URL again. A call that failed before anything was applied does not use its key up. When
the answer says the key is kept (`Idempotency-Key-Kept: true`) the call may have been applied: the same key is refused with a `409`
`idempotency_in_progress` until the first call is settled, so read the state first. A missed order is better than a duplicate one.

```java
String key = "signal-4711";                  // yours: keep it with the intent
try {
    client.orders().create(accountId, order).idempotencyKey(key).execute();
} catch (TradersPostRateLimitException error) {
    Thread.sleep(error.getRetryAfter().orElse(Duration.ofSeconds(1)).toMillis());
    client.orders().create(accountId, order).idempotencyKey(key).execute();   // the same request, the same key
} catch (TradersPostException error) {
    if (!error.isRetryable()) {
        throw error;                           // the outcome is unknown or repeating cannot help: read the state first
    }
    client.orders().create(accountId, order).idempotencyKey(error.getIdempotencyKey().orElse(key)).execute();
}
```

`error.isRetryable()` is **advice only**, and the SDK never acts on it. It is true only where repeating the same call (a write: with the same idempotency key)
is safe:

- A read: after a `429`, `502`, `503` or `504`, and when no whole answer came (a timeout included).
- A write: only after a `429`, after a `503` that carries `Retry-After` and does not say `outcome_unknown` or `Idempotency-Key-Kept: true`, and after a
  connection that failed before the request was sent (host not found, connection refused).
- A write that reaches a broker (placing, modifying or cancelling an order, cancelling all orders, closing a position, closing all positions, and the
  previews of them): only after a `429` (the API's own rate limit, nothing reached the broker) or a connection that failed before the request was sent,
  never after a `503`.
- It is false for a write after a bare `502`, `503` or `504`, a timeout, a lost connection or a body that stalled (it may have been applied: read the
  state, then decide), and for every other `4xx`.

`error.isOutcomeUnknown()` is true only for a **write** that may have been applied, with no definitive answer. A problem body that says
`outcome_unknown: true`, or an answer with `Idempotency-Key-Kept: true`, marks a write unknown on **any** status, a `422` or a `500` included. It is also true for a write after a timeout, a lost connection or a
stalled body once the request was sent, a success answer that cannot be read, a `408`, or a bare `502`, `503` or `504` (a `503` without `Retry-After`); a `500` or any other `5xx` never counts on its own for a write that does not reach a broker. For a write
that reaches a broker (the list above) any `5xx` (`500`, `502`, `503` with or without `Retry-After`, `504`) and a `408` leave the outcome unknown,
whatever `Retry-After` or the body say: the API cannot tell whether the order reached the broker. A `5xx` whose
compressed body cannot be read leaves any write of unknown outcome, also with `Retry-After`: the unread body may have said so. It is never true for a read or a preview (a dry run
changes nothing), whatever the answer says, nor for a failure before the request was sent, nor for a `429` or another `4xx` whose body and headers do not say it
(one exception, below), and never together with the advice to retry. **When the
outcome is unknown the call may have been applied: read the state, or repeat it with the same idempotency key; never repeat it with a new key.**

The exception is a write answered `409` `idempotency_in_progress`, or a `409` whose body names no code: its outcome is unknown too, because the answer does not say whether the first
call was applied. That code comes when a key is used again while the first call is still running (also when the HTTP library underneath sent the same request
a second time over a connection that had died), or when the key was kept by a call that may have been applied. With `Retry-After` the first call is
still running: wait that long and send the same request with the same key. Without `Retry-After` the same key is not run again: read the state, and
only if the change did not happen send it with a new key.

A failure of the TLS handshake (a certificate that is not trusted) is a `TradersPostConnectionException` that is neither retryable nor `outcome_unknown`: nothing was sent, and repeating the call cannot help until the trust is fixed (see [your own certificate authority](#your-own-certificate-authority)). That is the SDK's own client.

Set your own key and keep it with the intent, so every attempt of one action sends the same one; without it, `error.getIdempotencyKey()` is the one the client
made, and you send it again the same way. See [Safe retries](https://docs.traderspost.io/docs/developer-resources/public-api-conventions#safe-retries-with-idempotency-key)
for the API's rules.

`isOutcomeUnknown()` is also true for a write whenever the API's problem says `outcome_unknown: true`, whatever the status, and it is never true for a
preview (a dry run), which changes nothing.

One answer is not repeated: a rotated webhook address is a secret, so `rotateWebhook` with a key the API has already answered throws a
`TradersPostApiException` with the code `secret_not_replayed`. The rotation was applied: read the address with `getWebhook`, and do not rotate
again with a new key, which replaces it again.
The same error is thrown for any rotation answered without a usable address, whether or not it was a repeat.

A write that your own `HttpClient` fails with any exception, a runtime one included, is a `TradersPostConnectionException` that is `outcome_unknown`
and carries the key of the call. A cancellation and an `Error` go on as they are.
A client you pass with `httpClient(...)` must not retry by itself: what the SDK reports of a write is the last attempt. A write that such a client
fails is of unknown outcome and not retryable, also a refused connection or a failed handshake, as the SDK cannot see what it sent before.

## The HTTP answer

A call answers the model, not the HTTP response. To read how the API answered (the status, the headers such as the rate limit, the request id to quote when you ask for help, and whether a repeated write was answered from its saved result by its `Idempotency-Key`), end the request with `executeWithResponse()` in place of `execute()`, which answers a `Response<T>`:

```java
Response<OrderCreated> answer = client.orders().create(accountId, order).idempotencyKey(key).executeWithResponse();
answer.getBody();               // what execute() answers
answer.getStatusCode();         // 200, 201...
answer.getRequestId();          // Optional<String> from X-Request-Id
answer.isIdempotentReplayed();  // Idempotent-Replayed: true
answer.getHeader("X-RateLimit-Remaining");
```

A call that fails gives you an error that carries the status, the headers and the request id (see Errors).

## Decimals

Money, quantities and prices are decimal strings on the wire and stay strings in every answer, so no digit is rounded or lost (`"190.45"`). The API takes a plain decimal in a request: digits, an optional minus sign and a fraction, no exponent. An input field takes the `String` or a `java.math.BigDecimal` (`order.quantity(new BigDecimal("0.5"))`). A `BigDecimal` is sent as its exact plain decimal text (`1E+3` is `1000`, never scientific notation, never rounded through a `double`; a `BigDecimal` has no negative zero, so `-0.0` goes as `0.0`). Pass a `BigDecimal` made from text or `BigDecimal.valueOf(...)`, not from a `double`.

Do not build an amount from a binary float: `0.1 + 0.2` is not `0.3`.

## Streaming

Streaming gives you real-time **quotes, orders and positions** over WebSockets, as typed messages. It speaks the protocol of the
[streaming guide](https://docs.traderspost.io/docs/developer-resources/public-api-streaming), and a stream only reads: it never places,
changes or cancels an order. Decimals are strings, as everywhere in the SDK.

The API has two endpoints, one for market data and one for trading, and the token needs the scope of each one you use:

| Endpoint | Carries | Scope |
|---|---|---|
| market | `quotes` | `stream:market` |
| trading | `orders` and `positions` | `stream:trading` |

A **session** (`POST /v1/streaming/sessions`) lists the endpoints your token may use with one single-use **ticket** for each, the
`accounts` it can carry (with the `channels` each may receive) and the `limits` of your plan. The SDK opens a session for every connection,
connects each socket with its ticket, subscribes, and opens only the sockets your subscriptions need: quotes use the market endpoint,
orders and positions the trading endpoint. A plan allows a few connections for each endpoint (the `limits` of the session say how many), and
a newer connection beyond that closes the oldest with `4409`.

The client streams over `java.net.http.WebSocket`: no extra dependency, Java 11 or newer. Say what you want, open the stream, and read the events in a loop:

```java
import io.traderspost.TradersPostClient;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSession;

public class Main {
    public static void main(String[] args) {
        // The token is read from TRADERSPOST_TOKEN and needs the stream:market scope.
        var client = TradersPostClient.builder()
            .token(System.getenv("TRADERSPOST_TOKEN"))
            .build();

        // The client opens the session, connects, subscribes, pings and reconnects by itself; leaving the try closes it.
        try (StreamSession stream = client.stream().quotes("AAPL", "MSFT").open()) {
            for (StreamEvent event : stream) {
                if (event instanceof StreamEvent.QuoteUpdate) {
                    var quote = ((StreamEvent.QuoteUpdate) event).getQuote();
                    System.out.println(quote.getSymbol() + " " + quote.getBid() + " / " + quote.getAsk());
                } else if (event instanceof StreamEvent.Reconnecting) {
                    System.out.println("reconnecting in " + ((StreamEvent.Reconnecting) event).getDelay());
                } else if (event instanceof StreamEvent.Ended) {
                    // A refusal that repeating cannot change: the token lost its scope, or a newer connection replaced this one.
                    var ended = (StreamEvent.Ended) event;
                    System.out.println("the stream ended: " + ended.getCode() + " " + ended.getReason());
                }
            }
        }
    }
}
```

[`examples/stream-quotes/src/main/java/Main.java`](examples/stream-quotes/src/main/java/Main.java) is this snippet, and CI compiles it. Orders and positions come on the trading endpoint (scope `stream:trading`), with a snapshot first:

```java
import io.traderspost.TradersPostClient;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSession;

public class Main {
    public static void main(String[] args) {
        // The token is read from TRADERSPOST_TOKEN and needs the stream:trading scope.
        var client = TradersPostClient.builder()
            .token(System.getenv("TRADERSPOST_TOKEN"))
            .build();

        // Orders and positions arrive on the trading endpoint: a snapshot first, then each change as it happens.
        try (StreamSession stream = client.stream().ordersAndPositions().open()) {
            for (StreamEvent event : stream) {
                if (event instanceof StreamEvent.Snapshot) {
                    var snapshot = (StreamEvent.Snapshot) event;
                    System.out.println("snapshot of " + snapshot.getOrders().size() + " orders and " + snapshot.getPositions().size() + " positions");
                } else if (event instanceof StreamEvent.OrderUpdate) {
                    var update = (StreamEvent.OrderUpdate) event;
                    System.out.println(update.getEvent() + " " + update.getOrder().getSymbol() + " " + update.getOrder().getStatus());
                } else if (event instanceof StreamEvent.PositionUpdate) {
                    var position = ((StreamEvent.PositionUpdate) event).getPosition();
                    System.out.println("position " + position.getSymbol() + " " + position.getQuantity());
                } else if (event instanceof StreamEvent.Reconnecting) {
                    // The stream reconnects by itself and sends a new snapshot: replace what you hold.
                    System.out.println("reconnecting in " + ((StreamEvent.Reconnecting) event).getDelay());
                } else if (event instanceof StreamEvent.Ended) {
                    var ended = (StreamEvent.Ended) event;
                    System.out.println("the stream ended: " + ended.getCode() + " " + ended.getReason());
                }
            }
        }
    }
}
```

[`examples/stream-orders/src/main/java/Main.java`](examples/stream-orders/src/main/java/Main.java) is this one. A `Snapshot` is the full state of the orders and the positions of an account: replace what you hold with it.

`StreamSession` is `AutoCloseable` and `Iterable<StreamEvent>`: the loop ends when the stream is closed or when every endpoint has ended.
Also `next()` and `poll(Duration)` (blocking), and `publisher()` for a `java.util.concurrent.Flow.Publisher<StreamEvent>`; they all read the
same queue, so use one. Open one stream per process. The threads are daemon threads, named `traderspost-stream-*`.

**Events.** Every message of the API is a typed event with its decimals as strings (`QuoteUpdate`, `OrderUpdate`, `PositionUpdate`,
`Snapshot`, `AccountStatus`, `SourceStatus`, `Hello`, `Goodbye`, `ErrorMessage`, `AccessChanged`, `Acknowledgement` for `subscribed`,
`unsubscribed`, `modified`, `reauthorized` and `pong`). A message of a type this SDK does not know arrives as `StreamEvent.Unknown` with its
raw JSON (`getRaw()`), and unknown fields are ignored: a stream never fails on something new. `getType()`, `StreamState` and the channels are
tolerant enum classes, like every enum of the SDK. The client adds two events of its own: `Reconnecting` (the attempt, counting from 1: attempt 1 is the first reconnect; the delay, the close code, why)
and `Ended`.

**What an event guarantees.** A message that lacks a field the protocol guarantees for its type arrives as `Unknown` (with its raw JSON) instead of a
half-filled typed event, so these are never null and need no check: `QuoteUpdate` (`getQuote()`, `getSource()`), `OrderUpdate` (`getOrder()`, `getEvent()`, `getSeq()`,
`getSource()` with its connection account), `PositionUpdate` (`getPosition()` with symbol, side, quantity and `isClosed()`), `Snapshot` (stream, sequence, time,
reason, chunk numbers, and both lists, one of them empty), `AccountStatus` and `SourceStatus` (source, channel, state), `ErrorMessage` (code, message), `Goodbye`
(reason) and `Hello` (session id, expiry). Null by design: `OrderUpdate.getFill()` (only a change that filled something has one),
`getId()` of an `ErrorMessage` and an `Acknowledgement`, `getReason()` of a status, `Goodbye.getReconnectAfterMs()`, `getTs()`, and the optional fields of the
models (`Order`, `Quote`: `mark`, `limitPrice`...), exactly as in REST. `getRaw()` is the JSON of any event.

### Subscriptions

A subscription names what to watch:

- `quotes` take `symbols`, and optionally `minIntervalMs`: at most one quote of a symbol in that many milliseconds (the latest one).
- `orders` and `positions` take the `accounts` to follow, and can be narrowed by asset class and, for orders, by event.
- `accounts` is `"all"` (the default, accounts added later included) or a list of connection account ids.
- `sources` are TradersPost's own market data feeds (`massive`, `traderspost`: the `hello` lists them) for `quotes`. They are not accounts,
  they need no account at all, and naming only `sources` leaves `accounts` out.

Every subscription is sent again after each reconnect, so you subscribe once. A subscription over the limits of your plan is refused.

The gateway limits how fast commands may arrive, so the SDK paces what it sends: more than 15 subscriptions take a moment to start (100
take about 11 seconds), and so they do again after a reconnect. Those already accepted deliver meanwhile.

`quotes(...)`, `ordersAndPositions()`, and `subscribe(StreamSubscription)` on the builder for the filters (`StreamSubscription.quotes("AAPL").minIntervalMs(250)`, `.accounts(id)`, `.sources("massive")`). `session.subscribe(...)` adds one to a running stream. They are sent after every `hello`, so a reconnect restores them.
`session.unsubscribe(subscription)` stops one (the same object you subscribed with; `session.getSubscriptions()` lists them, those
of `quotes(...)` and `ordersAndPositions()` included): it is no longer restored after a reconnect and the client sends the server's `unsubscribe` for it. It answers `false` for one the stream
does not hold. Frames already on their way may still arrive, and when the last subscription of an endpoint is gone the server may close that socket as idle (`4410`, an `Ended`
event).

```java
StreamSubscription apple = StreamSubscription.quotes("AAPL").minIntervalMs(250);
try (StreamSession stream = client.stream().subscribe(apple).ordersAndPositions().open()) {
    stream.subscribe(StreamSubscription.quotes("MSFT"));
    // later: stop the quotes of AAPL, keep the rest
    boolean stopped = stream.unsubscribe(apple);
}
```

### TradersPost Paper accounts

A TradersPost Paper account is an account like any other, and it **streams quotes only**: its `channels` are `["quotes"]`, there is no
orders or positions stream for it, and naming it for them is refused by the gateway with `insufficient_scope`. A token whose only streamable
account is a Paper account (with `stream:market`) therefore gets a **market-only session**: the market endpoint, no trading endpoint. Its
quotes arrive tagged with the Paper account's id, for `accounts` `"all"` or for its id. `sources` stay available to name TradersPost's own
feeds. For orders and positions, stream a broker account that carries them (a broker's own paper account works), or poll the REST API
for the Paper account.

A subscription to orders or positions on a session with no trading endpoint (the token lacks `stream:trading`, or none of its accounts
carries orders and positions) is never retried: the stream ends at once, without connecting, with an error that says the session has no
trading endpoint. A token with only `stream:trading` and no account that streams orders or positions has no session at all: the API
answers `422` `no_streamable_accounts`.

TradersPost Paper fills every order at once, whatever its limit price, so `orders().modify` and `orders().cancel` have nothing to act on and there is no orders or positions stream for it.

```java
try (StreamSession stream = client.stream()
        .subscribe(StreamSubscription.quotes("AAPL"))
        .open()) {
    for (StreamEvent event : stream) {
        if (event instanceof StreamEvent.QuoteUpdate) {
            var update = (StreamEvent.QuoteUpdate) event;
            System.out.println(update.getSource().getConnectionAccountId() + " " + update.getQuote().getLast());
        }
    }
}
```

`StreamSubscription.quotes("AAPL")` takes the quotes of all your accounts, or name the Paper account with `.accounts(id)`. TradersPost's own feeds (`massive`, `traderspost`, listed as `sources` in the market socket's `hello`) are named with `StreamSubscription.quotes("AAPL").sources("massive")`, with no account at all: those quotes arrive with `getSource().getSource()` set to the feed id and no account.

`ordersAndPositions()` on a session with no trading endpoint ends the whole stream: an `Ended` event that says so, then a `TradersPostStreamException`. When only `subscribe` on the open stream asked for that endpoint (nothing given to the builder did) and something else is subscribed, it ends alone: the same `Ended` event, its subscriptions are dropped, and the rest of the stream goes on. Open a stream with quotes only for a Paper account. The `422 no_streamable_accounts` refusal (a `TradersPostValidationException`) happens only for a token with `stream:trading` alone when no account carries orders and positions. Poll with `GET` for a Paper account's orders and positions.

### Staying connected

You read messages; the stream does the rest, for each socket on its own:

- **A new session for every connection**, because a ticket works once. It connects with the subprotocol `traderspost.v1` and the ticket,
  waits for `hello`, and subscribes. The market and the trading socket that connect together share one session request (it holds a ticket
  for each endpoint); a reconnect always opens a session of its own.
- **It notices a dead connection**: a `ping` every 20 seconds, and 60 seconds with nothing received end the socket and reconnect.
- **It renews the session** (about 15 minutes long) with `reauthorize` three minutes before it ends, using a new session's ticket, without
  dropping the socket. A renewal that fails is not asked again at once: the socket ends with its session and the reconnect opens the next.
- **It reconnects with a back-off**: before attempt `n` it waits `min(30 s, 1 s * 2^n)` plus up to a second of jitter, and starts again
  from the first wait only after a connection stayed up for 30 seconds. It never waits less than one second, even after a clean
  close, a `goodbye` of 0 ms or a `Retry-After` of 0, so a server that closes at once cannot make a tight loop. `goodbye.reconnect_after_ms`
  (with jitter) and the `Retry-After` of a refused session or handshake (seconds or a date, honored in full up to an hour) can only make the
  wait longer. Closing the stream ends a wait at once.
- **It tells you what it does**: every SDK reports a reconnect in its own messages, so a stream that cannot connect is never silent.

Delivery is at most once and there is no replay. After every reconnect the trading stream begins with new **snapshots** of orders and
positions: replace what you hold with a snapshot, do not merge it (a large state arrives in chunks that share a `seq`). Quotes have no
snapshots: the next quote replaces the last. Each order and position event carries a `seq` that rises by one for each account and stream,
so a `seq` that skips means you missed something: ask for new snapshots.

After `access.changed` a subscription that names accounts goes on with those that are left (your own object is not changed), and an account
that comes back must be subscribed again. An account list that is emptied ends that subscription, unless it also names sources: it then goes on with the sources alone.

A reconnect makes one request to open a session, which the market and the trading endpoint share while their tickets are valid. A renewal that fails is tried again after 30 s, then 1, then 2 minutes, honouring `Retry-After`, and not at all after a `4xx` that waiting cannot fix. `goodbye.reconnect_after_ms` gets up to 50% jitter. The offered subprotocol is `traderspost.v1` with `Authorization: Bearer <ticket>`.

### Close codes and refusals

| Close | Means | The stream |
|---|---|---|
| `4403` | access removed (a revoked token, a lost scope) | stops with an error, no retry |
| `4400` | protocol error | stops with an error, no retry |
| `4410` | idle: nothing subscribed, or no ping answered | reconnects while you have a subscription there; otherwise ends that endpoint (a new subscribe opens it again, unless it was the last one and the stream has ended) |
| `4409` | a newer connection of yours replaced this one | stops with an error (both endpoints, when one stream carries both), unless you ask to reconnect: two programs that share a token would otherwise replace each other for ever |
| any other (`1006`, `4401`, `4408`, `4429`, `4500`, `4503`, `4509`...) | the connection ended | reconnects with the back-off, new session |

A session the API refuses with any 4xx but 408 and 429 (a revoked token, a missing scope, streaming not enabled, no streamable account),
and a WebSocket handshake refused with such a 4xx, end the stream with that error: asking again gets the same answer. A 429, a 5xx, a
refused connection and a lost one are waited out and tried again. The one exception is a handshake refused with `401` (an expired or used
ticket): it gets one more try with a fresh session, a second `401` in a row ends the stream, and a connection that reached `hello` gives the
retry back.

A subscription the server refuses (an `error` in answer to a subscribe) ends the stream with that error when it leaves nothing to watch: no
accepted and no pending subscription. While another subscription is live, the refusal arrives as a message and the stream goes on. Either way the
error says which subscription was refused.

`4410` (idle) reconnects an endpoint that has a subscription; one with none ends with an `Ended` event until you `subscribe` again. When every endpoint has ended the stream is over and `subscribe` throws an `IllegalStateException`. Everything else that reconnecting cannot fix ends the whole stream with an error: after the events before it, the `Ended` event included, the loop, `next()` and `poll(..)` throw it, and the publisher hands it to `onError`. A session the API refuses with a `4xx` other than `408` and `429` (`401`, `403`, `422` such as `streaming_not_available`) throws the API's typed exception. `4403` (access removed), `4400` (protocol error), `4409` (a newer connection replaced this one), a WebSocket handshake refused with such a `4xx` (a `401` gets one more try with a new session) and a session with no endpoint for what you subscribed to (unless only `subscribe` on the open stream asked for it and something else is subscribed: that endpoint ends alone) throw a `TradersPostStreamException` (`getEndpoint()`, `getCloseCode()`, `getStatus()`). `reconnectWhenReplaced(true)` on the builder reconnects after `4409` instead.

A subscription the server refuses is an `ErrorMessage` whose `getSubscription()` names it. While another subscription is accepted or waiting for
its answer, the stream goes on. When none is, the stream ends: the loop throws a `TradersPostStreamException` with the server's `getCode()` and
`getSubscription()`. Symbols that were left out of an accepted subscription are in `getRejectedSymbols()` of its `Acknowledgement`.

A stream does not outlive a fixed token: once it expires, the next session is refused and the stream ends with a
`TradersPostAuthenticationException`. Use a [token provider](#keeping-the-access-token-fresh) for a stream that runs longer. A stream that has never
connected ends with the provider's error; once it has connected, a provider that fails at a reconnect or a renewal is asked again with the
usual back-off.

### Slow readers

Quotes are conflated by design: you get the latest quote of a symbol, not every tick (ticks of one symbol within about 16 ms arrive as the
latest, and `minIntervalMs` paces them further). Between the socket and your code there is a bounded queue of 1000 messages.
Orders, positions and snapshots are never dropped silently. A reader that stays far behind is handled by the server, which sends only the latest quote
of each symbol and, at a backlog of about 2 MiB, closes the socket with `4509`; the stream reconnects and the snapshots bring you up to date.

The queue holds 1000 events (`queueCapacity`). When it is full, `Overflow.BLOCK` (the default) stops reading from the socket until you catch up: nothing is lost by the SDK, the server notices, and the client answers its `4509` by reconnecting and recovering from the snapshots. While it is blocked the socket is read one message ahead and no further, and the JDK cannot answer the server's pings: keep the loop moving. `Overflow.DROP_OLDEST` drops the oldest waiting quote instead (`getDroppedEvents()` counts them) and never anything else: with no quote waiting it blocks as `BLOCK` does.

### Closing

Close the stream when you are done: it closes the sockets, ends every wait and releases its tasks or threads. Closing it twice
is safe. The SDK never writes a ticket or a token to an error message, a message or a log.

`StreamSession` is `AutoCloseable`: leaving the `try` closes it, and the waits end at once on `close()`.

### Another gateway, and tests

`gatewayUrl("wss://relay.internal:8443")` on the builder moves the
sockets to a relay, a proxy or a gateway of your own: the scheme, host and port of every session address are replaced and its path is kept
(`wss://stream.traderspost.io/v1/trading` becomes `wss://relay.internal:8443/v1/trading`); `http` and `ws` give a plain `ws` socket. A path on the gateway
stays in front of the stream path, as the path of `baseUrl` does for the REST calls (`wss://proxy.example/tp` gives `wss://proxy.example/tp/v1/trading`; a trailing slash makes no
difference). The value is a ws, wss, http or https address with a host and no query or credentials, or `TradersPostConfigurationException`. The ticket is sent to that host, so name only one you trust. The REST calls (opening the sessions) go
to the client's `baseUrl`. The builder also has `heartbeat(...)`, `renewLead(...)`, `backoff(base, max, jitter)` (a wait shorter than one second is raised to one second, whatever the base) and `httpClient(...)` (proxy, TLS; like the client's own, it must not follow redirects, or `open()` throws `TradersPostConfigurationException`). A message over 1 MiB fails the socket, which reconnects.

`WebSocketConnector` is the seam where the stream meets the network: `connector(...)` replaces it, and `clock(...)` takes a `StreamClock`, so with fakes a stream runs
with no network and no real time. A connector opens a socket and hands the handler one text message at a time (the next only after `request()`):
`connect(URI, subprotocol, ticket, handler, timeout)` returns a `Connection` whose `getSubprotocol()` is `traderspost.v1`; `sendText` receives the commands the stream
sends (subscribe, ping, reauthorize, unsubscribe, as JSON); the handler's `onText` is fed the frames (`hello` first), `onClose(4403, ...)` drives the close rules, and
a refused handshake throws `StreamConnectException`. Use it for a test double, or to connect some other way (a SOCKS proxy, a pinned certificate, another WebSocket
library):

```java
StreamSession stream = client.stream()
    .quotes("AAPL")
    .connector((url, subprotocol, ticket, handler, timeout) -> myFakeConnection(handler))
    .clock(fakeClock)
    .open();
```

## Testing your code

Code that uses the SDK is tested without a network, at one of two levels:

- **Put a double in place of the client**, or of the one group of calls your code uses, and the test decides what each call answers.
- **Keep the real client and replace its transport**: pass your own `java.net.http.HttpClient` to `.httpClient(...)`: a subclass that answers what you queue. The SDK's own code (decoding, errors, `retryable`, `outcome_unknown`) then
  runs against the answers you script, and nothing leaves the process.

Whichever you use, a good test double never reaches the network (a test needs no real token: any non-empty string builds a client); answers the
calls the test scripted and fails on any other, so a test never reaches the network by accident; and can answer a call with a failure built the way the
SDK builds one (a status, a code, `retry after`, the `retryable` and `outcome_unknown` advice), so the code that handles a failure is tested too. The SDK never retries, so a scripted failure is one call: a test of your own retry counts the calls itself.

The resources are interfaces and `TradersPostClient` is not final, so code that takes the resource it needs can be tested with a
mock (here Mockito) or a fake:

```java
static List<String> ownedNames(TradersPostClient.StrategiesResource strategies) {
    var names = new ArrayList<String>();
    for (Strategy strategy : strategies.list().owned(true).execute().getData()) {
        names.add(strategy.getName());
    }
    return names;
}

@Test
void listsTheOwnedStrategies() {
    var strategies = mock(TradersPostClient.StrategiesResource.class);
    var request = mock(StrategiesListRequest.class);
    when(strategies.list()).thenReturn(request);
    when(request.owned(true)).thenReturn(request);
    when(request.execute()).thenReturn(new StrategyList().data(List.of(new Strategy().name("Momentum"))));

    assertEquals(List.of("Momentum"), ownedNames(strategies));
}
```

To test the real client against canned answers, pass your own `java.net.http.HttpClient` (a subclass that answers what you
queue) to `.httpClient(...)`: the client's `Idempotency-Key` sits outside it, so it sees exactly what would go on
the wire. The repository's `contract-tests` do both. To test against the real API, use a paper account and a token made with the **Paper trading** preset.

## Safe trading

- **Preview a write before you send it.** An operation that can be previewed has a `preview` twin that changes nothing and answers
  what the write would do (`previewCreate` for an order, `previewEnable` for a strategy); see [Dry runs](#dry-runs).
- **Send your own idempotency key on every order you may repeat.** Every write carries an `Idempotency-Key`: a random one the client
  makes, or yours (`.idempotencyKey("signal-4711")` on the request). The same key and the same request answer the first result and place nothing
  twice (the API keeps a key for 24 hours), so a program that restarts after an unknown outcome repeats the order with the key it
  used. A new call with a new key is a new order.
- **Decimal amounts (quantities, prices) are strings**, so nothing is rounded on the way; see [Decimals](#decimals).
- **Errors are `application/problem+json`** (RFC 9457) with a stable `code` (`getCode()`): switch on it, never on
  the message.
- **Do not log webhook URLs or stream tickets.** The object you ask for holds the real value, and what your program logs is up to
  it. Anyone with a webhook URL can send signals to the strategy.
- **The SDK never retries a call.** It sends each call once; the `retryable` and `outcome_unknown` flags of an error are advice for you to act
  on, spelled as the language does (see [Retries and idempotency](#retries-and-idempotency)).

## Versioning

The SDK follows [semantic versioning](https://semver.org): a patch release never changes the API. While it is in preview (`0.x`) a
minor version may change the API, so pin the minor version you use; every release is listed in the releases of the repository.

The API it talks to is versioned in the path (`/v1`), and a new version of this SDK never changes what `/v1` does. `/v1` changes only
in ways that keep working code working: a new member in an answer and a new value of an enumeration are not breaking changes, so the SDK
reads them instead of failing.

The models are regenerated from the API description, so a new field of the API appears as a new getter. The API's enums are classes, not Java `enum`s: a value a later version adds reads as a value that keeps its text and is sent back unchanged.

Classes in `io.traderspost.internal` and the classes `io.traderspost.internal.model.*Written`, `*Previewed` and `*Outcome` are the generator's plumbing, not API: use the methods of the client, which answer the result and the preview themselves.

`TradersPostClient.VERSION` is the version of the SDK.

## Documentation

- [API reference and guides](https://docs.traderspost.io)
- [The `tp` command line](https://github.com/TradersPost/traderspost-cli), for the same API from a terminal

## Licence

Licensed under the [Apache License 2.0](LICENSE).

## About this repository

Most of it is generated by a pinned OpenAPI Generator from the API description and is rewritten on every sync: do not edit
generated files by hand, because a sync replaces them. It is kept in step with the API by pull requests from the TradersPost
team. Report a problem with this SDK by [opening an issue](../../issues); for the API or your account, contact TradersPost support. Security problems: see [SECURITY.md](SECURITY.md).
