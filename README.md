# TradersPost Java SDK

The Java client for the [TradersPost API](https://docs.traderspost.io). Use it to
read and change your account, strategies, subscriptions, orders and positions from Java code.

| | |
|---|---|
| Package | Maven artifact `io.traderspost:traderspost-java` (packages `io.traderspost` for the client and its errors, `io.traderspost.model` for the data, `io.traderspost.stream` for streaming) |
| Requires | Java 11 or newer (the client uses `java.net.http`); built and tested on JDK 11 and 21 |
| API | `https://api.traderspost.io`, version 1 (`/v1`) |
| Status | **Preview.** Not published to Maven Central yet. |

> **A TradersPost Paper account is an account like any other that streams quotes, but not orders or positions.** TradersPost Paper fills every order at once,
> whatever its limit price, so `orders().modify` and `orders().cancel` have nothing to act on and there is no orders or positions stream for it: naming it for them
> is refused as for any account without that channel. Its quotes arrive with the Paper account's id (`StreamSubscription.quotes("AAPL")` takes them for all
> your accounts, or name it with `.accounts(id)`). A token with only a Paper account and `stream:market` gets a market-only session: the market endpoint, no trading
> endpoint, and `ordersAndPositions()` then ends the trading endpoint with an `Ended` event that says the session has no trading endpoint, while the market
> endpoint keeps running. For orders and positions use a broker account that streams (a broker's own paper account, Alpaca Paper for instance, does), or poll
> with `GET`. TradersPost's own quote feeds stay available by name with `.sources("massive")`. The `422 no_streamable_accounts` refusal (an `Ended` event whose
> `getCause()` is a `TradersPostValidationException`) now happens only for a token with `stream:trading` alone when no account carries orders and positions.

## Install

Until the first release is on Maven Central, build it from source and install it into your local repository (JDK 11 or newer and Maven; it
takes about a minute, as it also builds the Javadoc and the sources jar):

```sh
git clone https://github.com/TradersPost/traderspost-java.git
cd traderspost-java
mvn install -DskipTests
```

Then depend on it:

```xml
<dependency>
  <groupId>io.traderspost</groupId>
  <artifactId>traderspost-java</artifactId>
  <version>0.2.0</version>
</dependency>
```

## Authentication

Every call sends `Authorization: Bearer <token>`. A token is one of:

- a **personal API token**, made in your account settings, for your own account;
- an **OAuth access token**, which a trader's approval gives your app, for the accounts that approved it.

A token acts for one account and carries the scopes it was given. Live trading needs `write:trading:live`; the default scopes
cover reading, configuration and paper trading. Keep tokens out of source control: read them from the environment. When you
give no token the client reads `TRADERSPOST_TOKEN`; with neither it fails when it is built (a `TradersPostConfigurationException`),
never with an empty bearer on the first call.

**Do not point the examples at production by accident.** The client talks to `https://api.traderspost.io` unless `baseUrl(...)` is set, and no environment variable changes that (a stray one could send a trading token to another server): `builder()` and the constructors read `TRADERSPOST_TOKEN` and nothing else (only the opt-in `fromEnvironment()` reads the two addresses, see below). Pass a test server or a mock explicitly, for example `.baseUrl(System.getenv("MY_APP_API_URL"))` from a variable of your own. A personal token for paper trading only cannot place a live order whatever the address.

## Quick start

```java
import io.traderspost.TradersPostClient;
import io.traderspost.model.Strategy;
import io.traderspost.stream.StreamEvent;
import io.traderspost.stream.StreamSession;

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

        // Live quotes over a WebSocket (the token needs the stream:market scope). The client opens the sessions, subscribes,
        // pings and reconnects by itself; close it when you are done.
        try (StreamSession stream = client.stream().quotes("AAPL", "MSFT").open()) {
            int seen = 0;
            for (StreamEvent event : stream) {
                if (event instanceof StreamEvent.QuoteUpdate) {
                    var quote = ((StreamEvent.QuoteUpdate) event).getQuote();
                    System.out.println(quote.getSymbol() + " " + quote.getBid() + " / " + quote.getAsk());
                    if (++seen == 5) {
                        break;
                    }
                }
            }
        }
    }
}
```

## The client

The API's operations are grouped like the API itself, one accessor per group, and each method has the name the `tp` command line
gives the operation. Required parameters are arguments; the optional ones (filters, `limit`, your own `Idempotency-Key`) are set
by name on the request the method returns, which `execute()` sends. A call answers the model of the result and throws nothing
you have to declare:

```java
var client = TradersPostClient.builder().build();

client.account().get();                                          // the account of the token
client.strategies().list().owned(true).limit(10).execute();      // one page of strategies
client.strategies().get(strategyId);                             // one strategy
client.strategies().enable(strategyId).execute();                // a write: answers what it did
client.orders().list(accountId).execute();
```

The accessors are `account()`, `brokers()`, `connectionAccounts()`, `connections()`, `options()`, `orders()`, `positions()`,
`quotes()`, `signals()`, `strategies()`, `streaming()`, `subscriptions()`, `tickers()` and `trades()`. Each answers an
interface (`TradersPostClient.StrategiesResource`...), and `io.traderspost.internal` is the generated plumbing underneath: it is
not part of the API and may change in any release.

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

`new TradersPostClient(token)` is the same with the defaults. `baseUrl` must be an `http` or `https` URL with a host (and is
production when you do not set it): anything else throws a `TradersPostConfigurationException` from `build()`, not from the first
call. The client is immutable and safe to share between threads: make one and reuse it. It is `AutoCloseable`: `close()` ends the
threads of the `HttpClient` the SDK made for itself on JDK 21 and later, and does nothing on JDK 11 to 20 or for an `HttpClient` you
passed in (that one is yours to close).

Each request is a public class of its own in `io.traderspost`, named after the group and the call: `OrdersCancelRequest`, `StrategiesListRequest`, and `OrdersPreviewCreateRequest` for a preview. Its constructor is not public: the resource methods make it. To test code that takes a request, mock the class.

The generated plumbing under `io.traderspost.internal` (the generated API classes and the answers the client unwraps, `*Written`, `*Previewed` and `*Outcome`) is not exported by the library's `module-info.java`, so a modular application cannot see it, and the Javadoc does not list it. Java cannot hide a public class from code on the class path: there the package name is the only boundary, and nothing in it is supported.

Ids are `String`s in the models, and every argument or filter that takes a record id takes the `String` or a `java.util.UUID` (sent lowercase and hyphenated), so `strategy.getId()` goes straight into `strategies().get(...)`, and so does a `UUID`. (A bare `null` is ambiguous between the two: write `get((String) null)`.) Broker order ids are not UUIDs and stay `String`s.

Decimals (quantities, prices, amounts) are `String`s in the answers, which loses nothing. An input field takes the `String` or a `java.math.BigDecimal`: `order.quantity(new BigDecimal("0.5"))`. A `BigDecimal` is sent as its exact plain decimal text (`1E+3` is `1000`, never scientific notation, never rounded through a `double`; a `BigDecimal` has no negative zero, so `-0.0` goes as `0.0`). Pass a `BigDecimal` made from text or `BigDecimal.valueOf(...)`, not from a `double`.
The API's enums (`OrderSide`, `StrategyStyle`...) are final classes with constants (`OrderSide.BUY`), not Java `enum`s, so a value the
API adds after your release does not fail the call: it reads as a value that keeps the text the API sent (`getValue()`), and a model you
read, change and send back carries it unchanged. Compare with `equals` (`side.equals(OrderSide.BUY)`) or switch on the text
(`switch (side.getValue()) { case "buy": ... }`); `isKnown()` says whether it is one of the constants, and `values()` lists them.
`toString()` of a model is one line, `Strategy(id=..., name=...)`, safe to log.

### The answer's headers

`execute()` answers the model. When you need what came with it (the request id, the rate limit, whether the answer is the stored
one of an earlier call with the same key) end the request with `executeWithResponse()`, which answers a `Response<T>`:

```java
Response<OrderCreated> answer = client.orders().create(accountId, order).idempotencyKey(key).executeWithResponse();
answer.getBody();               // what execute() answers
answer.getStatusCode();         // 200, 201...
answer.getRequestId();          // Optional<String> from X-Request-Id
answer.isIdempotentReplayed();  // Idempotent-Replayed: true
answer.getHeader("X-RateLimit-Remaining");
```

A `symbols` filter takes a `List<String>` or the comma separated `String`. Filters named `start` and `end` take a `String` (a date or a date and time) or a `java.time.LocalDate`; they need
`dateRange(DateRange.CUSTOM)`.

### Your own certificate authority

A gateway or API host behind a private certificate authority (a local development stack, a TLS-inspecting proxy) needs that CA to be trusted.
The simplest way is no code: import it into a trust store and start the JVM with `-Djavax.net.ssl.trustStore=dev-trust.jks
-Djavax.net.ssl.trustStorePassword=...`; the REST calls and the WebSocket both use it. In code, give the client one `HttpClient` with an `SSLContext`; the stream
uses the same one by default, so the REST calls **and** the WebSocket trust the CA. This `SSLContext` trusts only the CAs you load: add the public roots to the store too
when the same client also calls `api.traderspost.io`.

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
```

## Another environment (development and testing)

A client talks to production, `https://api.traderspost.io`, with no configuration, and no environment variable can send it elsewhere: `builder()` and the constructors read `TRADERSPOST_TOKEN` and nothing else. To target a development or staging stack, name it in one of three ways.

```java
// 1. Options: the address of the API, and the address of the stream gateway
var client = TradersPostClient.builder()
    .token(System.getenv("TRADERSPOST_TOKEN"))
    .baseUrl("https://api.dev.example")
    .gatewayUrl("wss://gateway.dev.example")    // default: the address the streaming session names
    .build();

// 2. fromEnvironment(): reads TRADERSPOST_TOKEN, TRADERSPOST_BASE_URL and TRADERSPOST_GATEWAY_URL, and nothing else, when you call it
var fromTheEnvironment = TradersPostClient.fromEnvironment().build();
var overridden = TradersPostClient.fromEnvironment().baseUrl("https://api.dev.example").build();   // what you set wins
```

`fromEnvironment()` is for development, tests and the CI of your own application; an application for customers uses the plain `builder()`. An empty variable counts as unset, and what you set on the builder it returns wins over the variable.

3. A stack with its own certificate authority: give the client an `HttpClient` that trusts it, as in [your own certificate authority](#your-own-certificate-authority). The REST calls **and** the stream socket use that one `HttpClient` (the stream can take a different one with `client.stream().httpClient(...)`), so one `SSLContext` covers both; the tests of this SDK run both against a local TLS server signed by a throwaway authority.

## Options for one call

`execute(...)` (and the method of a call that has no request, like `client.strategies().get(id, options)`) takes `RequestOptions` as its last, optional argument. They apply to that call only; the client is untouched:

```java
var options = RequestOptions.builder()
    .timeout(Duration.ofSeconds(5))                  // this call's deadline, headers and body; replaces the client's
    .idempotencyKey("signal-4711")                   // a write only: replaces the automatic key (a read refuses one)
    .header("X-Trace-Id", "4bf92f35")                // extra request headers; never Authorization, Content-Type, Accept or Idempotency-Key
    .onResponse(answer -> System.out.println(answer.getStatusCode() + " " + answer.getRequestId().orElse("-")))
    .build();

client.orders().create(accountId, order).execute(options);
client.strategies().get(strategyId, options);
```

`onResponse` receives the status, headers and request id of the final answer, for an error answer too, before the call returns or throws. To cancel a call, interrupt the thread that makes it: the call ends with a `TradersPostConnectionException` whose cause is the `InterruptedException`, and the interrupt flag stays set. There is no option to retry: the SDK never retries.

## Pagination

A list answers one page (`getData()` and `getPagination()`, whose `getNextCursor()` is the `cursor` of the next page). To walk
every item without handling cursors, end the request with `autoPagingIterable()` instead of `execute()`: it is an `Iterable`
that fetches the next page only when the loop needs it, and it keeps the filters you set.

```java
for (Strategy strategy : client.strategies().list().owned(true).autoPagingIterable()) {
    System.out.println(strategy.getName());
}
```

An error from the API while paging throws the `TradersPostException` from the loop.

## Dry runs

An operation that changes something and can be previewed comes as two methods: `enable` does it and answers the result,
`previewEnable` sends nothing to change anything and answers what it would do (a dry run). Both take the same arguments, and
neither answers a union you have to take apart:

```java
var plan = client.strategies().previewEnable(strategyId).execute();   // what would change
var done = client.strategies().enable(strategyId).execute();          // what changed
```

Preview an order before you send it with `client.orders().previewCreate(accountId, order).execute()`.

## Errors

Everything the SDK throws is a `TradersPostException`, which is unchecked. A call the API refused throws a `TradersPostApiException` (or one of its subclasses below); a call that got no answer throws a `TradersPostConnectionException` or a `TradersPostTimeoutException`; a wrong setting or argument, found before anything was sent, throws a `TradersPostConfigurationException` or a `TradersPostInvalidArgumentException`. It carries `getStatus()` (the HTTP status,
0 when nothing answered), `getCode()` (the API's problem code: `not_found`, `validation_failed`, `rate_limited`...),
`getMessage()` (the problem's detail), `getProblem()` (the parsed `application/problem+json`), `getRequestId()` (quote it to
support), `getRetryAfter()` (an `Optional<Duration>`), `getHeaders()`, `getBody()` (the raw text) and `getIdempotencyKey()` (for a write). The message never holds headers or the body, so it is safe to log.

| Exception | When |
|---|---|
| `TradersPostApiException` | the API answered with an error status: the parent of the next eight, and the class itself for any other status (405, 410, 413...), so no refusal is lost |
| `TradersPostBadRequestException` | 400; `TradersPostValidationException` is a kind of it |
| `TradersPostAuthenticationException` | 401: the token is missing, wrong or expired |
| `TradersPostPaymentRequiredException` | 402: the plan does not include this |
| `TradersPostPermissionException` | 403: `getRequiredScopes()` lists the scopes the token lacks |
| `TradersPostNotFoundException` | 404 |
| `TradersPostConflictException` | 409, including an `Idempotency-Key` whose first call is still running |
| `TradersPostValidationException` | 422: `getErrors()` lists each field and its message |
| `TradersPostRateLimitException` | 429: `getRetryAfter()` |
| `TradersPostServerException` | 5xx |
| `TradersPostConnectionException` | no answer: refused, reset, DNS, TLS; the `IOException` is `getCause()` |
| `TradersPostTimeoutException` | the deadline passed, in the headers or in the body; the cause is kept |
| `TradersPostConfigurationException` | no token, a base URL that is not a URL, a timeout that is not positive |
| `TradersPostInvalidArgumentException` | a required argument is missing |

The exceptions are made by the SDK: their constructors are not public.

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

`error.isRetryable()` is **advice only**: the SDK itself never retries, the caller decides. It is `true` only where sending the **same call** again (a write with the same idempotency key) is safe: a read that was refused with a 429, 502, 503 or 504, or got no answer (a timeout too); and a write only where nothing can have been applied (a 429, a 503 with `Retry-After` that does not say `outcome_unknown` or `Idempotency-Key-Kept: true`, a connection that failed before the request was sent; for an order or position write, a 429 and that connection failure only, never a 503). It is `false` for a write whose outcome is unknown (a bare 502, 503 or 504, a timeout, a connection reset, a body that stalled or broke after the headers) and for any other 4xx.

`error.isOutcomeUnknown()` says whether a write may have been applied. When it is `true` the call may have been applied: read the state, or repeat it with the same idempotency key; never repeat it with a new key. For an order or position write it is `true` after any 5xx (500, 502, 503 with or without `Retry-After`, 504) and after a 408, whatever `Retry-After` or the body says, and `isRetryable()` is then `false`. For any other write it is `true` only for one that got a timeout or a lost connection after the request was sent, a body that stalled or broke, a 408, or a bare 502, 503 or 504 (a 503 without `Retry-After`, or one that says `outcome_unknown` or `Idempotency-Key-Kept: true`). It is never `true` for a read, for any other 4xx, or for a failure before the request was sent, and `isRetryable()` and `isOutcomeUnknown()` are never both `true`.

## The SDK never retries

The SDK never retries a call, never waits and never backs off: a failure is thrown at once, and you decide what to do. The exception carries what you need to decide: `getStatus()`, all response headers (`getHeaders()`), the parsed problem (`getProblem()`) and the body as text (`getBody()`), `getRequestId()`, `getRetryAfter()` (an `Optional<Duration>` read from `Retry-After`, in seconds or as a date; empty when absent), and, for a write, the `Idempotency-Key` it was sent with (`getIdempotencyKey()`); a connection or timeout failure has the `java.io.IOException` as `getCause()`. The `timeout` covers the whole answer, headers and body, so a body that stalls is a `TradersPostTimeoutException`, not a hang.

Every write (POST, PUT, PATCH, DELETE) is sent with an `Idempotency-Key`: a random UUID the client makes, or the one you set with `.idempotencyKey("...")` on the request. A missed order is better than a duplicate one: a write whose outcome is unknown (a timeout, a connection reset, a bare 502, 503 or 504) may have been applied, and a new call with a new key would apply it again. So set your own key, keep it with the intent, and repeat the **same request with the same key**: the API answers the first result (`Idempotent-Replayed`) or does it once.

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

Without your own key, `error.getIdempotencyKey()` is the one the client made; send it again the same way. A 409 for a key whose first call is still running means wait and ask again. See [Safe retries](https://docs.traderspost.io/docs/developer-resources/public-api-conventions#safe-retries-with-idempotency-key) for the API's rules.

## Streaming

> **A TradersPost Paper account is an account like any other that streams quotes, but not orders or positions.** TradersPost Paper fills every order at once,
> whatever its limit price, so `orders().modify` and `orders().cancel` have nothing to act on and there is no orders or positions stream for it: naming it for them
> is refused as for any account without that channel. Its quotes arrive with the Paper account's id (`StreamSubscription.quotes("AAPL")` takes them for all
> your accounts, or name it with `.accounts(id)`). A token with only a Paper account and `stream:market` gets a market-only session: the market endpoint, no trading
> endpoint, and `ordersAndPositions()` then ends the trading endpoint with an `Ended` event that says the session has no trading endpoint, while the market
> endpoint keeps running. For orders and positions use a broker account that streams (a broker's own paper account, Alpaca Paper for instance, does), or poll
> with `GET`. TradersPost's own quote feeds stay available by name with `.sources("massive")`. The `422 no_streamable_accounts` refusal (an `Ended` event whose
> `getCause()` is a `TradersPostValidationException`) now happens only for a token with `stream:trading` alone when no account carries orders and positions.

The client streams quotes, orders and positions over WebSockets (`java.net.http.WebSocket`: no extra dependency, Java 11 or newer). Say what you
want, open the stream, and read the events in a loop; the client opens the sessions, connects, subscribes, pings, renews the session and
reconnects by itself:

```java
try (StreamSession stream = client.stream()
        .quotes("AAPL", "MSFT")        // the market endpoint (scope stream:market)
        .ordersAndPositions()          // the trading endpoint (scope stream:trading)
        .open()) {
    for (StreamEvent event : stream) {
        if (event instanceof StreamEvent.QuoteUpdate) {
            var quote = ((StreamEvent.QuoteUpdate) event).getQuote();
            System.out.println(quote.getSymbol() + " " + quote.getBid());
        } else if (event instanceof StreamEvent.OrderUpdate) {
            var update = (StreamEvent.OrderUpdate) event;
            System.out.println(update.getEvent() + " " + update.getOrder().getSymbol());
        } else if (event instanceof StreamEvent.Snapshot) {
            // replace what you hold with it: the full state of the orders or the positions of an account
        } else if (event instanceof StreamEvent.Reconnecting) {
            // the socket dropped: the client connects again after getDelay(), with a new session
        } else if (event instanceof StreamEvent.Ended) {
            System.out.println("over: " + ((StreamEvent.Ended) event).getReason());
        }
    }
}
```

`StreamSession` is `AutoCloseable` and `Iterable<StreamEvent>`: the loop ends when the stream is closed or when every endpoint has ended.
Also `next()` and `poll(Duration)` (blocking), and `publisher()` for a `java.util.concurrent.Flow.Publisher<StreamEvent>`; they all read the
same queue, so use one. Open one stream per process: a plan allows a few connections for each endpoint, and a newer connection replaces the
oldest (`4409`).

**Events.** Every message of the API is a typed event with its decimals as strings (`QuoteUpdate`, `OrderUpdate`, `PositionUpdate`,
`Snapshot`, `AccountStatus`, `SourceStatus`, `Hello`, `Goodbye`, `ErrorMessage`, `AccessChanged`, `Acknowledgement` for `subscribed`,
`unsubscribed`, `modified`, `reauthorized` and `pong`). A message of a type this SDK does not know arrives as `StreamEvent.Unknown` with its
raw JSON (`getRaw()`), and unknown fields are ignored: a stream never fails on something new. `getType()`, `StreamState` and the channels are
tolerant enum classes, like every enum of the SDK. The client adds two events of its own: `Reconnecting` (the attempt, counting from 1: attempt 1 is the first reconnect; the delay, the close code, why)
and `Ended`.

**Subscriptions.** `quotes(...)`, `ordersAndPositions()`, and `subscribe(StreamSubscription)` for the filters
(`StreamSubscription.quotes("AAPL").minIntervalMs(250)`, `.accounts(id)`, `.sources("massive")`). `session.subscribe(...)` adds one to a
running stream. They are sent after every `hello`, so a reconnect restores them. `snapshot` events replace what you hold after a reconnect.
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

**Market data only.** A Paper account is an account that streams `quotes`, so a token that has only Paper accounts gets a session with the market endpoint alone. Subscribe to quotes as usual (all your accounts by default) and each quote is tagged with the Paper account's id:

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

TradersPost's own feeds (`massive`, `traderspost`, listed as `sources` in the market socket's `hello`) can be named too, with no account at all: `StreamSubscription.quotes("AAPL").sources("massive")`. Those quotes arrive with `getSource().getSource()` set to the feed id and no account.

**What an event guarantees.** A message that lacks a field the protocol guarantees for its type arrives as `Unknown` (with its raw JSON) instead of a
half-filled typed event, so these are never null and need no check: `QuoteUpdate` (`getQuote()`, `getSource()`), `OrderUpdate` (`getOrder()`, `getEvent()`, `getSeq()`,
`getSource()` with its connection account), `PositionUpdate` (`getPosition()` with symbol, side, quantity and `isClosed()`), `Snapshot` (stream, sequence, time,
reason, chunk numbers, and both lists, one of them empty), `AccountStatus` and `SourceStatus` (source, channel, state), `ErrorMessage` (code, message), `Goodbye`
(reason) and `Hello` (session id, expiry). Null by design: `OrderUpdate.getFill()` (only a change that filled something has one),
`getId()` of an `ErrorMessage` and an `Acknowledgement`, `getReason()` of a status, `Goodbye.getReconnectAfterMs()`, `getTs()`, and the optional fields of the
models (`Order`, `Quote`: `mark`, `limitPrice`...), exactly as in REST. `getRaw()` is the JSON of any event.

**What the client does for you.** A new session for every connection (a ticket works once; `client.streaming().open()` is called for it).
`Authorization: Bearer <ticket>` and the subprotocol `traderspost.v1`. A JSON `ping` every 20 seconds and a reconnect after 60 seconds
of silence. The session is renewed with `reauthorize` three minutes before it ends, without dropping the socket. Reconnects wait
`min(30 s, 1 s * 2^n)` plus up to a second of jitter, honour `goodbye.reconnect_after_ms` (with up to 50% jitter) and the `Retry-After` of a
refused handshake or a refused session, never less than the back-off base (1 s) whatever the server asks (so a close, a `Retry-After: 0` or a `reconnect_after_ms` of 0 is no tight loop), and start again from one second only after a connection that stayed up for 30 seconds. A reconnect makes one request to open a session, which the market and the trading endpoint share while its tickets are valid; a renewal that fails is tried again after 30 s, then 1, then 2 minutes, honouring `Retry-After`, and not at all after a `4xx` that waiting cannot fix. The waits end at once on `close()`.

**Close codes.** `4403` (access removed), `4400` (the client sent something wrong) and `4410` (idle, nothing subscribed) end that endpoint
with an `Ended` event and no reconnect. `4409` (a newer connection replaced this one) ends it too, because two programs that both reconnect
would replace each other for ever: `reconnectWhenReplaced(true)` on the builder opts in. A session the API refuses (`401`, `403`, `422`
such as `streaming_not_available`) ends the endpoint with the typed exception in `Ended.getCause()`; so does any other `4xx` answer to opening the session except `408` and `429`, which wait and retry. A WebSocket handshake refused with such a `4xx` (`400`, `403`, `404`, `405`, `409`, `422`...) ends the endpoint at once; only a `401` is tried once more with a new session (a ticket may have run out), and a second refusal in a row ends it too. The count starts again after a connection that reached `hello`. Anything else reconnects.

**A slow consumer.** The queue holds 1000 events (`queueCapacity`). When it is full, `Overflow.BLOCK` (the default) stops reading from the
socket until you catch up: nothing is lost by the SDK, the server notices (it sends only the latest quote of each symbol, and about 2 MiB
behind it closes the socket with `4509`, which the client answers by reconnecting and recovering from the snapshots). While it is blocked the
socket is read one message ahead and no further, and the JDK cannot answer the server's pings: keep the loop moving. `Overflow.DROP_OLDEST` keeps reading and drops the oldest
event instead (`getDroppedEvents()` counts them); a dropped order is repaired by the next snapshot.

**Another gateway, and tests.** `gatewayUrl("wss://relay.internal:8443")` on the builder moves the
sockets to a relay, a proxy or a gateway of your own: the scheme, host and port of every session address are replaced and its path is kept
(`wss://stream.traderspost.io/v1/trading` becomes `wss://relay.internal:8443/v1/trading`); `http` and `ws` give a plain `ws` socket. The value is a ws, wss, http
or https address without a path, or `TradersPostConfigurationException`. The ticket is sent to that host, so name only one you trust. The REST calls (opening the sessions) go
to the client's `baseUrl`. The builder also has `heartbeat(...)`, `renewLead(...)`, `backoff(...)` and `httpClient(...)` (proxy, TLS).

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

The threads are daemon threads, named `traderspost-stream-*`. No ticket or token is ever put in an event, an exception message or a log.

## Testing your code

The resources are interfaces and `TradersPostClient` is not final, so code that takes the resource it needs can be tested with a
mock (here Mockito) or a fake, without a network:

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
the wire. The repository's `contract-tests` do both.

## Versioning

The SDK follows semantic versioning. Until 1.0 a minor release may change the API; a patch release never does. Models are
regenerated from the API description, so a new field of the API appears as a new getter. Classes in `io.traderspost.internal`
and the classes `io.traderspost.model.*Written`, `*Previewed` and `*Outcome` are the generator's plumbing, not API: use the
methods of the client, which answer the result and the preview themselves.

## Safe trading

- Preview a write before you send it: `previewCreate` for an order, `previewEnable` for a strategy (see Dry runs).
- Orders are never placed twice: an order carries an `Idempotency-Key` (you can set your own), so repeating it with the same key places it once.
- Decimal amounts (quantities, prices) are **strings**, so nothing is rounded on the way: `new CreateOrderInput().quantity("10")`.
- Errors are `application/problem+json` (RFC 9457) with a stable `code`, available as `getCode()`.

## Documentation

- [API reference and guides](https://docs.traderspost.io)
- [The `tp` command line](https://github.com/TradersPost/traderspost-cli), for the same API from a terminal

## Licence

Licensed under the [Apache License 2.0](LICENSE).

## About this repository

Most of it is generated by a pinned OpenAPI Generator from the API description and is rewritten on every sync: do not edit
generated files by hand, because a sync replaces them. It is kept in step with the API by pull requests from the TradersPost
team. Report a problem with this SDK by [opening an issue](../../issues); for the API or your account, contact TradersPost support. Security problems: see [SECURITY.md](SECURITY.md).
