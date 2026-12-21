# Changelog

What changed in this SDK, newest first.

## Unreleased

### 2026-12-21 (API description e01f41e68979)

**Breaking changes**

- The Maven artifact is io.traderspost:traderspost-sdk: The Java SDK is published as `io.traderspost:traderspost-sdk` (it was `io.traderspost:traderspost-java`), and its repository is `TradersPost/traderspost-java-sdk`. Change the `artifactId` of the dependency in your `pom.xml` or the coordinates in your Gradle file; the packages and the code are unchanged.
- A preview takes no idempotency key: The request of a preview (`previewCreate`, `previewEnable` and the rest) no longer has `idempotencyKey(...)`, the client sends none with a dry run, and `RequestOptions.idempotencyKey` on a preview throws `TradersPostInvalidArgumentException` before anything is sent. A preview changes nothing, so there is nothing to repeat safely.
- The User-Agent cannot be set as a per-call header: `RequestOptions.header("User-Agent", ...)` now throws `TradersPostInvalidArgumentException`, like Authorization, Content-Type, Accept and Idempotency-Key. To add to the User-Agent use `userAgentSuffix(...)` on the client builder.
- A 422 is no longer a kind of 400 exception: `TradersPostValidationException` (422) now extends `TradersPostApiException` directly, beside `TradersPostBadRequestException` (400), so `catch (TradersPostBadRequestException e)` no longer catches a 422. Catch both, or their common parent.

**New**

- Install the SDK from its package registry: The README and the documentation now install the SDK from its registry (`pip install traderspost`, `npm install @traderspost/sdk`, `composer require traderspost/sdk`, `gem install traderspost`, `cargo add traderspost`, a Maven dependency on `io.traderspost:traderspost-sdk`, `dotnet add package TradersPost`, and `go get` for Go), instead of from a checkout of the repository.
- A path on the gateway URL is kept in front of the stream path: `gatewayUrl("wss://proxy.example/tp")` now connects to `wss://proxy.example/tp/v1/trading`, the way the path of `baseUrl` is kept for the REST calls; a trailing slash makes no double slash. Before, a gateway URL with a path was refused.

**Fixed**

- A call that finishes in time no longer leaves a timer behind: Each call kept its body-deadline timer queued for the whole timeout (30 seconds by default) after it finished, so a client making many calls held memory in proportion to the calls of the last half minute. The timer is now removed when the call ends.
- A stream waits at least one second before every reconnect: The shortest wait between two connections of a stream was a quarter of a second when the back-off or the server asked for less; it is now one second, with the exponential back-off and jitter on top as before.
- The description says a preview takes no Idempotency-Key: The description of the `dry_run` parameter and of the `Idempotency-Key` header now say that a preview changes nothing and reserves no key, so there is no key to send with it. The behaviour of the API and the SDK methods is unchanged.

### 2026-12-21 (API description 9b82f676c0e3)

**New**

- TradersPost Paper accounts stream quotes: A TradersPost Paper account now streams quotes like any other account: it is listed in the session's accounts with the quotes channel, and its quotes arrive tagged with its id. With the market scope a session opens even when no account carries orders or positions, with only the market endpoint. Orders and positions still need a broker account that streams.

**Fixed**

- A missing trading endpoint is explained: Asking for orders or positions when the session has no trading endpoint now says why: the token lacks the trading scope or no account carries orders and positions. It used to blame only the scope.
- Stopping a stream subscription twice at once reports it once: Unsubscribing the same subscription from two threads at the same time could report that the stream held it twice. The second call now always finds nothing.
- The READMEs match the code: The README of each SDK is corrected where it described something the code no longer does: supported versions, error classes, streaming helpers and links to the documentation.

