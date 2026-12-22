# Changelog

What changed in this SDK, newest first.

## Unreleased

### 2026-12-22 (API description 0cbb87a8ad0e)

**Breaking changes**

- Java: a stream that cannot go on now throws: A refused session or WebSocket handshake, or a session with no endpoint for a subscription, used to end quietly, or end only that endpoint. After the `Ended` event the loop, `next()` and `poll(..)` now throw and both endpoints end. A 408 or 429 after a 401 is retried.
- Java: a stream whose only subscription is refused now throws: When the server refuses a subscribe and no other subscription is accepted or waiting, the loop now throws `TradersPostStreamException` with `getCode()` and `getSubscription()`. `ErrorMessage.getSubscription()` names a refused one.
- Java: a stream closed with 4403 or 4400 now throws: Removed access (4403) and a protocol error (4400) used to end quietly. After the `Ended` event, the loop, `next()` and `poll(..)` now throw `TradersPostStreamException`, the publisher gets `onError`, and both endpoints end. Catch it around the loop.
- Java: a replaced stream now throws TradersPostStreamException: A stream closed with 4409 (replaced by a newer connection) used to end quietly. After the `Ended` event, the loop, `next()` and `poll(..)` now throw `TradersPostStreamException`, the publisher gets `onError`, and both endpoints end; `reconnectWhenReplaced(true)` still reconnects.
- A request can send null to clear a setting: Nullable request fields now tell left out from null. Java: a setter given null sends null (in orders it is still left out), and your own ObjectMapper needs JsonNullableModule. Rust: these fields are Option<Option<T>>, so Some(x) becomes Some(Some(x)) and Some(None) clears. Swift: they are NullEncodable; literals still work, pass .encodeValue(x) for a variable or enum case and .encodeNull to clear.

**New**

- Java: a token provider for access tokens that change while the client lives: `builder().tokenProvider(...)` takes the place of `token(...)`: the client asks your function before every request and every streaming session. A provider that fails or returns nothing fails the call with `TradersPostConfigurationException` before anything is sent. A stream that never connected ends with the error; a connected one asks again.
- Sign in with OAuth: the helpers for every step: Every SDK now has the OAuth authorization code flow with PKCE that the API supports: build the authorization request, read the redirect (state and issuer checked), trade the code for tokens, renew them, read the server's settings and register an app. Public apps and apps with a secret both work, scopes are typed, a refusal is an `OAuthError` with its code, status and wait, and every address must be `https`. The helpers need no token or client, and the SDK does not store or renew tokens for you.
- Positions have a current price; option positions and orders name their contract: A position now has `current_price`, null when the broker gives none. An option position has `underlying_symbol`, `strike_price`, `option_type` and `expiration_date`, and an option order and its legs add `underlying_symbol` and `strike_price`. All are null for anything that is not an option, and streamed orders and positions carry them too.

**Fixed**

- A short streaming session is not renewed in a tight loop: A session that ends sooner than the renewal lead, or a client clock that runs ahead, is renewed at half the time left and never sooner than ten seconds, instead of one session request after another.
- A write with no readable answer is marked as outcome unknown: An unreadable 2xx or a cancelled write raises an SDK error with its idempotency key and unknown outcome. A Ruby Interrupt keeps its class and answers idempotency_key and outcome_unknown?; a Java RuntimeException or Error carries them in a suppressed TradersPostException.
- Java: refused symbols on the acknowledgement, request ids on OAuth errors: `StreamEvent.Acknowledgement.getRejectedSymbols()` lists the symbols a subscription did not take. `TradersPostOAuthException.getRequestId()` now returns the `X-Request-Id` of the answer.
- Java: a write the API calls unknown is an unknown outcome on any status: `isOutcomeUnknown()` is true when the answer to a write says `outcome_unknown: true`, on any status, and `isRetryable()` is then false. A preview (dry run) is never of unknown outcome.
- A slow stream reader no longer makes messages pile up in memory: With `Overflow.BLOCK` the default WebSocket transport kept reading while the queue was full, so waiting messages grew without limit. It now stops reading until you take the next one, and `close()` no longer waits for its timeout when messages are still arriving.
- A short Retry-After no longer cuts the reconnect back-off short: A stream refused over and over with a `Retry-After` of a second or less reconnected every second. The wait the server asks for now only makes the back-off longer.
- Java: a TLS failure after a write was sent is an unknown outcome: A write that fails with a TLS error other than a failed handshake now says `isOutcomeUnknown()`. A token with a line break is refused with a configuration error that does not show it, no longer with an `IllegalArgumentException` that quotes it.
- A 409 idempotency_in_progress on a write is an unknown outcome: That answer does not say whether the first call was applied, so the error now reports outcome unknown and carries the key. Do not place the order again under a new key: with Retry-After, wait and repeat with the same key, otherwise read the state first.
- The reconnect notice of a stream carries what failed: When a session or a connection cannot be opened, the reconnect notice now has the error itself, not only a sentence: a token provider's own error is reachable through it.
- A huge or negative Retry-After is read safely: A `Retry-After` is read as at most ten years, so a hostile number can no longer overflow a duration or fail the call, and a negative value is no advice at all. The error still carries the wait for you to read.
- A stream waits at most an hour because a server asked: A stream that is refused with a `Retry-After` waits the time the server asked for, but never more than one hour, so a wrong or hostile value cannot park the stream for years. The other SDKs already did this.
- The token provider examples never send a spent refresh token again: They forget the refresh token before they send it and keep the new tokens in memory before they store them, so a failed refresh or store never revokes the sign-in.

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

