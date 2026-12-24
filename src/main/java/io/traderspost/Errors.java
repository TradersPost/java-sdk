package io.traderspost;

import io.traderspost.internal.RetryAfter;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.traderspost.internal.ApiClient;
import io.traderspost.internal.ApiException;
import io.traderspost.model.FieldError;
import io.traderspost.model.Problem;
import io.traderspost.model.ProblemError;
import io.traderspost.model.SignalError;
import io.traderspost.model.WebhookUrl;
import java.io.IOException;
import java.net.http.HttpHeaders;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;
import java.util.function.Supplier;

/** Turns what the generated code throws and what the API answers into {@link TradersPostException}s. */
final class Errors {
    /** The extra headers of a call the API never repeats: the retrying client reads the mark and does not send it. */
    static final java.util.Map<String, String> NEVER_RETRIED = java.util.Collections.singletonMap(GuardedHttpClient.NEVER_RETRIED, "true");

    /** A call of a generated method. */
    interface Call<T> {
        T call() throws ApiException;
    }

    /** A call of a generated method that answers nothing. */
    interface Run {
        void run() throws ApiException;
    }

    private static final ObjectMapper MAPPER = ApiClient.createDefaultObjectMapper();

    private Errors() {
    }

    // The scope is held only for its close(): nothing in the body refers to it.
    @SuppressWarnings("try")
    static <T> T call(RequestOptions options, Call<T> call) {
        try (CallContext.Scope scope = CallContext.enter(options)) {
            return call.call();
        } catch (ApiException error) {
            throw from(error);
        }
    }

    // The scope is held only for its close(): nothing in the body refers to it.
    @SuppressWarnings("try")
    static void run(RequestOptions options, Run run) {
        try (CallContext.Scope scope = CallContext.enter(options)) {
            run.run();
        } catch (ApiException error) {
            throw from(error);
        }
    }

    /**
     * The answer to a call that asked for one variant of a dry-runnable operation (the result of a write, or the preview of a
     * dry run): the other variant is a failure of the contract, not something to guess around.
     */
    static <W, T> T unwrap(Object answer, Class<W> expected, Function<W, T> member) {
        if (!expected.isInstance(answer)) {
            throw unreadable(undecodable("unexpected_response", "The API answered "
                + (answer == null ? "nothing" : answer.getClass().getSimpleName()) + " where " + expected.getSimpleName() + " was expected." + whereTheBodyIs()));
        }
        return member.apply(expected.cast(answer));
    }

    /**
     * A rotated webhook address, or the error when the answer has none, as that of a repeated key has: the API does not keep an answer that holds
     * a secret.
     */
    static Response<WebhookUrl> secretAnswer(Supplier<Response<WebhookUrl>> call) {
        Response<WebhookUrl> response;
        try {
            response = call.get();
        } catch (TradersPostApiException unreadable) {
            // An answer with no address may not be readable as the model either: it is the same error. (One with a cause was never read at all.)
            CallContext.Answer answer = CallContext.answer();
            if (unreadable.getCause() == null && unreadable.getStatus() / 100 == 2 && answer != null && answer.rotation != null && answer.rotation.withoutUrl) {
                throw withoutUrl(answer.rotation.applied || answer.headers.firstValue("Idempotent-Replayed").map("true"::equalsIgnoreCase).orElse(false));
            }
            throw unreadable;
        }
        WebhookUrl result = response.getBody();
        if (result != null && result.getUrl() != null && !result.getUrl().isEmpty()) {
            return response;
        }
        CallContext.Answer answer = CallContext.answer();
        throw withoutUrl(response.isIdempotentReplayed() || answer != null && answer.rotation != null && answer.rotation.applied);
    }

    // The API answered a success, so the outcome is not unknown and repeating does not bring the address back.
    private static TradersPostException withoutUrl(boolean applied) {
        return undecodable("secret_not_replayed", (applied
            ? "The webhook address was already rotated: the answer to a repeated idempotency key leaves out the new URL. "
            : "The answer to the rotation had no webhook URL. ")
            + "Read it with strategies().getWebhook(...). Do not rotate again with a new key: that replaces the URL again.")
            .sent(CallContext.appliedKey(), null);
    }

    // No message repeats the body: a parser's quotes it, so neither its text nor the parser error itself goes on.
    private static String whereTheBodyIs() {
        CallContext.Answer answer = CallContext.answer();
        if (answer == null) {
            return "";
        }
        return answer.isSecret() ? " The body was left out, as it can hold a secret." : " getBody() has the answer.";
    }

    /** A 2xx that is not of the expected shape, with the status, the headers, the request id and (unless secret) the body of the answer it was. */
    private static TradersPostApiException undecodable(String code, String message) {
        CallContext.Answer answer = CallContext.answer();
        HttpHeaders headers = answer == null ? null : answer.headers;
        TradersPostApiException failure = new TradersPostApiException(answer == null ? 200 : answer.status, code, message, null,
            headers == null ? null : headers.firstValue("X-Request-Id").orElse(null), null, headers, null);
        failure.sent(null, answer == null ? null : answer.body());
        return failure;
    }

    /** An answer that could not be read: when it was to a write that the API answered with a 2xx, the write may have been applied. */
    private static TradersPostException unreadable(TradersPostException failure) {
        String key = CallContext.appliedKey();
        return key == null ? failure : failure.outcomeUnknown(true).sent(key, failure.getBody());
    }

    static TradersPostException from(ApiException error) {
        if (error.getCode() == 0) {
            return failure(error.getCause() == null ? error : error.getCause());
        }
        if (error.getResponseHeaders() == null && error.getResponseBody() == null) {
            // The generated code refusing a call before it sent anything (a missing required argument).
            throw new TradersPostInvalidArgumentException(error.getMessage(), error);
        }
        return from(error.getCode(), error.getResponseHeaders(), error.getResponseBody());
    }

    /** What went wrong when no answer came (or it could not be read). */
    static TradersPostException failure(Throwable cause) {
        TradersPostException failure = failureOf(cause);
        for (Throwable note : cause.getSuppressed()) {
            if (note instanceof GuardedHttpClient.SendNote) {
                GuardedHttpClient.SendNote sent = (GuardedHttpClient.SendNote) note;
                failure.retryable(sent.repeatable).outcomeUnknown(sent.outcomeUnknown).sent(sent.idempotencyKey, failure.getBody());
            }
        }
        return failure;
    }

    private static TradersPostException failureOf(Throwable cause) {
        // A body read that was interrupted ends in an IOException, and some JDKs leave the thread's flag cleared: set it again.
        for (Throwable under = cause.getCause(); under != null && under != under.getCause(); under = under.getCause()) {
            if (under instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
        }
        if (cause instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return new TradersPostConnectionException("The call was interrupted.", cause);
        }
        if (cause instanceof GuardedHttpClient.UnreadableAnswer) {
            GuardedHttpClient.UnreadableAnswer answer = (GuardedHttpClient.UnreadableAnswer) cause;
            TradersPostApiException failure = new TradersPostApiException(answer.status, "invalid_response",
                answer.getMessage() + (answer.body == null ? " The body was left out if it can hold a secret." : " getBody() has the answer."), null,
                answer.headers.firstValue("X-Request-Id").orElse(null), null, answer.headers, cause);
            failure.sent(null, answer.body);
            return failure;
        }
        if (cause instanceof JsonProcessingException) {
            return unreadable(undecodable("invalid_response", "The API answered something that is not what the SDK expects." + whereTheBodyIs()));
        }
        if (cause instanceof HttpTimeoutException) {
            return new TradersPostTimeoutException("The API did not answer in time" + hostOf(cause) + ".", cause);
        }
        return new TradersPostConnectionException("Could not reach the API" + hostOf(cause) + ": " + cause.getClass().getSimpleName()
            + (cause.getMessage() == null ? "" : ": " + cause.getMessage()), cause);
    }

    private static String hostOf(Throwable cause) {
        for (Throwable note : cause.getSuppressed()) {
            if (note instanceof GuardedHttpClient.HostNote) {
                return " at " + note.getMessage();
            }
        }
        return "";
    }

    /** The call, with the answer's status, headers and body. */
    static <A, T> Response<T> response(RequestOptions options, Call<io.traderspost.internal.ApiResponse<A>> call, Function<A, T> unwrap) {
        io.traderspost.internal.ApiResponse<A> answer = call(options, call);
        return new Response<>(answer.getStatusCode(), answer.getHeaders(), unwrap.apply(answer.getData()));
    }

    static TradersPostException from(int status, HttpHeaders headers, String body) {
        // The client's own marks: whether repeating is safe, and the key the call was sent with. They are not the API's: not shown.
        boolean repeatable = headers != null && headers.firstValue(GuardedHttpClient.REPEATABLE).map("true"::equals).orElse(false);
        boolean unknown = headers != null && headers.firstValue(GuardedHttpClient.OUTCOME_UNKNOWN).map("true"::equals).orElse(false);
        String key = headers == null ? null : headers.firstValue(GuardedHttpClient.KEY_SENT).orElse(null);
        if (headers != null && (headers.firstValue(GuardedHttpClient.REPEATABLE).isPresent() || key != null)) {
            java.util.Map<String, java.util.List<String>> visible = new java.util.TreeMap<>(String.CASE_INSENSITIVE_ORDER);
            headers.map().forEach((name, values) -> {
                if (!name.equalsIgnoreCase(GuardedHttpClient.REPEATABLE) && !name.equalsIgnoreCase(GuardedHttpClient.KEY_SENT) && !name.equalsIgnoreCase(GuardedHttpClient.OUTCOME_UNKNOWN)) {
                    visible.put(name, values);
                }
            });
            headers = HttpHeaders.of(visible, (name, value) -> true);
        }
        return withStatus(status, headers, body).retryable(repeatable).outcomeUnknown(unknown).sent(key, body == null || body.isEmpty() ? null : body);
    }

    private static TradersPostException withStatus(int status, HttpHeaders headers, String body) {
        Problem problem = null;
        String code = null;
        String message = null;
        String requestId = null;

        if (body != null && !body.isBlank()) {
            problem = problem(body);
            if (problem != null) {
                code = problem.getCode();
                message = problem.getDetail() != null ? problem.getDetail() : problem.getTitle();
                requestId = problem.getRequestId();
            }
        }

        if (requestId == null && headers != null) {
            requestId = headers.firstValue("X-Request-Id").orElse(null);
        }
        if (message == null || message.isEmpty()) {
            message = "The API answered HTTP " + status + ".";
        }

        Duration retryAfter = RetryAfter.of(headers);
        if (status == 401) {
            return new TradersPostAuthenticationException(status, code, message, problem, requestId, retryAfter, headers, null);
        }
        if (status == 400) {
            return new TradersPostBadRequestException(status, code, message, problem, requestId, retryAfter, headers, null);
        }
        if (status == 402) {
            return new TradersPostPaymentRequiredException(status, code, message, problem, requestId, retryAfter, headers, null);
        }
        if (status == 403) {
            return new TradersPostPermissionException(status, code, message, problem, requestId, retryAfter, headers, null);
        }
        if (status == 404) {
            return new TradersPostNotFoundException(status, code, message, problem, requestId, retryAfter, headers, null);
        }
        if (status == 409) {
            return new TradersPostConflictException(status, code, message, problem, requestId, retryAfter, headers, null);
        }
        if (status == 422) {
            return new TradersPostValidationException(status, code, message, problem, requestId, retryAfter, headers, null);
        }
        if (status == 429) {
            return new TradersPostRateLimitException(status, code, message, problem, requestId, retryAfter, headers, null);
        }
        if (status >= 500) {
            return new TradersPostServerException(status, code, message, problem, requestId, retryAfter, headers, null);
        }
        return new TradersPostApiException(status, code, message, problem, requestId, retryAfter, headers, null);
    }

    /**
     * The problem a body holds, or null when it is not a JSON object. The {@code errors} are read entry by entry (a field's
     * mistake or a signal's), as the generated model cannot tell the two apart; a member it cannot read is left out rather than
     * losing the whole problem.
     */
    private static Problem problem(String body) {
        JsonNode tree;
        try {
            tree = MAPPER.readTree(body);
        } catch (IOException notJson) {
            return null;
        }
        if (tree == null || !tree.isObject()) {
            return null;
        }

        ObjectNode members = ((ObjectNode) tree).deepCopy();
        JsonNode errors = members.remove("errors");
        Problem problem;
        try {
            problem = MAPPER.treeToValue(members, Problem.class);
        } catch (IOException | RuntimeException unreadable) {
            problem = new Problem().type(text(tree, "type")).title(text(tree, "title")).code(text(tree, "code")).detail(text(tree, "detail")).requestId(text(tree, "request_id"));
            if (tree.hasNonNull("status") && tree.get("status").canConvertToInt()) {
                problem.status(tree.get("status").asInt());
            }
        }

        if (errors != null && errors.isArray()) {
            List<ProblemError> entries = new ArrayList<>();
            for (JsonNode entry : errors) {
                try {
                    entries.add(entry.has("field") ? new ProblemError(MAPPER.treeToValue(entry, FieldError.class)) : new ProblemError(MAPPER.treeToValue(entry, SignalError.class)));
                } catch (IOException | RuntimeException unreadable) {
                    // An entry of a shape the SDK does not know: the others are still worth having.
                }
            }
            problem.setErrors(entries);
        }

        return problem;
    }

    private static String text(JsonNode node, String field) {
        return node != null && node.hasNonNull(field) && node.get(field).isTextual() ? node.get(field).asText() : null;
    }
}
