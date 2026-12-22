package io.traderspost;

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
import java.io.IOException;
import java.net.http.HttpHeaders;
import java.net.http.HttpTimeoutException;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.List;
import java.util.function.Function;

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
            throw unreadable(new TradersPostApiException(200, "unexpected_response", "The API answered "
                + (answer == null ? "nothing" : answer.getClass().getSimpleName()) + " where " + expected.getSimpleName() + " was expected.", null, null, null, null, null));
        }
        return member.apply(expected.cast(answer));
    }

    /** An answer that could not be read: when it was to a write that the API answered with a 2xx, the write may have been applied. */
    private static TradersPostException unreadable(TradersPostException failure) {
        String key = CallContext.appliedKey();
        return key == null ? failure : failure.outcomeUnknown(true).sent(key, null);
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
                failure.retryable(sent.repeatable).outcomeUnknown(sent.outcomeUnknown).sent(sent.idempotencyKey, null);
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
            return new TradersPostApiException(answer.status, "invalid_response", answer.getMessage(), null,
                answer.headers.firstValue("X-Request-Id").orElse(null), null, answer.headers, cause);
        }
        if (cause instanceof JsonProcessingException) {
            return unreadable(new TradersPostApiException(200, "invalid_response", "The API answered something that is not what the SDK expects: "
                + ((JsonProcessingException) cause).getOriginalMessage(), null, null, null, null, cause));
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

        Duration retryAfter = retryAfter(headers);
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

    /** The longest wait taken from a {@code Retry-After} header, in seconds (ten years): a larger one is cut to it. */
    private static final long MAX_RETRY_AFTER_SECONDS = 315360000L;

    /** The {@code Retry-After} header, in seconds or as a date, at most ten years; null when absent, negative or unreadable. */
    static Duration retryAfter(HttpHeaders headers) {
        String value = headers == null ? null : headers.firstValue("Retry-After").orElse(null);
        if (value == null) {
            return null;
        }
        String trimmed = value.trim();
        if (trimmed.matches("[0-9]+")) {
            // Digits only: a number of any length is a number of seconds, never a parse error or an overflow.
            return trimmed.length() > 10 ? Duration.ofSeconds(MAX_RETRY_AFTER_SECONDS) : Duration.ofSeconds(Math.min(Long.parseLong(trimmed), MAX_RETRY_AFTER_SECONDS));
        }
        try {
            Duration wait = Duration.between(ZonedDateTime.now(), ZonedDateTime.parse(trimmed, DateTimeFormatter.RFC_1123_DATE_TIME));
            if (wait.isNegative()) {
                return Duration.ZERO;
            }
            return wait.getSeconds() > MAX_RETRY_AFTER_SECONDS ? Duration.ofSeconds(MAX_RETRY_AFTER_SECONDS) : wait;
        } catch (RuntimeException notADate) {
            return null;
        }
    }

    private static String text(JsonNode node, String field) {
        return node != null && node.hasNonNull(field) && node.get(field).isTextual() ? node.get(field).asText() : null;
    }
}
