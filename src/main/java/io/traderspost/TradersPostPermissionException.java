package io.traderspost;

import io.traderspost.model.Problem;
import java.net.http.HttpHeaders;
import java.time.Duration;

/** The token may not do this: a scope it lacks or a resource it may not touch (HTTP 403). */
public class TradersPostPermissionException extends TradersPostApiException {
    private static final long serialVersionUID = 1L;

    TradersPostPermissionException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }

    /**
     * The scopes the call needed and the token lacks ({@code insufficient_scope}), as their text ({@code orders:write}); empty when
     * the problem names none.
     *
     * @return the scopes
     */
    public java.util.List<String> getRequiredScopes() {
        Problem problem = getProblem();
        if (problem == null || problem.getRequiredScopes() == null) {
            return java.util.Collections.emptyList();
        }
        java.util.List<String> scopes = new java.util.ArrayList<>();
        for (io.traderspost.model.TokenScope scope : problem.getRequiredScopes()) {
            if (scope != null) {
                scopes.add(scope.getValue());
            }
        }
        return java.util.Collections.unmodifiableList(scopes);
    }
}
