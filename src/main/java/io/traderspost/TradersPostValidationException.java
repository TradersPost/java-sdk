package io.traderspost;

import io.traderspost.model.FieldError;
import io.traderspost.model.Problem;
import io.traderspost.model.ProblemErrorsInner;
import java.net.http.HttpHeaders;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;

/** The request is not valid (HTTP 422, usually {@code validation_failed}): {@link #getErrors()} lists each field and why. */
public class TradersPostValidationException extends TradersPostException {
    private static final long serialVersionUID = 1L;

    public TradersPostValidationException(int status, String code, String message, Problem problem, String requestId, Duration retryAfter, HttpHeaders headers, Throwable cause) {
        super(status, code, message, problem, requestId, retryAfter, headers, cause);
    }

    /**
     * The fields that were not valid, each with its message. Empty when the problem names none (a rejected signal payload lists
     * its mistakes in {@code getProblem().getErrors()} instead).
     */
    public List<FieldError> getErrors() {
        Problem problem = getProblem();
        if (problem == null || problem.getErrors() == null) {
            return Collections.emptyList();
        }
        List<FieldError> fields = new ArrayList<>();
        for (ProblemErrorsInner error : problem.getErrors()) {
            if (error.getActualInstance() instanceof FieldError) {
                fields.add((FieldError) error.getActualInstance());
            }
        }
        return Collections.unmodifiableList(fields);
    }
}
