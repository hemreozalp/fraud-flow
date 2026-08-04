package dev.fraudflow.transaction.api;

import dev.fraudflow.transaction.application.EventPublicationException;
import dev.fraudflow.transaction.application.IdempotencyConflictException;
import dev.fraudflow.transaction.application.ResourceNotFoundException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.net.URI;

@RestControllerAdvice
public class TransactionExceptionHandler {

    @ExceptionHandler(ResourceNotFoundException.class)
    ProblemDetail notFound(ResourceNotFoundException exception) {
        return problem(HttpStatus.NOT_FOUND, "Resource not found", exception.getMessage());
    }

    @ExceptionHandler(IdempotencyConflictException.class)
    ProblemDetail conflict(IdempotencyConflictException exception) {
        return problem(HttpStatus.CONFLICT, "Idempotency conflict", exception.getMessage());
    }

    @ExceptionHandler(EventPublicationException.class)
    ProblemDetail unavailable(EventPublicationException exception) {
        return problem(HttpStatus.SERVICE_UNAVAILABLE, "Event publication failed", exception.getMessage());
    }

    private static ProblemDetail problem(HttpStatus status, String title, String detail) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setTitle(title);
        problem.setType(URI.create("https://fraudflow.dev/problems/" + status.value()));
        return problem;
    }
}
