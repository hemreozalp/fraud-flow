package dev.fraudflow.cases.api;

import dev.fraudflow.cases.application.CaseConflictException;
import dev.fraudflow.cases.application.CaseEventPublicationException;
import dev.fraudflow.cases.application.CaseNotFoundException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.net.URI;

@RestControllerAdvice
public class CaseExceptionHandler {

    @ExceptionHandler(CaseNotFoundException.class)
    ProblemDetail notFound(CaseNotFoundException exception) {
        return problem(HttpStatus.NOT_FOUND, "Case not found", exception.getMessage());
    }

    @ExceptionHandler(CaseConflictException.class)
    ProblemDetail conflict(CaseConflictException exception) {
        return problem(HttpStatus.CONFLICT, "Case conflict", exception.getMessage());
    }

    @ExceptionHandler(CaseEventPublicationException.class)
    ProblemDetail unavailable(CaseEventPublicationException exception) {
        return problem(HttpStatus.SERVICE_UNAVAILABLE, "Event publication failed", exception.getMessage());
    }

    private static ProblemDetail problem(HttpStatus status, String title, String detail) {
        ProblemDetail problem = ProblemDetail.forStatusAndDetail(status, detail);
        problem.setTitle(title);
        problem.setType(URI.create("https://fraudflow.dev/problems/" + status.value()));
        return problem;
    }
}
