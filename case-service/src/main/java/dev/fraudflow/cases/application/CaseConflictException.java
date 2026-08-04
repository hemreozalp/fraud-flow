package dev.fraudflow.cases.application;

public class CaseConflictException extends RuntimeException {
    public CaseConflictException(String message) {
        super(message);
    }
}
