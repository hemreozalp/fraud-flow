package dev.fraudflow.risk.application;

public class UnsupportedEventException extends RuntimeException {
    public UnsupportedEventException(String message) {
        super(message);
    }
}
