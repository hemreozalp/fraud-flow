package dev.fraudflow.transaction.domain;

import jakarta.persistence.Column;
import jakarta.persistence.Embeddable;

import java.io.Serializable;
import java.util.Objects;

@Embeddable
public class IdempotencyId implements Serializable {

    @Column(nullable = false, length = 64)
    private String operation;

    @Column(name = "idempotency_key", nullable = false, length = 128)
    private String key;

    protected IdempotencyId() {
    }

    public IdempotencyId(String operation, String key) {
        this.operation = operation;
        this.key = key;
    }

    public String getOperation() {
        return operation;
    }

    public String getKey() {
        return key;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof IdempotencyId that)) {
            return false;
        }
        return Objects.equals(operation, that.operation) && Objects.equals(key, that.key);
    }

    @Override
    public int hashCode() {
        return Objects.hash(operation, key);
    }
}
