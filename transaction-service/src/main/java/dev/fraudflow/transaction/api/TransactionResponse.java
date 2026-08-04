package dev.fraudflow.transaction.api;

import dev.fraudflow.contracts.Currency;
import dev.fraudflow.contracts.TransactionStatus;

import java.time.Instant;
import java.util.UUID;

public record TransactionResponse(
        UUID id,
        UUID customerId,
        long amountMinor,
        Currency currency,
        TransactionStatus status,
        Instant createdAt,
        Instant updatedAt,
        long version
) {
}
