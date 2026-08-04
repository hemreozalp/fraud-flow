package dev.fraudflow.transaction.application;

import dev.fraudflow.transaction.api.TransactionResponse;
import dev.fraudflow.transaction.domain.TransactionEntity;

final class TransactionMapper {
    private TransactionMapper() {
    }

    static TransactionResponse toResponse(TransactionEntity transaction) {
        return new TransactionResponse(
                transaction.getId(),
                transaction.getCustomerId(),
                transaction.getAmountMinor(),
                transaction.getCurrency(),
                transaction.getStatus(),
                transaction.getCreatedAt(),
                transaction.getUpdatedAt(),
                transaction.getVersion()
        );
    }
}
