package dev.fraudflow.transaction.application;

import dev.fraudflow.transaction.api.TransactionResponse;

import java.util.UUID;

public record CreateTransactionResult(int status, TransactionResponse response, UUID correlationId) {
}
