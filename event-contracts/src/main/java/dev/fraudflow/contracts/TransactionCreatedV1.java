package dev.fraudflow.contracts;

import java.util.UUID;

public record TransactionCreatedV1(
        UUID transactionId,
        UUID customerId,
        long amountMinor,
        Currency currency,
        String paymentInstrumentId,
        String ipAddressId,
        String deviceId,
        String countryCode
) {
}
