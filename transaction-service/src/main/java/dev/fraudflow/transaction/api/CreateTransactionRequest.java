package dev.fraudflow.transaction.api;

import dev.fraudflow.contracts.Currency;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Positive;
import jakarta.validation.constraints.Size;

import java.util.UUID;

public record CreateTransactionRequest(
        @NotNull UUID customerId,
        @Positive long amountMinor,
        @NotNull Currency currency,
        @NotBlank @Size(max = 128) String paymentInstrumentId,
        @NotBlank @Size(max = 128) String ipAddressId,
        @NotBlank @Size(max = 128) String deviceId,
        @NotBlank @Pattern(regexp = "[A-Z]{2}") String countryCode
) {
}
