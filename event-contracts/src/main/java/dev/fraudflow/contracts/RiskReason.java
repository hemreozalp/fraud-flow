package dev.fraudflow.contracts;

public enum RiskReason {
    VELOCITY_2_MINUTES,
    AMOUNT_10_MINUTES,
    HIGH_VALUE_TRANSACTION,
    NEW_DEVICE_HIGH_VALUE,
    COUNTRY_CHANGE_30_MINUTES,
    TEMPORARY_BLOCK
}
