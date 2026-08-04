package dev.fraudflow.transaction.domain;

import dev.fraudflow.contracts.Currency;
import dev.fraudflow.contracts.RiskDecision;
import dev.fraudflow.contracts.TransactionStatus;
import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;
import jakarta.persistence.Version;

import java.time.Instant;
import java.util.UUID;

@Entity
@Table(name = "transactions")
public class TransactionEntity {

    @Id
    private UUID id;

    @Column(name = "customer_id", nullable = false)
    private UUID customerId;

    @Column(name = "amount_minor", nullable = false)
    private long amountMinor;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 3)
    private Currency currency;

    @Column(name = "payment_instrument_id", nullable = false, length = 128)
    private String paymentInstrumentId;

    @Column(name = "ip_address_id", nullable = false, length = 128)
    private String ipAddressId;

    @Column(name = "device_id", nullable = false, length = 128)
    private String deviceId;

    @Column(name = "country_code", nullable = false, length = 2)
    private String countryCode;

    @Enumerated(EnumType.STRING)
    @Column(nullable = false, length = 32)
    private TransactionStatus status;

    @Version
    private long version;

    @Column(name = "created_at", nullable = false)
    private Instant createdAt;

    @Column(name = "updated_at", nullable = false)
    private Instant updatedAt;

    protected TransactionEntity() {
    }

    public TransactionEntity(UUID id, UUID customerId, long amountMinor, Currency currency,
                             String paymentInstrumentId, String ipAddressId, String deviceId,
                             String countryCode, Instant createdAt) {
        this.id = id;
        this.customerId = customerId;
        this.amountMinor = amountMinor;
        this.currency = currency;
        this.paymentInstrumentId = paymentInstrumentId;
        this.ipAddressId = ipAddressId;
        this.deviceId = deviceId;
        this.countryCode = countryCode;
        this.status = TransactionStatus.PENDING_RISK;
        this.createdAt = createdAt;
        this.updatedAt = createdAt;
    }

    public UUID getId() {
        return id;
    }

    public UUID getCustomerId() {
        return customerId;
    }

    public long getAmountMinor() {
        return amountMinor;
    }

    public Currency getCurrency() {
        return currency;
    }

    public String getPaymentInstrumentId() {
        return paymentInstrumentId;
    }

    public String getIpAddressId() {
        return ipAddressId;
    }

    public String getDeviceId() {
        return deviceId;
    }

    public String getCountryCode() {
        return countryCode;
    }

    public TransactionStatus getStatus() {
        return status;
    }

    public long getVersion() {
        return version;
    }

    public Instant getCreatedAt() {
        return createdAt;
    }

    public Instant getUpdatedAt() {
        return updatedAt;
    }

    public void changeStatus(TransactionStatus newStatus, Instant changedAt) {
        this.status = newStatus;
        this.updatedAt = changedAt;
    }

    public boolean applyRiskDecision(RiskDecision decision, Instant changedAt) {
        if (status != TransactionStatus.PENDING_RISK) {
            return false;
        }
        TransactionStatus newStatus = switch (decision) {
            case ALLOW -> TransactionStatus.APPROVED;
            case REVIEW -> TransactionStatus.UNDER_REVIEW;
            case BLOCK -> TransactionStatus.BLOCKED;
        };
        changeStatus(newStatus, changedAt);
        return true;
    }

    public boolean applyReviewResolution(RiskDecision decision, Instant changedAt) {
        if (status == TransactionStatus.APPROVED || status == TransactionStatus.BLOCKED) {
            return false;
        }
        if (status != TransactionStatus.UNDER_REVIEW) {
            throw new IllegalStateException("Transaction is not under review");
        }
        if (decision != RiskDecision.ALLOW && decision != RiskDecision.BLOCK) {
            throw new IllegalArgumentException("Review resolution must be ALLOW or BLOCK");
        }
        changeStatus(decision == RiskDecision.ALLOW
                ? TransactionStatus.APPROVED : TransactionStatus.BLOCKED, changedAt);
        return true;
    }
}
