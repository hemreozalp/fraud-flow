package dev.fraudflow.transaction.domain;

import org.springframework.data.jpa.repository.JpaRepository;

import java.util.UUID;

public interface RiskEvidenceRepository extends JpaRepository<RiskEvidenceEntity, UUID> {
    long countByTransactionId(UUID transactionId);
}
