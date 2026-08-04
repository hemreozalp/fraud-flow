package dev.fraudflow.transaction.domain;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.data.jpa.repository.JpaSpecificationExecutor;

import dev.fraudflow.contracts.TransactionStatus;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

public interface TransactionRepository extends JpaRepository<TransactionEntity, UUID>,
        JpaSpecificationExecutor<TransactionEntity> {
    List<TransactionEntity> findTop100ByStatusAndCreatedAtBeforeOrderByCreatedAtAsc(
            TransactionStatus status, Instant createdBefore);
}
