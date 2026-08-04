package dev.fraudflow.cases.application;

import dev.fraudflow.cases.api.CaseResponse;
import dev.fraudflow.cases.domain.CaseEntity;

final class CaseMapper {
    private CaseMapper() {
    }

    static CaseResponse toResponse(CaseEntity entity) {
        return new CaseResponse(
                entity.getId(), entity.getTransactionId(), entity.getCustomerId(),
                entity.getType(), entity.getStatus(), entity.getRiskDecision(),
                entity.getRiskScore(), entity.getRiskReasons(),
                entity.getResolutionDecision(), entity.getResolutionNote(),
                entity.getCreatedAt(), entity.getUpdatedAt(), entity.getResolvedAt(),
                entity.getVersion());
    }
}
