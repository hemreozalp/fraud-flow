package dev.fraudflow.cases.api;

import dev.fraudflow.cases.application.CaseService;
import dev.fraudflow.cases.application.ResolveCaseResult;
import dev.fraudflow.contracts.CaseStatus;
import dev.fraudflow.contracts.CaseType;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import org.springframework.http.ResponseEntity;
import org.springframework.validation.annotation.Validated;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.UUID;

@Validated
@RestController
@RequestMapping("/api/v1/cases")
public class CaseController {

    private final CaseService caseService;

    public CaseController(CaseService caseService) {
        this.caseService = caseService;
    }

    @GetMapping("/{id}")
    public CaseResponse get(@PathVariable UUID id) {
        return caseService.get(id);
    }

    @GetMapping
    public PageResponse<CaseResponse> search(
            @RequestParam(required = false) CaseStatus status,
            @RequestParam(required = false) CaseType type,
            @RequestParam(required = false) UUID customerId,
            @RequestParam(defaultValue = "0") @Min(0) int page,
            @RequestParam(defaultValue = "20") @Min(1) @Max(100) int size) {
        return PageResponse.from(caseService.search(status, type, customerId, page, size));
    }

    @PostMapping("/{id}/resolution")
    public ResponseEntity<CaseResponse> resolve(
            @PathVariable UUID id,
            @RequestHeader("Idempotency-Key") @NotBlank @Size(max = 128) String idempotencyKey,
            @RequestHeader(value = "X-Correlation-Id", required = false) UUID correlationId,
            @Valid @RequestBody ResolveCaseRequest request) {
        UUID effectiveCorrelationId = correlationId == null ? UUID.randomUUID() : correlationId;
        ResolveCaseResult result = caseService.resolve(
                id, request, idempotencyKey, effectiveCorrelationId);
        return ResponseEntity.status(result.status())
                .header("X-Correlation-Id", result.correlationId().toString())
                .body(result.response());
    }
}
