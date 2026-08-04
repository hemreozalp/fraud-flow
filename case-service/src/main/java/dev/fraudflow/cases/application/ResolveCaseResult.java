package dev.fraudflow.cases.application;

import dev.fraudflow.cases.api.CaseResponse;

import java.util.UUID;

public record ResolveCaseResult(int status, CaseResponse response, UUID correlationId) {
}
