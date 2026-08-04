# FraudFlow

FraudFlow is a Java 21/Spring Boot learning project for an event-driven payment fraud workflow. It contains independent transaction, risk and case services plus a shared event contract module.

## Prerequisites

- Java 21
- Docker Desktop with Docker Compose

## Local infrastructure

Start Kafka, PostgreSQL, Redis and the two inspection UIs:

```powershell
docker compose up -d
docker compose ps
```

Kafka UI is available at <http://localhost:8080> and Redis Insight at <http://localhost:5540>. PostgreSQL exposes separate `transaction_db` and `case_db` databases.

Stop the infrastructure without deleting data:

```powershell
docker compose down
```

## Build and run

Build all modules from the repository root:

```powershell
.\mvnw.cmd verify
```

Run each service in a separate terminal:

```powershell
.\mvnw.cmd -pl transaction-service -am spring-boot:run
.\mvnw.cmd -pl risk-service -am spring-boot:run
.\mvnw.cmd -pl case-service -am spring-boot:run
```

The services listen on ports 8081, 8082 and 8083. Health endpoints:

- <http://localhost:8081/actuator/health>
- <http://localhost:8082/actuator/health>
- <http://localhost:8083/actuator/health>

## Transaction API

Create a transaction (TRY only):

```powershell
$body = @{
  customerId = "11111111-1111-1111-1111-111111111111"
  amountMinor = 12500
  currency = "TRY"
  paymentInstrumentId = "pi_demo_001"
  ipAddressId = "ip_demo_001"
  deviceId = "device_demo_001"
  countryCode = "TR"
} | ConvertTo-Json

Invoke-RestMethod -Method Post -Uri http://localhost:8081/api/v1/transactions `
  -Headers @{ "Idempotency-Key" = [guid]::NewGuid().ToString() } `
  -ContentType application/json -Body $body
```

Transaction detail and filtered list endpoints are available under `/api/v1/transactions`.
OpenAPI JSON is at <http://localhost:8081/v3/api-docs> and Swagger UI at
<http://localhost:8081/swagger-ui.html>.

## Risk evaluation

Risk Service consumes `payments.transaction-created.v1`, evaluates event-time windows in Redis
with one atomic Lua script and publishes `payments.risk-decision-made.v1`. Customer keys use the
`{customerId}` Redis hash tag. The current rules and score thresholds are documented in
`roadmap.md`; device history has a rolling 30-day TTL and temporary blocks last 15 minutes.

## Case API

Case Service creates an open case for `REVIEW`, an auto-closed record for `BLOCK`, and no case for
`ALLOW`. List and detail endpoints are under `/api/v1/cases`. Resolve an open case with
`POST /api/v1/cases/{id}/resolution`, an `Idempotency-Key` header, and an `ALLOW` or `BLOCK`
decision. Swagger UI is available at <http://localhost:8083/swagger-ui.html>.

Configuration can be overridden with the environment variables declared in each service's `application.yaml`. Local defaults contain development-only credentials and must not be reused outside the local environment.
