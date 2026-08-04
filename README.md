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

## Resilience behavior

HTTP requests may supply `X-Correlation-Id` as a UUID. When it is absent the service generates one;
the value is returned in the response and propagated through event envelopes and logging context.

Database-writing consumers claim each event in a `consumed_events` inbox within the same database
transaction as the business update. Consumer failures retry after 1, 5 and 30 seconds, then the
original record is published to `<topic>.dlt`. Unsupported event versions and invalid Kafka keys are
sent directly to the DLT without retrying.

Transactions still in `PENDING_RISK` after 30 seconds move atomically to `UNDER_REVIEW` and publish a
timeout event. Case Service creates one open `RISK_TIMEOUT` case for that transaction. A risk decision
arriving later is retained as evidence but cannot overwrite the manual-review state.

## Transactional outbox

Transaction and Case services write business data and their event envelope to `outbox_events` in one
PostgreSQL transaction. Scheduled publishers lock at most 100 unpublished rows with
`FOR UPDATE SKIP LOCKED`, wait for Kafka acknowledgement, and then set `published_at`. Re-publication
keeps the same event ID, so consumer inboxes make it harmless. Published rows older than seven days
are removed daily in batches of 1,000.

The sample request collection at `http/fraud-flow.http` covers health, ALLOW, REVIEW with manual
resolution, BLOCK, idempotent replay, filtering, and custom metrics. The `system-tests` Maven module
starts pinned Kafka, Redis, and PostgreSQL Testcontainers plus all three service application contexts
and exercises the ALLOW, REVIEW/resolution, and BLOCK flows over HTTP.

## Operations and failure inspection

Inspect consumer lag and group assignment:

```powershell
docker compose run --rm --entrypoint /opt/kafka/bin/kafka-consumer-groups.sh kafka-init `
  --bootstrap-server kafka:29092 --all-groups --describe
```

List DLT topics and inspect a poison message without changing application offsets:

```powershell
docker compose run --rm --entrypoint /opt/kafka/bin/kafka-topics.sh kafka-init `
  --bootstrap-server kafka:29092 --list | Select-String '\.dlt$'
docker compose run --rm --entrypoint /opt/kafka/bin/kafka-console-consumer.sh kafka-init `
  --bootstrap-server kafka:29092 --topic payments.transaction-created.v1.dlt `
  --from-beginning --max-messages 10
```

Inspect Redis risk keys and their remaining TTL. Replace the sample customer ID as needed:

```powershell
docker compose exec redis redis-cli --scan --pattern 'risk:{11111111-1111-1111-1111-111111111111}:*'
docker compose exec redis redis-cli TTL 'risk:{11111111-1111-1111-1111-111111111111}:devices'
docker compose exec redis redis-cli PTTL 'risk:{11111111-1111-1111-1111-111111111111}:temporary-block'
```

Inspect outbox backlog and publication attempts directly:

```powershell
docker compose exec postgres psql -U transaction_user -d transaction_db `
  -c "select topic, count(*), max(attempts) from outbox_events where published_at is null group by topic;"
docker compose exec postgres psql -U case_user -d case_db `
  -c "select topic, count(*), max(attempts) from outbox_events where published_at is null group by topic;"
```

Custom metrics are available below `/actuator/metrics`, including `fraudflow.outbox.backlog`,
`fraudflow.outbox.published`, `fraudflow.risk.decisions`, `fraudflow.risk.timeouts`, and
`fraudflow.kafka.dlt`. During an incident, check service health first, then outbox backlog, Kafka lag,
DLT records, and finally the customer-scoped Redis TTLs.

Configuration can be overridden with the environment variables declared in each service's `application.yaml`. Local defaults contain development-only credentials and must not be reused outside the local environment.
