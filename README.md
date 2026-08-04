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

Configuration can be overridden with the environment variables declared in each service's `application.yaml`. Local defaults contain development-only credentials and must not be reused outside the local environment.
