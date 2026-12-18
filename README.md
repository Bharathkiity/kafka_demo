# kafka_demo — ShopSphere E-Commerce Microservices Platform

[![ShopSphere CI](https://github.com/Bharathkiity/kafka_demo/actions/workflows/ci.yml/badge.svg)](https://github.com/Bharathkiity/kafka_demo/actions/workflows/ci.yml)

A production-style **Java 21 + Spring Boot 3.4.1 + Spring Cloud 2024.0.0** event-driven microservices platform built for 2–4 year Java developer mastery, completely isolated from `Employee-Management-System`.

---

## 1. Architecture & Port Map

| Component | Host Port | Storage / Role | Key Enterprise Patterns |
| --- | --- | --- | --- |
| **api-gateway** | `8088` | Reactive Spring Cloud Gateway + Redis rate limit | JWT authentication, Role-based access (`ADMIN` on product writes), `X-User-Id`/`X-User-Roles` header propagation, `X-Correlation-Id` filter, IP rate limiter |
| **auth-service** | `8185` | MySQL `auth_db` (`users`, `addresses`, `refresh_tokens`) | BCrypt hashing, JJWT access/refresh tokens, refresh revocation (`/logout`), user profile & shipping addresses |
| **product-service** | `8186` | MySQL `product_db` (`products` with SQL indexes) + Redis (`6380`) | Paginated/filtered/sorted `/api/v1/products`, Redis Cache-Aside (`shop-products::*`) & cache eviction on writes |
| **cart-service** | `8187` | MySQL `cart_db` (`cart_items`) | Shopping cart CRUD + Kafka consumer (`cart-group`) auto-clearing cart on `ORDER_CONFIRMED` |
| **order-service** | `8181` | MySQL `order_db` (`orders`, `order_items`, `outbox_events`) | **Stage A (Transactional Outbox)**, **Stage B (Saga Orchestrator)**, **`Idempotency-Key`**, Order cancellation/pagination, **Stage D (N+1 vs `JOIN FETCH`)** |
| **payment-service** | `8184` | MySQL `payment_db` (`payments`) | **Stage B (Charge + Refund Compensation on `ORDER_CANCELLED` & `POST /{paymentId}/refund`)**, **Stage C (Resilience4j `@CircuitBreaker`, `@Retry`, `@Bulkhead`)** |
| **inventory-service** | `8182` | MySQL `inventory_db` (`inventory`, `processed_events`, `failed_events`) + Redis (`6380`) | **Stage B (Atomic SQL stock deduction + `@Version`)**, **Stage C (Non-blocking `@RetryableTopic` + `@DltHandler`)**, **Stage D (Redis Cache-Aside)** |
| **notification-service** | `8183` | MySQL `notification_db` (`notification_logs`) | Independent consumer group (`notification-group`), idempotent logging by `eventId`, `POST /api/v1/notifications/test` |
| **MySQL 8.0** | `3308` | 7 isolated schemas (`auth_db` … `notification_db`) | Avoids local MySQL (`3306`) & Employee DB (`3307`) |
| **Redis 7** | `6380` | `shop-products::*`, `products::*`, Gateway rate-limit keys | Avoids Employee Redis (`6379`) |
| **Kafka 4.1 (KRaft)** | `9092` | `order-events`, `payment-events`, `inventory-commands`, `inventory-events`, `-retry-0/1/2`, `-dlt` (3 partitions each) | Keyed by `orderId` for per-order ordering across partitions |
| **Kafka UI** | `8085` | `http://localhost:8085` | Inspect topics, partitions, offsets, consumer group lag |
| **Prometheus / Grafana** | `9091` / `3002` | Scrapes `/actuator/prometheus` on all 8 services | JVM, HTTP latency, Resilience4j, Kafka & custom telemetry |

---

## 2. How to Start

1. Start Docker Desktop, then from `c:\Spring_Microservice\kafka-ecommerce-demo`:
```powershell
docker compose up -d --build
docker compose ps
```

2. Or run infrastructure in Docker and debug Java services in IntelliJ:
```powershell
docker compose up -d mysql redis kafka kafka-init kafka-ui prometheus grafana
```

---

## 3. Verification via Postman (`postman/Kafka-Ecommerce-Demo.postman_collection.json`)

Import `postman/Kafka-Ecommerce-Demo.postman_collection.json` into Postman:

1. **ShopSphere Gateway Flow (`http://localhost:8088`)**:
   - Register/Login (`/api/v1/auth/register` -> saves `jwtToken`)
   - Profile & Address (`/api/v1/users/me`, `/api/v1/users/me/addresses`)
   - Product Catalog pagination & Redis cache (`/api/v1/products/LAPTOP-101`)
   - RBAC Enforcement check (`USER` calling `POST /api/v1/products` returns `403 Forbidden`; `ADMIN` succeeds with `201 Created`)
   - Add to Cart (`/api/v1/cart/items`) -> Place Order with `Idempotency-Key` (`202 Accepted`) -> Replay same `Idempotency-Key` (`200 OK` returning exact same `orderId`) -> Verify cart auto-cleared after `ORDER_CONFIRMED`!
2. **Stages A–D Deep Dive**:
   - **Outbox + Happy Saga**: Order -> Outbox (`SENT`) -> Payment (`COMPLETED`) -> Inventory (`100 -> 98`) -> Notification (`ORDER_CREATED`, `ORDER_CONFIRMED`)
   - **Saga Compensation**: Order `9999` laptops (or cancel a confirmed order) -> Payment auto-refunds (`status = REFUNDED`)
   - **Resilience4j Circuit Breaker / Retry / Bulkhead**: Toggle `healthy=false` -> 3 orders trip Circuit Breaker to `OPEN` -> fail-fast fallback -> restore `healthy=true`
   - **Non-Blocking `@RetryableTopic` & DLT**: `RETRY-DEMO` flows through `inventory-commands-retry-0/1/2 -> -dlt`; malformed JSON poison pill routes to `inventory_db.failed_events`
   - **Redis Cache-Aside & N+1 vs `JOIN FETCH`**: Compare `/api/orders/demo-n-plus-1` (`1 + N` SQL queries) vs `/api/orders/demo-optimized` (`1` SQL query).

---

## 4. Database, Kafka & Observability Checks

- **MySQL Workbench**: Connect to `127.0.0.1:3308` (`root` / `root`) and inspect `auth_db`, `product_db`, `cart_db`, `order_db`, `payment_db`, `inventory_db`, `notification_db`.
- **Kafka UI**: Open `http://localhost:8085` -> **Topics** (`order-events`, `payment-events`, `inventory-commands`, `inventory-events`, `-dlt`) and **Consumers** (`order-saga-group`, `payment-group`, `inventory-group`, `notification-group`, `cart-group`).
- **Prometheus & Grafana**: `http://localhost:9091/targets` (verify all 8 `/actuator/prometheus` targets UP) and `http://localhost:3002` (`admin` / `admin`).
- **Redis CLI**: `docker exec kafka-demo-redis redis-cli KEYS "*"`

---

## 5. Automated Integration Tests

Each of the 8 microservices has its own Spring Boot / Embedded Kafka / H2 / MockMvc or WebTestClient test suite:

```powershell
# Run in any service directory (auth-service, product-service, cart-service, api-gateway,
# order-service, payment-service, inventory-service, notification-service):
mvn test
```

---

## 6. Continuous Integration (GitHub Actions CI — No Deployment)

Workflow file: [`.github/workflows/ci.yml`](.github/workflows/ci.yml)

This repository implements **Continuous Integration (CI)** up to Docker image verification — **Continuous Deployment (Docker Hub push / SSH EC2 deploy) is intentionally disabled**.

```text
Developer git push ──► GitHub Repo (main)
                          │
                          ├──► Job 1: validate-configs
                          │      • docker compose -f docker-compose.yml config --quiet
                          │      • Validate postman/*.json files & init configs
                          │
                          ├──► Job 2: build-and-test-services (8-service matrix)
                          │      • Java 21 (Temurin) + Maven cache
                          │      • mvn -B test  (JUnit 5 / MockMvc / EmbeddedKafka / H2)
                          │      • mvn -B package -DskipTests  (generate executable .jar)
                          │      • Upload Surefire test reports & JAR artifacts
                          │
                          ├──► Job 3: build-docker-images (8-service matrix, needs Job 1 & 2)
                          │      • Build every service Dockerfile with Buildx (push: false, load: true)
                          │      • Verify image exists on runner (NO Docker Hub push, NO EC2 deploy)
                          │
                          └──► Job 4: ci-summary
                                 • Writes final pass/fail status table to GitHub Actions Summary
```
