# ArthYantram

**ArthYantram** is a modular monolith payment orchestration, connected banking, and settlement reconciliation engine built with **Java 17**, **Spring Boot**, and **Spring Modulith**.

It models the full lifecycle of a real-world payout system—from atomic double-entry ledger transfers and encrypted bank disbursements to concurrent webhook deduplication, Kafka-backed notifications, and T+2 Slowly Changing Dimension (SCD Type 2) reconciliation.

---

## Key Engineering Guarantees

* **Deadlock-Free Atomic Transfers:** Deterministic `SELECT ... FOR UPDATE` row locking (accounts locked in ascending ID order) inside strict `@Transactional` boundaries with append-only `BigDecimal` ledger entries.
* **Multi-Pod Safe Payouts:** Scheduled fund disbursement using `SELECT ... FOR UPDATE SKIP LOCKED` so horizontal replicas never double-disburse the same transaction.
* **Bank-Agnostic Connected Banking:** Strategy-based bank adapters (`ConnectedBankClient`) with per-owner encrypted RSA/AES-256 credentials, protected by Resilience4j rate limiting and circuit breaking.
* **Two-Layer Webhook Deduplication:** Fast `200 OK` HMAC-verified ingestion combining a Redis distributed lock (`SETNX`) with a PostgreSQL `UNIQUE` constraint to handle concurrent duplicate bank callbacks safely.
* **Reliable Event Delivery:** Transactional Outbox pattern relaying ledger state transitions to Apache Kafka with idempotent consumer groups, non-blocking exponential backoff retries, and Dead Letter Queue (DLQ) replay.
* **Immutable Audit History:** T+2 settlement reconciliation using **SCD Type 2** versioning (`effective_from`, `effective_to`, `is_current`) so financial history is never overwritten.

---

## Architecture

ArthYantram is structured as a **Modular Monolith** enforced by **Spring Modulith** boundary verification tests. Each business capability lives in an isolated top-level module with zero circular dependencies:

| Module | Package | Responsibilities |
| :--- | :--- | :--- |
| **1. Accounts & Ledger** | `com.arthyantram.accounts` | Owner, beneficiary, and internal accounts; internal/beneficiary transfers; immutable double-entry ledger; idempotency keys. |
| **2. Distribution & Connected Banking** | `com.arthyantram.distribution` | Distribution transactions; `DistributeFundsJob` (`SKIP LOCKED`); `ApiBankingCredentialService`; encrypted partner bank API adapters. |
| **3. Webhook Ingestion & Normalisation** | `com.arthyantram.webhooks` | Stateless HMAC/AES-secured `/webhooks/{bank}` endpoints; Redis + DB deduplication; canonical event normalisation; atomic ledger apply + outbox write. |
| **4. Notification Engine** | `com.arthyantram.notifications` | Outbox relay to Kafka (`payment-events`); idempotent channel consumers (webhook, SMS, alert); per-merchant rate limiting, circuit breaking, and DLQ retries. |
| **5. Reconciliation System** | `com.arthyantram.reconciliation` | T+2 bank settlement CSV ingestion; discrepancy detection (`MISSING_WEBHOOK`, `AMOUNT_MISMATCH`, `STUCK_PENDING`); SCD Type 2 audit history & resolution API. |

### Project Structure

```text
src/main/java/com/arthyantram/
├── accounts/         # Owner/beneficiary/internal accounts, transactions, ledger
├── distribution/     # Payout jobs, encrypted credentials, bank adapters
├── webhooks/         # Secured bank callbacks, dedup locks, payload normalisers
├── notifications/    # Outbox relay, Kafka consumers, Resilience4j, DLQ
└── reconciliation/   # T+2 settlement matcher, SCD Type 2 audit records
```

---

## Tech Stack

| Layer | Technology |
| :--- | :--- |
| **Language & Framework** | Java 17, Spring Boot 4.x, Spring Modulith, Spring Security, Spring Data JPA |
| **Database & Migrations** | PostgreSQL 16, Liquibase |
| **Messaging & Concurrency** | Apache Kafka, Redis |
| **Resilience** | Resilience4j (RateLimiter, CircuitBreaker) |
| **Testing & Local Infra** | JUnit 5, Testcontainers, Docker Compose, WireMock / Mock Bank Service |

---

## Local Development Setup

Infrastructure (PostgreSQL, and later Redis & Kafka) runs inside Docker Compose while the Spring Boot application runs natively for fast iteration and IDE debugging.

### Prerequisites
* **Java 17** (JDK)
* **Docker** & **Docker Compose**

### Run Locally

```bash
# 1. Clone the repository
git clone [https://github.com/YOUR_USERNAME/arthyantram.git](https://github.com/YOUR_USERNAME/arthyantram.git)
cd arthyantram

# 2. Start the application (Spring Boot Docker Compose automatically boots PostgreSQL)
./mvnw spring-boot:run
```

### Verify Health

```bash
curl http://localhost:8080/actuator/health
# Expected: {"status":"UP"}
```

### Run Tests (including Testcontainers & Modulith Verification)

```bash
./mvnw test
```

---

## Implementation Roadmap

### Milestone 1: Accounts & Core Transactions
- [x] **T-01:** Project & Modular Monolith bootstrap (Docker Compose, Liquibase, Actuator)
- [ ] **T-02:** Account schema & REST APIs (`owner_accounts`, `beneficiary_accounts`, `internal_accounts`)
- [ ] **T-03:** Transaction & immutable ledger schema (`BigDecimal`, idempotency, state machine)
- [ ] **T-04:** Atomic transfers with deterministic `SELECT ... FOR UPDATE` & 20-thread concurrency test

### Milestone 2: Distribution & Connected Banking
- [ ] **T-05:** Local Mock Bank server (encrypted payload verification, fault injection, duplicate webhooks)
- [ ] **T-06:** `ApiBankingCredentialService` (per-owner RSA/AES credentials encrypted at rest)
- [ ] **T-07:** Connected Banking client layer (Strategy adapters + Resilience4j rate limit & circuit breaker)
- [ ] **T-08:** `DistributeFundsJob` with `SKIP LOCKED` verified across multiple app instances

### Milestone 3: Webhook Ingestion & Normalisation
- [ ] **T-09:** Fast secured `/webhooks/{bank}` endpoint (HMAC-SHA256 verification & AES-256 decryption)
- [ ] **T-10:** Two-layer deduplication (Redis distributed lock + PostgreSQL unique index)
- [ ] **T-11:** Per-bank `WebhookNormalizer` mapping raw payloads to canonical payment events
- [ ] **T-12:** Idempotent ledger updates & atomic Transactional Outbox writes

### Milestone 4: Notification Engine
- [ ] **T-13:** `SKIP LOCKED` Outbox relay publishing keyed events to Kafka (`payment-events`)
- [ ] **T-14:** Idempotent Kafka channel consumers (`webhook-group`, `sms-group`, `alert-group`)
- [ ] **T-15:** Per-channel Resilience4j rate limiter & circuit breaker fault tests
- [ ] **T-16:** Non-blocking exponential backoff retries, DLQ parking, and replay endpoint

### Milestone 5: Reconciliation System
- [ ] **T-17:** SCD Type 2 `reconciliation_records` schema with partial unique current-row constraint
- [ ] **T-18:** T+2 settlement CSV ingestion & discrepancy matcher
- [ ] **T-19:** Discrepancy resolution API with SCD row versioning & compensating ledger entries
- [ ] **T-20:** Full end-to-end Testcontainers lifecycle proof (payout → webhook → Kafka → reconciliation)
