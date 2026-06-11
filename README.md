# Saga Pattern Demo — Choreography vs Orchestration

A complete, runnable demonstration of both Saga variants applied to an e-commerce order flow spanning four microservices.

---

## Quick Start

### 1. Start Kafka

```bash
docker compose up -d
# Kafka UI available at http://localhost:8080
```

### 2a. Run Choreography Variant (4 terminals)

```bash
# Terminal 1
cd choreography/order-service
mvn spring-boot:run

# Terminal 2
cd choreography/payment-service
mvn spring-boot:run

# Terminal 3
cd choreography/inventory-service
mvn spring-boot:run

# Terminal 4
cd choreography/shipping-service
mvn spring-boot:run
```

### 2b. Run Orchestration Variant (5 terminals)

```bash
# Terminal 1 — orchestrator drives the saga
cd orchestration/orchestrator-service
mvn spring-boot:run

# Terminals 2-5 — participant services
cd orchestration/payment-service   && mvn spring-boot:run
cd orchestration/inventory-service && mvn spring-boot:run
cd orchestration/shipping-service  && mvn spring-boot:run
```

---

## curl Commands

### Choreography — Happy Path

```bash
# POST to order-service (port 8081)
curl -s -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "00000000-0000-0000-0000-000000000001",
    "productId":  "PROD-001",
    "quantity":   2,
    "amount":     "99.99"
  }' | jq .

# Copy the orderId from the response, then poll status:
curl -s http://localhost:8081/orders/{orderId}/saga-status | jq .
```

Expected final status: `"status": "CONFIRMED"`

### Choreography — Compensation (Inventory Failure)

```bash
# Start inventory-service with the out-of-stock flag:
INVENTORY_OUT_OF_STOCK_PRODUCT=PROD-FAIL \
  mvn spring-boot:run -pl choreography/inventory-service

# Order with that product ID:
curl -s -X POST http://localhost:8081/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "00000000-0000-0000-0000-000000000001",
    "productId":  "PROD-FAIL",
    "quantity":   1,
    "amount":     "49.99"
  }' | jq .
```

Expected final status: `"status": "CANCELLED"` — payment is reversed automatically.

### Orchestration — Happy Path

```bash
# POST to orchestrator-service (port 8090)
curl -s -X POST http://localhost:8090/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "00000000-0000-0000-0000-000000000001",
    "productId":  "PROD-001",
    "quantity":   2,
    "amount":     "99.99"
  }' | jq .

# Check saga state (use orderId from response):
curl -s http://localhost:8090/orders/{orderId}/saga-status | jq .
```

Expected final `state`: `"COMPLETED"`

### Orchestration — Compensation

```bash
# Start inventory-service with flag:
INVENTORY_OUT_OF_STOCK_PRODUCT=PROD-FAIL \
  mvn spring-boot:run -pl orchestration/inventory-service

curl -s -X POST http://localhost:8090/orders \
  -H "Content-Type: application/json" \
  -d '{
    "customerId": "00000000-0000-0000-0000-000000000001",
    "productId":  "PROD-FAIL",
    "quantity":   3,
    "amount":     "150.00"
  }' | jq .
```

Expected final `state`: `"FAILED"` — orchestrator issues ReversePayment automatically.

---

## Run Integration Tests

```bash
# Tests use embedded Kafka — no Docker needed
mvn test -pl choreography/order-service
mvn test -pl orchestration/orchestrator-service
```

---

## Architecture

### Choreography — Happy Path

```mermaid
sequenceDiagram
    participant Client
    participant Order as order-service :8081
    participant Payment as payment-service :8082
    participant Inventory as inventory-service :8083
    participant Shipping as shipping-service :8084
    participant K as Kafka

    Client->>Order: POST /orders
    Order->>K: ORDER_CREATED
    K->>Payment: ORDER_CREATED
    Payment->>K: PAYMENT_COMPLETED
    K->>Inventory: PAYMENT_COMPLETED
    Inventory->>K: INVENTORY_RESERVED
    K->>Shipping: INVENTORY_RESERVED
    Shipping->>K: SHIPPING_SCHEDULED
    K->>Order: SHIPPING_SCHEDULED
    Order-->>Order: status=CONFIRMED
```

### Choreography — Compensation Path

```mermaid
sequenceDiagram
    participant Order as order-service
    participant Payment as payment-service
    participant Inventory as inventory-service
    participant K as Kafka

    Note over Inventory: out-of-stock flag set
    K->>Inventory: PAYMENT_COMPLETED
    Inventory->>K: INVENTORY_FAILED
    K->>Payment: INVENTORY_FAILED
    Payment-->>Payment: reverse payment
    Payment->>K: PAYMENT_REVERSED
    K->>Order: PAYMENT_REVERSED
    Order-->>Order: status=CANCELLED
```

### Orchestration — Happy Path

```mermaid
sequenceDiagram
    participant Client
    participant Orch as orchestrator :8090
    participant DB as orchestrator DB<br/>(outbox)
    participant Payment as payment-service :8092
    participant Inventory as inventory-service :8093
    participant Shipping as shipping-service :8094

    Client->>Orch: POST /orders
    Orch->>DB: save(SagaInstance, OutboxEvent[ProcessPayment])
    DB-->>Payment: CMD: ProcessPayment
    Payment-->>Orch: REPLY: PAYMENT_SUCCESS
    Orch->>DB: state=INVENTORY_PENDING, OutboxEvent[ReserveInventory]
    DB-->>Inventory: CMD: ReserveInventory
    Inventory-->>Orch: REPLY: INVENTORY_SUCCESS
    Orch->>DB: state=SHIPPING_PENDING, OutboxEvent[ScheduleShipping]
    DB-->>Shipping: CMD: ScheduleShipping
    Shipping-->>Orch: REPLY: SHIPPING_SUCCESS
    Orch->>DB: state=COMPLETED
```

### Orchestration — Compensation Path

```mermaid
sequenceDiagram
    participant Orch as orchestrator
    participant DB as orchestrator DB
    participant Inventory as inventory-service
    participant Payment as payment-service

    Note over Inventory: out-of-stock flag set
    DB-->>Inventory: CMD: ReserveInventory
    Inventory-->>Orch: REPLY: INVENTORY_FAILURE
    Orch->>DB: state=COMPENSATING_PAYMENT, OutboxEvent[ReversePayment]
    DB-->>Payment: CMD: ReversePayment
    Payment-->>Orch: REPLY: PAYMENT_REVERSED
    Orch->>DB: state=FAILED
```

### Saga State Machine (Orchestration)

```mermaid
stateDiagram-v2
    [*] --> PAYMENT_PENDING : saga started
    PAYMENT_PENDING --> INVENTORY_PENDING : PAYMENT_SUCCESS
    PAYMENT_PENDING --> FAILED : PAYMENT_FAILURE
    INVENTORY_PENDING --> SHIPPING_PENDING : INVENTORY_SUCCESS
    INVENTORY_PENDING --> COMPENSATING_PAYMENT : INVENTORY_FAILURE
    SHIPPING_PENDING --> COMPLETED : SHIPPING_SUCCESS
    SHIPPING_PENDING --> COMPENSATING_INVENTORY : SHIPPING_FAILURE
    COMPENSATING_INVENTORY --> COMPENSATING_PAYMENT : INVENTORY_RELEASED
    COMPENSATING_PAYMENT --> FAILED : PAYMENT_REVERSED
    COMPLETED --> [*]
    FAILED --> [*]
```

---

## Comparison: Choreography vs Orchestration

| Dimension | Choreography | Orchestration |
|-----------|-------------|---------------|
| **Coupling** | Services are coupled to each other's event contracts; every service must know which topics to watch | Services only coupled to the orchestrator's command/reply topics; no service-to-service awareness |
| **Complexity** | Distributed — logic spread across all services. Hard to see the full flow in one place | Centralised — saga state machine in one service. Easy to understand the whole flow |
| **Visibility** | No single place to observe overall saga progress. Need to correlate logs across services | Orchestrator DB has the current `SagaState` for every saga — trivial to query |
| **Failure handling** | Each service must know which compensating events to emit. Risk of missing a compensation step | Orchestrator explicitly issues compensation commands in the right order |
| **Single point of failure** | None — any service can restart independently | Orchestrator is critical; if it is down, no new sagas can progress (though Outbox + persistent state means it recovers cleanly) |
| **Testing** | Hard to integration-test the full flow end-to-end; need all services up | Orchestrator state machine can be unit-tested in isolation via `SagaManager` |
| **Cyclic dependencies** | Real risk — if Service A listens to Service B's events AND vice versa | None — all communication flows through the orchestrator |
| **When to use** | Simple linear flows (≤3 steps), teams that own all services, lower operational complexity required | Complex non-linear flows, many teams, strong observability needs, strict ordering of compensations |

---

## Design Decisions

### Outbox Pattern (Orchestration only)
The orchestrator writes a command payload to the `outbox_events` table **in the same transaction** as the `SagaInstance` state update. A background poller (`OutboxPoller`) reads unpublished rows and sends them to Kafka. This eliminates the dual-write problem: if the JVM crashes after writing to Kafka but before updating the DB (or vice versa), the message either goes and the saga advances, or doesn't and the poller retries.

### Idempotency
Each service maintains a `processed_events` table keyed on `sagaId + eventType`. Before processing any event the listener checks for a duplicate. This makes the Kafka consumers safe under at-least-once delivery.

### Type-headers off for deserialization
All services use `JsonDeserializer.USE_TYPE_INFO_HEADERS=false` and provide explicit `VALUE_DEFAULT_TYPE`. This avoids tight class-name coupling across service boundaries (a common source of `ClassNotFoundException` in distributed Spring Kafka setups).

### Commands carry full context (Orchestration)
Commands include all data the downstream service needs (amount, productId, quantity) so participant services never need to call back to the orchestrator or another service to complete their work — they stay truly independent.
