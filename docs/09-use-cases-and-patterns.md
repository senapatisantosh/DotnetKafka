# 09 — Use Cases & Architecture Patterns

## Pattern 1: Event Sourcing

Store all state changes as a sequence of events. Rebuild state by replaying the event log.

```mermaid
graph TB
    subgraph "Command Side"
        CMD["Command: PlaceOrder"]
        VALIDATE["Validate business rules"]
        EVENT["Emit: OrderPlaced event"]
        CMD --> VALIDATE --> EVENT
    end

    subgraph "Event Store (Kafka Topic)"
        TOPIC["orders-events topic<br/>cleanup.policy=delete<br/>retention=forever"]
        E1["OrderCreated<br/>{id:1, items:[A,B]}"]
        E2["ItemAdded<br/>{id:1, item:C}"]
        E3["OrderPaid<br/>{id:1, amount:150}"]
        E4["OrderShipped<br/>{id:1, tracking:XYZ}"]
        E1 --> E2 --> E3 --> E4
    end

    subgraph "Query Side (Projections)"
        P1["Order Status View<br/>Consumer → PostgreSQL"]
        P2["Analytics View<br/>Consumer → Elasticsearch"]
        P3["Notification View<br/>Consumer → Email Service"]
    end

    EVENT --> TOPIC
    TOPIC --> P1
    TOPIC --> P2
    TOPIC --> P3

    REPLAY["REPLAY: Rebuild any view<br/>by consuming from beginning<br/>(Kafka superpower!)"]

    style TOPIC fill:#e74c3c,stroke:#c0392b,color:#fff
    style REPLAY fill:#f39c12,stroke:#e67e22,color:#fff
```

### Event Sourcing Sequence

```mermaid
sequenceDiagram
    participant API as Command API
    participant STORE as Kafka (Event Store)
    participant P1 as Read Model (SQL DB)
    participant P2 as Search Index (ES)

    API->>STORE: OrderCreated {orderId: 1, items: [A,B], total: $100}
    STORE-->>P1: Consume → INSERT INTO orders
    STORE-->>P2: Consume → Index order document

    API->>STORE: OrderPaid {orderId: 1, method: "card"}
    STORE-->>P1: Consume → UPDATE orders SET status='paid'
    STORE-->>P2: Consume → Update document

    Note over STORE: Bug found in search index!

    P2->>STORE: Reset offset to beginning
    STORE-->>P2: Replay ALL events
    Note over P2: Rebuild entire search index<br/>from event history
```

---

## Pattern 2: CQRS (Command Query Responsibility Segregation)

```mermaid
graph TB
    subgraph "Command Side (Write)"
        CMD_API["Write API<br/>/orders POST"]
        CMD_VAL["Validate & Process"]
        CMD_PROD["Kafka Producer"]
        CMD_TOPIC["orders-commands topic"]

        CMD_API --> CMD_VAL --> CMD_PROD --> CMD_TOPIC
    end

    subgraph "Event Processing"
        PROCESSOR["Command Processor<br/>(Consumer)"]
        EVENT_TOPIC["order-events topic"]
        CMD_TOPIC --> PROCESSOR --> EVENT_TOPIC
    end

    subgraph "Query Side (Read)"
        Q_CONSUMER["Projection Consumer"]
        Q_DB[(Read-Optimized DB<br/>Denormalized views)]
        Q_API["Read API<br/>/orders GET"]

        EVENT_TOPIC --> Q_CONSUMER --> Q_DB
        Q_DB --> Q_API
    end

    WRITE_CLIENT["Client Write"] --> CMD_API
    READ_CLIENT["Client Read"] --> Q_API

    style CMD_TOPIC fill:#e74c3c,stroke:#c0392b,color:#fff
    style EVENT_TOPIC fill:#3498db,stroke:#2980b9,color:#fff
    style Q_DB fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Pattern 3: Saga (Distributed Transaction)

```mermaid
sequenceDiagram
    participant OS as Order Service
    participant OT as orders topic
    participant PS as Payment Service
    participant PT as payments topic
    participant IS as Inventory Service
    participant IT as inventory topic
    participant NS as Notification Service

    OS->>OT: OrderCreated {orderId: 1}

    PS->>OT: Consume OrderCreated
    PS->>PS: Process payment
    PS->>PT: PaymentCompleted {orderId: 1}

    IS->>PT: Consume PaymentCompleted
    IS->>IS: Reserve inventory
    IS->>IT: InventoryReserved {orderId: 1}

    NS->>IT: Consume InventoryReserved
    NS->>NS: Send confirmation email

    Note over OS,NS: Happy path complete!

    Note over OS,NS: COMPENSATION (if payment fails):

    PS->>PT: PaymentFailed {orderId: 1, reason: "insufficient funds"}
    OS->>PT: Consume PaymentFailed
    OS->>OT: OrderCancelled {orderId: 1}
    NS->>OT: Consume OrderCancelled
    NS->>NS: Send cancellation email
```

### Saga Orchestration vs Choreography

```mermaid
graph TB
    subgraph "Choreography (Event-Driven)"
        CH_NOTE["Each service reacts to events<br/>No central coordinator<br/>Simpler but harder to track"]
        CH_1["Order Service"] -->|"OrderCreated"| CH_2["Payment Service"]
        CH_2 -->|"PaymentDone"| CH_3["Inventory Service"]
        CH_3 -->|"StockReserved"| CH_4["Shipping Service"]
    end

    subgraph "Orchestration (Central Coordinator)"
        OR_NOTE["Saga Orchestrator controls flow<br/>Central coordination<br/>Easier to track and debug"]
        OR_SAG["Saga Orchestrator"]
        OR_SAG -->|"1. Process payment"| OR_P["Payment"]
        OR_SAG -->|"2. Reserve stock"| OR_I["Inventory"]
        OR_SAG -->|"3. Ship order"| OR_S["Shipping"]
        OR_P -->|"result"| OR_SAG
        OR_I -->|"result"| OR_SAG
        OR_S -->|"result"| OR_SAG
    end

    style CH_NOTE fill:#3498db,stroke:#2980b9,color:#fff
    style OR_NOTE fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Pattern 4: Outbox Pattern

Solve the dual-write problem: how to atomically update a database AND publish to Kafka.

```mermaid
graph TB
    subgraph "Problem: Dual Write"
        API["API: Create Order"]
        DB_WRITE["1. Write to Database"]
        KAFKA_WRITE["2. Publish to Kafka"]
        FAIL["If crash between 1 and 2:<br/>DB has data, Kafka doesn't<br/>= INCONSISTENCY"]

        API --> DB_WRITE --> KAFKA_WRITE
        DB_WRITE -.-> FAIL
    end

    subgraph "Solution: Outbox Pattern"
        API2["API: Create Order"]
        TXN["DB Transaction:"]
        DB2["1. INSERT INTO orders"]
        OUTBOX["2. INSERT INTO outbox_events"]
        CDC["Debezium CDC connector<br/>reads outbox table changes"]
        KAFKA2["Kafka: order-events topic"]

        API2 --> TXN
        TXN --> DB2
        TXN --> OUTBOX
        OUTBOX --> CDC --> KAFKA2
    end

    style FAIL fill:#e74c3c,stroke:#c0392b,color:#fff
    style TXN fill:#2ecc71,stroke:#27ae60,color:#fff
    style CDC fill:#f39c12,stroke:#e67e22,color:#fff
```

### Outbox Table Schema

```mermaid
graph LR
    subgraph "outbox_events table"
        direction TB
        COL["| id (UUID) | aggregate_type | aggregate_id | event_type | payload (JSON) | created_at | published |<br/>| --- | --- | --- | --- | --- | --- | --- |<br/>| abc-123 | Order | O-789 | OrderCreated | {items:[...]} | 2024-01-15 | false |<br/>| def-456 | Order | O-789 | OrderPaid | {amount:150} | 2024-01-15 | false |"]
    end

    CDC["Debezium reads WAL<br/>(Postgres) or Binlog (MySQL)<br/>Publishes to Kafka<br/>Marks as published"]

    style CDC fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Pattern 5: Change Data Capture (CDC)

```mermaid
graph LR
    subgraph "Source Database"
        DB[(PostgreSQL)]
        WAL["Write-Ahead Log<br/>(WAL)"]
        DB --> WAL
    end

    subgraph "CDC Connector"
        DEBEZIUM["Debezium<br/>Kafka Connect"]
        WAL --> DEBEZIUM
    end

    subgraph "Kafka Topics"
        T1["db.public.orders<br/>All INSERT/UPDATE/DELETE"]
        T2["db.public.customers<br/>All changes"]
        T3["db.public.products<br/>All changes"]
    end

    subgraph "Consumers"
        ES["Elasticsearch<br/>(Search index)"]
        CACHE["Redis<br/>(Cache invalidation)"]
        DW["Data Warehouse<br/>(Analytics)"]
        AUDIT["Audit Log<br/>(Compliance)"]
    end

    DEBEZIUM --> T1
    DEBEZIUM --> T2
    DEBEZIUM --> T3

    T1 --> ES
    T1 --> CACHE
    T1 --> DW
    T1 --> AUDIT

    style DEBEZIUM fill:#e74c3c,stroke:#c0392b,color:#fff
    style WAL fill:#f39c12,stroke:#e67e22,color:#fff
```

### CDC Message Format

```mermaid
graph TB
    subgraph "CDC Event (Debezium Format)"
        direction TB
        KEY["Key: {orderId: 789}"]
        BEFORE["before: {status: 'pending', amount: 100}<br/>(previous state)"]
        AFTER["after: {status: 'shipped', amount: 100}<br/>(new state)"]
        OP["op: 'u' (update)<br/>c=create, u=update, d=delete, r=read"]
        SOURCE["source: {db: 'orders', table: 'orders',<br/>lsn: 12345, ts_ms: 1705312800000}"]
    end

    style KEY fill:#3498db,stroke:#2980b9,color:#fff
    style BEFORE fill:#f39c12,stroke:#e67e22,color:#fff
    style AFTER fill:#2ecc71,stroke:#27ae60,color:#fff
    style OP fill:#9b59b6,stroke:#8e44ad,color:#fff
```

---

## Pattern 6: API Gateway with Kafka

```mermaid
sequenceDiagram
    participant Client
    participant GW as API Gateway
    participant K as Kafka
    participant SVC as Order Service
    participant REPLY as Reply Topic

    Note over Client,REPLY: Asynchronous Request-Reply Pattern

    Client->>GW: POST /orders {items: [...]}
    GW->>GW: Generate correlationId=abc-123
    GW->>K: Produce to "order-commands"<br/>Header: correlation-id=abc-123<br/>Header: reply-to=order-replies
    GW-->>Client: 202 Accepted<br/>{trackingId: "abc-123"}

    SVC->>K: Consume from "order-commands"
    SVC->>SVC: Process order
    SVC->>REPLY: Produce to "order-replies"<br/>Header: correlation-id=abc-123

    Client->>GW: GET /orders/status/abc-123
    GW->>REPLY: Lookup by correlation-id
    GW-->>Client: 200 {status: "completed", orderId: "O-789"}
```

---

## Pattern 7: Event-Driven Microservices

```mermaid
graph TB
    subgraph "Microservices Architecture"
        subgraph "Order Service"
            OS_API["REST API"]
            OS_PROD["Producer"]
            OS_CON["Consumer"]
        end

        subgraph "Kafka"
            T_ORDERS["orders topic"]
            T_PAYMENTS["payments topic"]
            T_INVENTORY["inventory topic"]
            T_SHIPPING["shipping topic"]
            T_NOTIFY["notifications topic"]
        end

        subgraph "Payment Service"
            PS_CON["Consumer"]
            PS_PROD["Producer"]
        end

        subgraph "Inventory Service"
            IS_CON["Consumer"]
            IS_PROD["Producer"]
        end

        subgraph "Shipping Service"
            SS_CON["Consumer"]
            SS_PROD["Producer"]
        end

        subgraph "Notification Service"
            NS_CON["Consumer"]
        end
    end

    OS_PROD --> T_ORDERS
    T_ORDERS --> PS_CON
    PS_PROD --> T_PAYMENTS
    T_PAYMENTS --> IS_CON
    IS_PROD --> T_INVENTORY
    T_INVENTORY --> SS_CON
    SS_PROD --> T_SHIPPING
    T_ORDERS --> NS_CON
    T_PAYMENTS --> NS_CON
    T_SHIPPING --> NS_CON

    style T_ORDERS fill:#e74c3c,stroke:#c0392b,color:#fff
    style T_PAYMENTS fill:#3498db,stroke:#2980b9,color:#fff
    style T_INVENTORY fill:#2ecc71,stroke:#27ae60,color:#fff
    style T_SHIPPING fill:#f39c12,stroke:#e67e22,color:#fff
    style T_NOTIFY fill:#9b59b6,stroke:#8e44ad,color:#fff
```

---

## When to Use Kafka vs Alternatives

```mermaid
graph TB
    Q{What do you need?}

    Q -->|"Simple task queue<br/>Request/Response"| SB["Azure Service Bus<br/>or RabbitMQ<br/>─────────────<br/>Built-in DLQ<br/>Message sessions<br/>Scheduled delivery"]

    Q -->|"High-throughput streaming<br/>Event log / replay"| KAFKA["Apache Kafka<br/>─────────────<br/>Millions msg/s<br/>Replay capability<br/>Stream processing"]

    Q -->|"Pub/Sub notifications<br/>Fan-out to many"| BOTH["Both work<br/>─────────────<br/>SB: Topics + Subscriptions<br/>Kafka: Topics + Consumer Groups"]

    Q -->|"Event sourcing<br/>Audit log"| KAFKA2["Kafka<br/>─────────────<br/>Immutable log<br/>Infinite retention<br/>Replay from any point"]

    Q -->|"Workflow orchestration<br/>Long-running processes"| SB2["Service Bus<br/>+ Durable Functions<br/>─────────────<br/>Sessions, scheduling<br/>Built-in retry/DLQ"]

    style SB fill:#0078d4,stroke:#005a9e,color:#fff
    style KAFKA fill:#e74c3c,stroke:#c0392b,color:#fff
    style KAFKA2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style SB2 fill:#0078d4,stroke:#005a9e,color:#fff
```
