# 18 — Topic Design Cookbook

> Recipes for designing topics, keys, and partitions for common scenarios.

---

## Decision Framework

```mermaid
flowchart TB
    START["Design a Topic"] --> Q1{"Single event type<br/>or multiple?"}

    Q1 -->|"Single"| SINGLE["One topic per event type<br/>orders.created<br/>orders.shipped"]
    Q1 -->|"Multiple"| Q2{"Related lifecycle?"}

    Q2 -->|"Yes"| COMBINED["One topic per entity<br/>orders (all order events)<br/>Key = orderId"]
    Q2 -->|"No"| SEPARATE["Separate topics<br/>orders.created<br/>payments.processed"]

    SINGLE --> Q3{"Need ordering?"}
    COMBINED --> Q3
    SEPARATE --> Q3

    Q3 -->|"Per entity"| KEY_ENTITY["Key = entityId<br/>e.g., customerId, orderId"]
    Q3 -->|"Per group"| KEY_GROUP["Key = groupId<br/>e.g., region, tenantId"]
    Q3 -->|"No ordering"| KEY_NULL["Key = null<br/>Round-robin distribution"]

    KEY_ENTITY --> PART["Choose partition count"]
    KEY_GROUP --> PART
    KEY_NULL --> PART

    style SINGLE fill:#3498db,stroke:#2980b9,color:#fff
    style COMBINED fill:#2ecc71,stroke:#27ae60,color:#fff
    style SEPARATE fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Recipe 1: E-Commerce Order System

```mermaid
graph TB
    subgraph "Topics"
        T1["ecommerce.order.events<br/>Partitions: 12, RF: 3<br/>Key: orderId<br/>Retention: 30 days"]
        T2["ecommerce.payment.events<br/>Partitions: 6, RF: 3<br/>Key: orderId<br/>Retention: 90 days"]
        T3["ecommerce.inventory.events<br/>Partitions: 6, RF: 3<br/>Key: productId<br/>Retention: 7 days"]
        T4["ecommerce.notification.commands<br/>Partitions: 3, RF: 3<br/>Key: customerId<br/>Retention: 1 day"]
        T5["ecommerce.order.dlq<br/>Partitions: 1, RF: 3<br/>Retention: 365 days"]
        T6["ecommerce.customer.state<br/>Partitions: 6, RF: 3<br/>Key: customerId<br/>Compact: true"]
    end

    subgraph "Event Flow"
        API["Order API"] -->|"OrderCreated"| T1
        T1 -->|"consume"| PAY["Payment Service"]
        PAY -->|"PaymentProcessed"| T2
        T2 -->|"consume"| INV["Inventory Service"]
        INV -->|"StockReserved"| T3
        T3 -->|"consume"| NOTIFY["Notification Service"]
        NOTIFY -->|"SendEmail"| T4
    end

    style T1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style T6 fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Recipe 2: User Activity Tracking

```mermaid
graph TB
    subgraph "Topics"
        T1["tracking.clickstream<br/>Partitions: 30, RF: 3<br/>Key: null (round-robin)<br/>Retention: 3 days<br/>Compression: lz4<br/><br/>High volume: 100K+ msg/s<br/>No ordering needed"]

        T2["tracking.sessions<br/>Partitions: 12, RF: 3<br/>Key: sessionId<br/>Retention: 7 days<br/><br/>Session events ordered"]

        T3["tracking.user-profiles<br/>Partitions: 6, RF: 3<br/>Key: userId<br/>Compact: true<br/><br/>Latest state per user"]
    end

    WEB["Web App"] -->|"clicks, scrolls, views"| T1
    T1 -->|"sessionize"| STREAM["Stream Processor"]
    STREAM -->|"session events"| T2
    STREAM -->|"update profile"| T3

    style T1 fill:#3498db,stroke:#2980b9,color:#fff
    style T3 fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Recipe 3: IoT Sensor Data

```mermaid
graph TB
    subgraph "Topics"
        T1["iot.telemetry.raw<br/>Partitions: 50, RF: 3<br/>Key: deviceId<br/>Retention: 24 hours<br/>Compression: snappy<br/><br/>Massive volume per device<br/>Ordered per device"]

        T2["iot.telemetry.aggregated<br/>Partitions: 12, RF: 3<br/>Key: deviceId<br/>Retention: 90 days<br/><br/>1-minute aggregates"]

        T3["iot.alerts<br/>Partitions: 6, RF: 3<br/>Key: deviceId<br/>Retention: 365 days<br/><br/>Threshold breaches"]

        T4["iot.device.state<br/>Partitions: 12, RF: 3<br/>Key: deviceId<br/>Compact: true<br/><br/>Latest device status"]
    end

    SENSORS["1000+ Sensors"] --> T1
    T1 --> AGG["Aggregation<br/>1-min windows"]
    AGG --> T2
    T1 --> DETECT["Anomaly<br/>Detection"]
    DETECT --> T3
    T1 --> STATE["State<br/>Updater"]
    STATE --> T4

    style T1 fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Recipe 4: Multi-Tenant SaaS

```mermaid
graph TB
    subgraph "Option A: Shared Topics"
        SA["saas.events<br/>Partitions: 30<br/>Key: tenantId:entityId<br/><br/>All tenants share one topic<br/>Simple operations<br/>Hard to isolate noisy tenants"]
    end

    subgraph "Option B: Topic per Tenant"
        SB1["saas.tenant-A.events<br/>Partitions: 12"]
        SB2["saas.tenant-B.events<br/>Partitions: 6"]
        SB3["saas.tenant-C.events<br/>Partitions: 3"]
        SB_NOTE["Perfect isolation<br/>Custom retention per tenant<br/>Many topics to manage"]
    end

    subgraph "Option C: Hybrid (Recommended)"
        SC1["saas.events.enterprise<br/>Partitions: 12<br/>For paid enterprise tenants"]
        SC2["saas.events.standard<br/>Partitions: 6<br/>For standard tenants"]
        SC3["saas.events.free<br/>Partitions: 3<br/>For free tier"]
        SC_NOTE["Tiered isolation<br/>Manageable topic count<br/>Different SLAs per tier"]
    end

    style SA fill:#f39c12,stroke:#e67e22,color:#fff
    style SB_NOTE fill:#3498db,stroke:#2980b9,color:#fff
    style SC_NOTE fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Recipe 5: Event Sourcing Aggregate

```mermaid
graph TB
    subgraph "Topic per Aggregate Type"
        T1["es.orders<br/>Partitions: 12, RF: 3<br/>Key: orderId<br/>Retention: FOREVER<br/>Compact: false<br/><br/>OrderCreated<br/>ItemAdded<br/>ItemRemoved<br/>OrderPaid<br/>OrderShipped"]

        T2["es.customers<br/>Partitions: 6, RF: 3<br/>Key: customerId<br/>Retention: FOREVER<br/>Compact: false<br/><br/>CustomerRegistered<br/>AddressChanged<br/>TierUpgraded"]

        T3["es.snapshots.orders<br/>Key: orderId<br/>Compact: true<br/><br/>Latest materialized state<br/>per order (optimization)"]
    end

    CMD["Command Handler"] -->|"append events"| T1
    T1 -->|"rebuild state"| PROJ["Projector"]
    PROJ -->|"snapshot"| T3

    style T1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style T3 fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Retention Strategy Matrix

```mermaid
graph TB
    subgraph "Retention Strategies"
        R1["Time-Based Delete<br/>retention.ms = 604800000 (7 days)<br/>cleanup.policy = delete<br/><br/>Use for: transient events<br/>logs, metrics, clickstream"]

        R2["Size-Based Delete<br/>retention.bytes = 107374182400 (100GB)<br/>cleanup.policy = delete<br/><br/>Use for: high-volume topics<br/>limit disk usage"]

        R3["Compaction<br/>cleanup.policy = compact<br/>min.compaction.lag.ms = 3600000<br/><br/>Use for: state/config topics<br/>keep latest value per key"]

        R4["Compact + Delete<br/>cleanup.policy = compact,delete<br/>retention.ms = 2592000000 (30 days)<br/><br/>Use for: state with expiry<br/>session data, temp state"]

        R5["Infinite Retention<br/>retention.ms = -1<br/>cleanup.policy = delete<br/><br/>Use for: event sourcing<br/>audit logs, compliance"]
    end

    style R1 fill:#3498db,stroke:#2980b9,color:#fff
    style R3 fill:#f39c12,stroke:#e67e22,color:#fff
    style R5 fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Naming Convention

```mermaid
graph TB
    subgraph "Pattern: domain.entity.qualifier"
        E1["ecommerce.order.created"]
        E2["ecommerce.order.dlq"]
        E3["ecommerce.order.retry"]
        E4["ecommerce.order.compact"]
        E5["ecommerce.payment.processed"]
        E6["iot.sensor.telemetry"]
        E7["iot.sensor.alerts"]
        E8["internal.connect.configs"]
    end

    subgraph "Rules"
        R1["1. Lowercase only"]
        R2["2. Dots as separators"]
        R3["3. domain.entity.qualifier"]
        R4["4. No special characters"]
        R5["5. Max 249 characters"]
    end

    style R1 fill:#2ecc71,stroke:#27ae60,color:#fff
```
