# 01 — Kafka Fundamentals

## What is Apache Kafka?

Kafka is a **distributed commit log** — an append-only, ordered sequence of records that is replicated across multiple servers for fault tolerance.

```mermaid
graph LR
    subgraph "Traditional Database"
        DB[(Database)]
        DB -->|"Current state only"| S1[Name: Alice<br/>Balance: $500]
    end

    subgraph "Kafka (Commit Log)"
        LOG[Append-Only Log]
        E1[Created account<br/>Alice] --> E2[Deposited $1000] --> E3[Withdrew $300] --> E4[Withdrew $200]
        E4 -->|"Replay all events<br/>= current state"| S2[Name: Alice<br/>Balance: $500]
    end

    style DB fill:#3498db,stroke:#2980b9,color:#fff
    style LOG fill:#e74c3c,stroke:#c0392b,color:#fff
```

> **Key insight:** A database stores the *current state*. Kafka stores the *history of changes*. You can always derive the current state by replaying the log.

---

## The Five Pillars of Kafka

```mermaid
graph TB
    KAFKA[Apache Kafka]

    KAFKA --> P1[1. Publish<br/>Producers write events]
    KAFKA --> P2[2. Subscribe<br/>Consumers read events]
    KAFKA --> P3[3. Store<br/>Durable, replicated log]
    KAFKA --> P4[4. Process<br/>Stream processing]
    KAFKA --> P5[5. Connect<br/>Integration with external systems]

    style KAFKA fill:#e74c3c,stroke:#c0392b,color:#fff
    style P1 fill:#3498db,stroke:#2980b9,color:#fff
    style P2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style P3 fill:#f39c12,stroke:#e67e22,color:#fff
    style P4 fill:#9b59b6,stroke:#8e44ad,color:#fff
    style P5 fill:#1abc9c,stroke:#16a085,color:#fff
```

---

## Broker — The Server

A **broker** is a single Kafka server instance. Multiple brokers form a **cluster**.

```mermaid
graph TB
    subgraph "Kafka Cluster"
        B1[Broker 1<br/>ID=1<br/>Host: kafka-1:9092]
        B2[Broker 2<br/>ID=2<br/>Host: kafka-2:9092]
        B3[Broker 3<br/>ID=3<br/>Host: kafka-3:9092]

        B1 <-->|"Replication"| B2
        B2 <-->|"Replication"| B3
        B1 <-->|"Replication"| B3
    end

    CLIENT[.NET Client] -->|"Bootstrap connection<br/>to ANY broker"| B1
    CLIENT -.->|"Discovers all brokers<br/>via metadata"| B2
    CLIENT -.->|"Discovers all brokers<br/>via metadata"| B3

    style B1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style B2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style B3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style CLIENT fill:#3498db,stroke:#2980b9,color:#fff
```

### What a Broker Does

```mermaid
sequenceDiagram
    participant P as Producer
    participant B as Broker
    participant D as Disk (Log Segment)
    participant R as Replica Broker
    participant C as Consumer

    P->>B: Produce(topic, partition, message)
    B->>D: Append to log segment file
    B->>R: Replicate to follower
    R-->>B: Ack replication
    B-->>P: Ack (offset assigned)

    C->>B: Fetch(topic, partition, offset)
    B->>D: Read from offset
    D-->>B: Records
    B-->>C: Return records
```

### Broker Responsibilities

| Responsibility | Description |
|---------------|-------------|
| **Message storage** | Writes to append-only log files on disk |
| **Replication** | Copies data to follower brokers |
| **Client requests** | Handles produce and fetch requests |
| **Partition leadership** | Each partition has one leader broker |
| **Consumer group coordination** | Manages consumer group membership |
| **Metadata management** | Knows which broker owns which partition |

---

## Topic — The Category

A **topic** is a named category or feed to which records are published. It's the logical grouping for your events.

```mermaid
graph TB
    subgraph "E-Commerce System"
        T1["Topic: orders<br/>All order-related events"]
        T2["Topic: payments<br/>All payment events"]
        T3["Topic: inventory<br/>Stock level changes"]
        T4["Topic: notifications<br/>Email/SMS triggers"]
        T5["Topic: user-activity<br/>Clickstream data"]
    end

    API[Order API] --> T1
    PAY[Payment Service] --> T2
    INV[Inventory Service] --> T3
    T1 --> PROC[Order Processor]
    T2 --> PROC
    PROC --> T4
    T1 --> ANALYTICS[Analytics Service]
    T5 --> ANALYTICS

    style T1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style T2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style T3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style T4 fill:#e74c3c,stroke:#c0392b,color:#fff
    style T5 fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Azure Service Bus Comparison

```mermaid
graph LR
    subgraph "Service Bus"
        SBQ["Queue<br/>(point-to-point)<br/>One receiver gets each message"]
        SBT["Topic + Subscriptions<br/>(pub/sub)<br/>Each subscription gets all messages"]
    end

    subgraph "Kafka"
        KT["Topic<br/>(always pub/sub)<br/>Consumer Groups provide<br/>both point-to-point AND pub/sub"]
    end

    SBQ -.->|"Use 1 consumer group"| KT
    SBT -.->|"Use N consumer groups"| KT

    style SBQ fill:#0078d4,stroke:#005a9e,color:#fff
    style SBT fill:#0078d4,stroke:#005a9e,color:#fff
    style KT fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Partition — The Unit of Parallelism

A **partition** is an ordered, immutable sequence of records within a topic. Partitions are the fundamental unit of parallelism in Kafka.

```mermaid
graph TB
    subgraph "Topic: orders (Partitions = 3)"
        subgraph "Partition 0 (on Broker 1)"
            P0_0["Offset 0<br/>Order-A<br/>9:00:01"] --> P0_1["Offset 1<br/>Order-D<br/>9:00:04"] --> P0_2["Offset 2<br/>Order-G<br/>9:00:07"] --> P0_3["...<br/><br/>"]
        end
        subgraph "Partition 1 (on Broker 2)"
            P1_0["Offset 0<br/>Order-B<br/>9:00:02"] --> P1_1["Offset 1<br/>Order-E<br/>9:00:05"] --> P1_2["...<br/><br/>"]
        end
        subgraph "Partition 2 (on Broker 3)"
            P2_0["Offset 0<br/>Order-C<br/>9:00:03"] --> P2_1["Offset 1<br/>Order-F<br/>9:00:06"] --> P2_2["Offset 2<br/>Order-H<br/>9:00:08"] --> P2_3["Offset 3<br/>Order-I<br/>9:00:09"] --> P2_4["...<br/><br/>"]
        end
    end

    WRITE["New message<br/>appended here →"] --> P0_3
    WRITE2["New message<br/>appended here →"] --> P1_2
    WRITE3["New message<br/>appended here →"] --> P2_4

    style P0_0 fill:#3498db,stroke:#2980b9,color:#fff
    style P0_1 fill:#3498db,stroke:#2980b9,color:#fff
    style P0_2 fill:#3498db,stroke:#2980b9,color:#fff
    style P1_0 fill:#2ecc71,stroke:#27ae60,color:#fff
    style P1_1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style P2_0 fill:#f39c12,stroke:#e67e22,color:#fff
    style P2_1 fill:#f39c12,stroke:#e67e22,color:#fff
    style P2_2 fill:#f39c12,stroke:#e67e22,color:#fff
    style P2_3 fill:#f39c12,stroke:#e67e22,color:#fff
```

### Partition Rules

```mermaid
graph TB
    R1["Rule 1: Ordering is<br/>guaranteed WITHIN<br/>a partition only"]
    R2["Rule 2: A message with<br/>the same key always goes<br/>to the same partition"]
    R3["Rule 3: Each partition is<br/>consumed by exactly ONE<br/>consumer in a group"]
    R4["Rule 4: You CANNOT decrease<br/>partition count after creation"]
    R5["Rule 5: Increasing partitions<br/>BREAKS key-based ordering<br/>for existing keys"]

    style R1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style R2 fill:#3498db,stroke:#2980b9,color:#fff
    style R3 fill:#f39c12,stroke:#e67e22,color:#fff
    style R4 fill:#e74c3c,stroke:#c0392b,color:#fff
    style R5 fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Offset — The Position Marker

An **offset** is a unique, sequential ID assigned to each message within a partition. It's how consumers track their reading position.

```mermaid
sequenceDiagram
    participant P as Producer
    participant B as Broker (Partition 0)
    participant C as Consumer

    P->>B: Produce("Hello")
    Note over B: Assigns Offset 0
    P->>B: Produce("World")
    Note over B: Assigns Offset 1
    P->>B: Produce("Kafka")
    Note over B: Assigns Offset 2

    C->>B: Fetch(offset=0)
    B-->>C: "Hello" (offset 0)
    C->>B: Commit(offset=1)
    Note over C: I've processed up to offset 0,<br/>next read starts at offset 1

    Note over C: Consumer CRASHES here!

    C->>B: Fetch(offset=1)
    Note over C: Resumes from last<br/>committed offset
    B-->>C: "World" (offset 1)
```

### Offset States Explained

```mermaid
graph LR
    subgraph "Partition 0"
        O0[0] --> O1[1] --> O2[2] --> O3[3] --> O4[4] --> O5[5] --> O6[6] --> O7[7]
    end

    COMMITTED["Committed Offset = 3<br/>Last acknowledged position<br/>Resume point after crash"]
    POSITION["Current Position = 6<br/>Consumer is reading here now<br/>Not yet committed"]
    LEO["Log End Offset (LEO) = 7<br/>Latest message written<br/>Consumer hasn't reached it yet"]
    LAG["Consumer Lag = 4<br/>LEO - Committed = 7 - 3<br/>Messages behind"]

    COMMITTED -.-> O3
    POSITION -.-> O6
    LEO -.-> O7

    style O3 fill:#2ecc71,stroke:#27ae60,color:#fff
    style O6 fill:#3498db,stroke:#2980b9,color:#fff
    style O7 fill:#e74c3c,stroke:#c0392b,color:#fff
    style LAG fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Replication — Fault Tolerance

Every partition is replicated across multiple brokers. One replica is the **leader** (handles all reads/writes), others are **followers** (passive copies).

```mermaid
sequenceDiagram
    participant P as Producer
    participant L as Broker 1 (Leader)
    participant F1 as Broker 2 (Follower)
    participant F2 as Broker 3 (Follower)
    participant C as Consumer

    P->>L: Produce message (acks=all)
    L->>L: Write to local log
    F1->>L: Fetch (replication)
    L-->>F1: New records
    F1->>F1: Write to local log
    F2->>L: Fetch (replication)
    L-->>F2: New records
    F2->>F2: Write to local log
    Note over L,F2: All replicas in sync (ISR)
    L-->>P: Ack (offset=42)
    C->>L: Fetch(offset=42)
    L-->>C: Return record

    Note over L: Broker 1 CRASHES!
    Note over F1,F2: Controller elects<br/>Broker 2 as new leader
    C->>F1: Fetch(offset=43)
    F1-->>C: Continue seamlessly
```

### ISR (In-Sync Replicas)

```mermaid
graph TB
    subgraph "Partition 0 — Replication Factor = 3"
        L["Broker 1 (Leader)<br/>Offset: 100<br/>Status: Up"]
        F1["Broker 2 (Follower)<br/>Offset: 100<br/>Status: IN-SYNC"]
        F2["Broker 3 (Follower)<br/>Offset: 95<br/>Status: OUT-OF-SYNC"]
    end

    ISR["ISR = {Broker 1, Broker 2}<br/>min.insync.replicas = 2<br/>Writes ALLOWED (ISR >= min)"]

    L -->|"replicate"| F1
    L -->|"replicate"| F2
    F2 -.->|"falling behind<br/>(network issue?)"| L

    style L fill:#2ecc71,stroke:#27ae60,color:#fff
    style F1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style F2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style ISR fill:#f39c12,stroke:#e67e22,color:#fff
```

### What Happens When `min.insync.replicas` is Violated

```mermaid
graph TB
    subgraph "Scenario: min.insync.replicas=2, acks=all"
        S1["ISR = {B1, B2, B3}<br/>All healthy<br/>Writes: ALLOWED"]
        S2["ISR = {B1, B2}<br/>B3 fell behind<br/>Writes: ALLOWED"]
        S3["ISR = {B1}<br/>B2 also fell behind<br/>Writes: REJECTED<br/>NotEnoughReplicas"]
    end

    S1 -->|"B3 slow"| S2
    S2 -->|"B2 slow"| S3

    style S1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style S2 fill:#f39c12,stroke:#e67e22,color:#fff
    style S3 fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Message Record — Anatomy

```mermaid
graph TB
    subgraph "Kafka Record (Message)"
        direction TB
        subgraph "Provided by Producer"
            KEY["Key (byte[])<br/>─────────────<br/>Purpose: Partition routing + ordering<br/>Example: 'customer-123'<br/>null = round-robin"]
            VALUE["Value (byte[])<br/>─────────────<br/>Purpose: Your actual data<br/>Example: JSON order payload<br/>Can be any serialized format"]
            HEADERS["Headers (key-value pairs)<br/>─────────────<br/>Purpose: Metadata without parsing value<br/>Example: source=api, version=2<br/>Like HTTP headers"]
        end
        subgraph "Assigned by Broker"
            OFFSET["Offset (long)<br/>─────────────<br/>Sequential ID within partition<br/>Immutable once assigned<br/>Never reused"]
            TIMESTAMP["Timestamp (long)<br/>─────────────<br/>CreateTime: when producer sent<br/>LogAppendTime: when broker received<br/>Configurable per topic"]
            PARTITION["Partition (int)<br/>─────────────<br/>Which partition this record lives in<br/>Determined by key hash or explicit"]
        end
    end

    style KEY fill:#e74c3c,stroke:#c0392b,color:#fff
    style VALUE fill:#3498db,stroke:#2980b9,color:#fff
    style HEADERS fill:#f39c12,stroke:#e67e22,color:#fff
    style OFFSET fill:#2ecc71,stroke:#27ae60,color:#fff
    style TIMESTAMP fill:#9b59b6,stroke:#8e44ad,color:#fff
    style PARTITION fill:#1abc9c,stroke:#16a085,color:#fff
```

### Service Bus Message vs Kafka Record

| Service Bus Property | Kafka Equivalent | Notes |
|---------------------|------------------|-------|
| `Body` | `Value` | The payload |
| `SessionId` | `Key` | Used for ordering |
| `MessageId` | Offset (auto-assigned) | Unique identifier |
| `ApplicationProperties` | `Headers` | Custom metadata |
| `ScheduledEnqueueTimeUtc` | No direct equivalent | Use delay topics instead |
| `TimeToLive` | Topic-level retention | Not per-message |
| `ContentType` | Header convention | Usually `content-type` header |
| `CorrelationId` | Header convention | Usually `correlation-id` header |

---

## Log Segments — Physical Storage

Kafka stores partitions as a sequence of **log segment files** on disk.

```mermaid
graph TB
    subgraph "Partition 0 — Physical Storage"
        subgraph "Segment 1 (base offset: 0)"
            S1_LOG["00000000000000000000.log<br/>Messages offset 0-999<br/>Size: 1 GB"]
            S1_IDX["00000000000000000000.index<br/>Offset → File Position mapping"]
            S1_TIME["00000000000000000000.timeindex<br/>Timestamp → Offset mapping"]
        end
        subgraph "Segment 2 (base offset: 1000)"
            S2_LOG["00000000000000001000.log<br/>Messages offset 1000-1999<br/>Size: 800 MB"]
            S2_IDX["00000000000000001000.index"]
            S2_TIME["00000000000000001000.timeindex"]
        end
        subgraph "Active Segment (base offset: 2000)"
            S3_LOG["00000000000000002000.log<br/>Messages offset 2000-...<br/>Currently being written"]
            S3_IDX["00000000000000002000.index"]
            S3_TIME["00000000000000002000.timeindex"]
        end
    end

    WRITE["New writes →"] --> S3_LOG
    CLEANUP["Retention cleanup<br/>deletes oldest segments →"] --> S1_LOG

    style S3_LOG fill:#2ecc71,stroke:#27ae60,color:#fff
    style S1_LOG fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Retention Policies

```mermaid
graph LR
    subgraph "Cleanup Policy: delete (default)"
        D1["Keep messages for N hours<br/>retention.ms = 604800000<br/>(7 days)"]
        D2["OR keep up to N bytes<br/>retention.bytes = 107374182400<br/>(100 GB)"]
        D3["Whichever limit is<br/>hit first triggers cleanup"]
        D1 --> D3
        D2 --> D3
    end

    subgraph "Cleanup Policy: compact"
        C1["Keep ONLY the latest<br/>value for each key"]
        C2["Old values with same<br/>key are deleted"]
        C3["Key=null message<br/>= tombstone (delete key)"]
        C1 --- C2 --- C3
    end

    style D1 fill:#3498db,stroke:#2980b9,color:#fff
    style C1 fill:#f39c12,stroke:#e67e22,color:#fff
```

### Log Compaction Visualized

```mermaid
graph LR
    subgraph "Before Compaction"
        B1["K=A V=1"] --> B2["K=B V=1"] --> B3["K=A V=2"] --> B4["K=C V=1"] --> B5["K=B V=2"] --> B6["K=A V=3"]
    end

    subgraph "After Compaction"
        A1["K=C V=1"] --> A2["K=B V=2"] --> A3["K=A V=3"]
    end

    B1 -.->|"superseded"| B3
    B3 -.->|"superseded"| B6
    B2 -.->|"superseded"| B5

    style B1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style B2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style B3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style A1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style A2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style A3 fill:#2ecc71,stroke:#27ae60,color:#fff
```

> **Use case for compaction:** Store the latest state per entity (like a key-value store). Example: latest address for each customer.

---

## .NET Code: Connecting to Kafka

```csharp
using Confluent.Kafka;

// The bootstrap server is your entry point — Kafka discovers the rest
var config = new ProducerConfig
{
    // Connect to any broker; it will return metadata for the whole cluster
    BootstrapServers = "localhost:9092",

    // These are the three most important settings to understand:
    Acks = Acks.All,           // Wait for all ISR replicas to acknowledge
    EnableIdempotence = true,  // Prevent duplicate messages on retry
    MessageTimeoutMs = 30000   // Max time to wait for delivery confirmation
};

using var producer = new ProducerBuilder<string, string>(config).Build();

// Every message has a Key, Value, and optional Headers
var message = new Message<string, string>
{
    Key = "customer-123",   // Determines partition (ordering)
    Value = "{\"orderId\": \"O-456\", \"amount\": 99.99}",
    Headers = new Headers
    {
        { "source", System.Text.Encoding.UTF8.GetBytes("web-api") },
        { "event-type", System.Text.Encoding.UTF8.GetBytes("order.created") }
    }
};

var result = await producer.ProduceAsync("orders", message);
Console.WriteLine($"Delivered to {result.TopicPartitionOffset}");
// Output: Delivered to orders [1] @42
//         Topic=orders, Partition=1, Offset=42
```

---

## Summary

```mermaid
graph TB
    subgraph "Kafka Mental Model"
        CLUSTER["Cluster<br/>(group of brokers)"]
        BROKER["Broker<br/>(single server)"]
        TOPIC["Topic<br/>(category of events)"]
        PARTITION["Partition<br/>(ordered log shard)"]
        RECORD["Record<br/>(key + value + headers)"]
        OFFSET["Offset<br/>(position in partition)"]
        REPLICA["Replica<br/>(partition copy)"]

        CLUSTER -->|"contains"| BROKER
        BROKER -->|"stores"| TOPIC
        TOPIC -->|"split into"| PARTITION
        PARTITION -->|"contains"| RECORD
        RECORD -->|"assigned"| OFFSET
        PARTITION -->|"replicated as"| REPLICA
    end

    style CLUSTER fill:#e74c3c,stroke:#c0392b,color:#fff
    style BROKER fill:#3498db,stroke:#2980b9,color:#fff
    style TOPIC fill:#2ecc71,stroke:#27ae60,color:#fff
    style PARTITION fill:#f39c12,stroke:#e67e22,color:#fff
    style RECORD fill:#9b59b6,stroke:#8e44ad,color:#fff
    style OFFSET fill:#1abc9c,stroke:#16a085,color:#fff
    style REPLICA fill:#e67e22,stroke:#d35400,color:#fff
```
