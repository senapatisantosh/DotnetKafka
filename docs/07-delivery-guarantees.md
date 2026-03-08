# 07 — Delivery Guarantees & Transactions

## The Three Delivery Guarantees

```mermaid
graph TB
    subgraph "At-Most-Once"
        AMO_1["1. Commit offset"] --> AMO_2["2. Process message"]
        AMO_2 -->|"If crash during processing"| AMO_3["Message LOST<br/>(offset already committed)"]
        AMO_CFG["Acks=0, AutoCommit=true<br/>Commit before process"]
    end

    subgraph "At-Least-Once"
        ALO_1["1. Process message"] --> ALO_2["2. Commit offset"]
        ALO_2 -->|"If crash after process,<br/>before commit"| ALO_3["Message processed TWICE<br/>(offset not committed, redelivered)"]
        ALO_CFG["Acks=All, AutoCommit=false<br/>Process then commit"]
    end

    subgraph "Exactly-Once"
        EO_1["1. BeginTransaction"] --> EO_2["2. Process + Produce"]
        EO_2 --> EO_3["3. CommitTransaction<br/>(offset + output atomically)"]
        EO_3 -->|"If crash anywhere"| EO_4["Transaction aborted<br/>No loss, no duplicate"]
        EO_CFG["Idempotent + Transactional<br/>Atomic commit"]
    end

    style AMO_3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style ALO_3 fill:#f39c12,stroke:#e67e22,color:#fff
    style EO_4 fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## At-Most-Once — Detailed Flow

```mermaid
sequenceDiagram
    participant P as Producer
    participant B as Broker
    participant C as Consumer

    Note over P,B: Producer: Acks=0 (fire and forget)
    P->>B: Produce message
    Note over P: Don't wait for ack
    Note over B: Message may or may not<br/>have been written

    Note over C,B: Consumer: Auto-commit before process
    C->>B: Fetch messages
    B-->>C: Messages [offset 0,1,2]
    C->>B: Auto-commit offset=3
    C->>C: Start processing offset 0...
    Note over C: CRASH!
    C->>B: Restart: fetch from offset 3
    Note over C: Offsets 0,1,2 SKIPPED<br/>Never processed, never will be

    Note over P,C: USE FOR: Logs, metrics, analytics<br/>where losing some data is acceptable
```

### .NET Configuration

```csharp
// Producer: At-Most-Once
var producerConfig = new ProducerConfig
{
    BootstrapServers = "localhost:9092",
    Acks = Acks.None,    // Don't wait for any ack
    EnableIdempotence = false
};

// Consumer: At-Most-Once
var consumerConfig = new ConsumerConfig
{
    BootstrapServers = "localhost:9092",
    GroupId = "log-consumer",
    EnableAutoCommit = true,
    AutoCommitIntervalMs = 100  // Commit frequently
};
```

---

## At-Least-Once — Detailed Flow

```mermaid
sequenceDiagram
    participant P as Producer (Acks=All)
    participant B as Broker
    participant R as Replica
    participant C as Consumer

    Note over P,R: Producer: Acks=All + Retries
    P->>B: Produce message
    B->>R: Replicate
    R-->>B: Ack
    B--xP: Ack LOST (network)
    P->>B: Retry: same message
    B->>B: Write DUPLICATE
    Note over B: Without idempotence:<br/>message stored TWICE

    Note over C,B: Consumer: Process-then-commit
    C->>B: Fetch messages
    B-->>C: Message at offset 5
    C->>C: Process message (save to DB)
    Note over C: CRASH before commit!
    C->>B: Restart: fetch from offset 5
    C->>C: Process message AGAIN
    Note over C: Message processed TWICE<br/>Consumer must be IDEMPOTENT

    Note over P,C: USE FOR: Most applications<br/>Combine with idempotent consumer logic
```

### Making Consumers Idempotent

```mermaid
graph TB
    subgraph "Strategy 1: Database Unique Constraint"
        DB1["INSERT INTO orders (order_id, ...)<br/>ON CONFLICT (order_id) DO NOTHING<br/><br/>Duplicate insert silently ignored"]
    end

    subgraph "Strategy 2: Processed Offset Table"
        DB2["SELECT MAX(kafka_offset)<br/>FROM processed_offsets<br/>WHERE topic='orders' AND partition=0<br/><br/>Skip if offset <= stored offset"]
    end

    subgraph "Strategy 3: Idempotency Key"
        DB3["Check Redis/Cache for message ID<br/>SET message:{id} EX 3600 NX<br/><br/>If key exists → already processed"]
    end

    style DB1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style DB2 fill:#3498db,stroke:#2980b9,color:#fff
    style DB3 fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Exactly-Once Semantics (EOS) — Complete Flow

```mermaid
sequenceDiagram
    participant C as Consumer
    participant SP as Stream Processor
    participant TC as Transaction Coordinator
    participant SRC as Source Topic
    participant DST as Destination Topic
    participant __CO as __consumer_offsets

    Note over C,__CO: Exactly-Once Processing Pattern

    C->>SRC: Consume(offset=10)
    SRC-->>C: Message at offset 10

    SP->>TC: InitTransactions(txn-id="order-processor-1")
    TC-->>SP: Initialized (PID assigned)

    SP->>TC: BeginTransaction()

    SP->>SP: Transform message
    SP->>DST: Produce("enriched-orders", result)
    Note over DST: Message UNCOMMITTED<br/>(invisible to ReadCommitted consumers)

    SP->>TC: SendOffsetsToTransaction(<br/>  consumer-group="order-group",<br/>  offset=11<br/>)

    SP->>TC: CommitTransaction()
    TC->>DST: Mark messages COMMITTED
    TC->>__CO: Commit offset=11 for consumer-group
    Note over DST,__CO: ATOMIC: both committed<br/>or both rolled back

    Note over C,__CO: If crash before CommitTransaction:<br/>Transaction auto-aborted<br/>Consumer restarts from offset 10<br/>No output produced, no offset moved
```

### Transaction Internals

```mermaid
graph TB
    subgraph "Transaction Coordinator (on a broker)"
        TXN_LOG["__transaction_state topic<br/>Durable transaction log"]

        STATE["Transaction States:<br/>Empty → Ongoing → PrepareCommit → CompleteCommit<br/>Empty → Ongoing → PrepareAbort → CompleteAbort"]
    end

    subgraph "Producer with TransactionalId"
        PID["Producer ID (PID)<br/>Assigned by coordinator<br/>Incremented on each init"]
        EPOCH["Epoch<br/>Fences off zombie producers<br/>Old PID+epoch rejected"]
    end

    subgraph "Zombie Fencing"
        Z1["Producer A: PID=1, epoch=0<br/>Starts transaction"]
        Z2["Producer A crashes, restarts<br/>PID=1, epoch=1"]
        Z3["Old instance (epoch=0) tries to commit<br/>REJECTED: fenced by epoch=1"]
    end

    style TXN_LOG fill:#3498db,stroke:#2980b9,color:#fff
    style EPOCH fill:#f39c12,stroke:#e67e22,color:#fff
    style Z3 fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Transaction Boundary Patterns

### Pattern 1: Consume-Transform-Produce (Exactly-Once)

```mermaid
graph LR
    subgraph "One Transaction"
        C["Consume<br/>offset 10"] --> T["Transform<br/>enrich data"]
        T --> P["Produce to<br/>output topic"]
        P --> CO["Commit offset<br/>and output<br/>ATOMICALLY"]
    end

    style C fill:#3498db,stroke:#2980b9,color:#fff
    style P fill:#2ecc71,stroke:#27ae60,color:#fff
    style CO fill:#f39c12,stroke:#e67e22,color:#fff
```

### Pattern 2: Multi-Topic Produce (Atomic)

```mermaid
graph TB
    subgraph "One Transaction"
        BEGIN["BeginTransaction()"]
        P1["Produce to orders"]
        P2["Produce to inventory"]
        P3["Produce to notifications"]
        COMMIT["CommitTransaction()"]

        BEGIN --> P1 --> P2 --> P3 --> COMMIT
    end

    NOTE["All 3 messages visible atomically<br/>or none of them visible"]

    style BEGIN fill:#3498db,stroke:#2980b9,color:#fff
    style COMMIT fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Pattern 3: Consume + External Write (NOT Exactly-Once)

```mermaid
graph TB
    WARN["WARNING: Transactions only cover<br/>Kafka → Kafka operations!"]

    subgraph "This is NOT exactly-once"
        C["Consume from Kafka"] --> DB["Write to Database"]
        DB --> COMMIT["Commit Kafka offset"]

        DB -.->|"If crash after DB write<br/>before Kafka commit"| DUP["DB has data,<br/>Kafka replays message<br/>= DUPLICATE in DB"]
    end

    subgraph "Solutions for External Systems"
        S1["1. Idempotent DB writes<br/>(upsert / unique constraint)"]
        S2["2. Outbox pattern<br/>(DB + Kafka via CDC)"]
        S3["3. Store Kafka offset in DB<br/>(same transaction)"]
    end

    style WARN fill:#e74c3c,stroke:#c0392b,color:#fff
    style DUP fill:#e74c3c,stroke:#c0392b,color:#fff
    style S1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style S2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style S3 fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## IsolationLevel: ReadCommitted vs ReadUncommitted

```mermaid
sequenceDiagram
    participant P as Transactional Producer
    participant B as Broker (Partition 0)
    participant RC as Consumer (ReadCommitted)
    participant RU as Consumer (ReadUncommitted)

    P->>B: BeginTransaction
    P->>B: Produce msg A (uncommitted)
    P->>B: Produce msg B (uncommitted)

    RU->>B: Fetch
    B-->>RU: Returns A, B (visible!)
    Note over RU: Sees uncommitted messages

    RC->>B: Fetch
    B-->>RC: Returns nothing
    Note over RC: Won't see until committed

    P->>B: CommitTransaction

    RC->>B: Fetch
    B-->>RC: Returns A, B (now committed)
    Note over RC: Now visible
```

---

## Choosing the Right Guarantee

```mermaid
graph TB
    START{What are you building?}

    START -->|"Logging / Metrics"| AMO["At-Most-Once<br/>─────────────<br/>OK to lose some data<br/>Max performance<br/>Acks=0"]

    START -->|"Order Processing<br/>Event Handling"| ALO["At-Least-Once<br/>+ Idempotent Consumer<br/>─────────────<br/>No data loss<br/>Handle duplicates in app<br/>Best balance"]

    START -->|"Financial Transactions<br/>Exactly-once stream"| EO["Exactly-Once<br/>─────────────<br/>No loss, no duplicates<br/>Higher latency<br/>Kafka-to-Kafka only"]

    START -->|"Kafka → Database"| HYBRID["At-Least-Once<br/>+ Idempotent DB Writes<br/>─────────────<br/>Store offset in same DB txn<br/>Or use upsert pattern"]

    style AMO fill:#f39c12,stroke:#e67e22,color:#fff
    style ALO fill:#3498db,stroke:#2980b9,color:#fff
    style EO fill:#2ecc71,stroke:#27ae60,color:#fff
    style HYBRID fill:#9b59b6,stroke:#8e44ad,color:#fff
```

---

## .NET Code: Exactly-Once Stream Processing

```csharp
var consumerConfig = new ConsumerConfig
{
    BootstrapServers = "localhost:9092",
    GroupId = "eos-processor",
    EnableAutoCommit = false,
    IsolationLevel = IsolationLevel.ReadCommitted  // Only see committed messages
};

var producerConfig = new ProducerConfig
{
    BootstrapServers = "localhost:9092",
    EnableIdempotence = true,             // Prevent duplicate produces
    TransactionalId = "eos-processor-1"   // Enable transactions
};

using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

// One-time initialization
producer.InitTransactions(TimeSpan.FromSeconds(30));
consumer.Subscribe("input-topic");

while (!cts.Token.IsCancellationRequested)
{
    var record = consumer.Consume(TimeSpan.FromSeconds(1));
    if (record == null) continue;

    try
    {
        producer.BeginTransaction();

        // Transform and produce
        var output = Transform(record.Message.Value);
        await producer.ProduceAsync("output-topic", new Message<string, string>
        {
            Key = record.Message.Key,
            Value = output
        });

        // Commit consumer offset as part of the transaction
        producer.SendOffsetsToTransaction(
            new[] { new TopicPartitionOffset(record.TopicPartition, record.Offset + 1) },
            consumer.ConsumerGroupMetadata,
            TimeSpan.FromSeconds(30));

        producer.CommitTransaction();
    }
    catch (Exception)
    {
        producer.AbortTransaction();
        // Consumer will re-read from last committed offset
    }
}
```

---

## Performance Impact

```mermaid
graph LR
    subgraph "Throughput Comparison"
        AMO_T["At-Most-Once<br/>~1,000,000 msg/s<br/>No ack wait"]
        ALO_T["At-Least-Once<br/>~500,000 msg/s<br/>Wait for ISR ack"]
        EOS_T["Exactly-Once<br/>~200,000 msg/s<br/>Transaction overhead"]
    end

    subgraph "Latency Comparison (p99)"
        AMO_L["At-Most-Once<br/>< 1ms"]
        ALO_L["At-Least-Once<br/>5-15ms"]
        EOS_L["Exactly-Once<br/>20-50ms"]
    end

    style AMO_T fill:#2ecc71,stroke:#27ae60,color:#fff
    style ALO_T fill:#f39c12,stroke:#e67e22,color:#fff
    style EOS_T fill:#e74c3c,stroke:#c0392b,color:#fff
```
