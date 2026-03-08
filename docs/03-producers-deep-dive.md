# 03 — Producers Deep Dive

## Producer Architecture Overview

```mermaid
graph TB
    subgraph "Your .NET Application"
        APP["producer.ProduceAsync()"]
    end

    subgraph "Confluent.Kafka Producer Internals"
        SER["Serializer<br/>Key + Value → byte[]"]
        PART["Partitioner<br/>Determines target partition"]
        BUF["Record Accumulator<br/>(per-partition buffers)"]
        BATCH["Batch Builder<br/>Groups records by partition"]
        COMP["Compressor<br/>Snappy/LZ4/Gzip/Zstd"]
        SENDER["Sender Thread<br/>(background, librdkafka)"]
    end

    subgraph "Kafka Cluster"
        B1["Broker 1 (Leader P0)"]
        B2["Broker 2 (Leader P1)"]
        B3["Broker 3 (Leader P2)"]
    end

    APP --> SER
    SER --> PART
    PART --> BUF
    BUF --> BATCH
    BATCH --> COMP
    COMP --> SENDER
    SENDER -->|"Batch for P0"| B1
    SENDER -->|"Batch for P1"| B2
    SENDER -->|"Batch for P2"| B3

    B1 -->|"Ack"| SENDER
    B2 -->|"Ack"| SENDER
    B3 -->|"Ack"| SENDER

    style SER fill:#3498db,stroke:#2980b9,color:#fff
    style PART fill:#f39c12,stroke:#e67e22,color:#fff
    style BUF fill:#9b59b6,stroke:#8e44ad,color:#fff
    style BATCH fill:#e74c3c,stroke:#c0392b,color:#fff
    style COMP fill:#1abc9c,stroke:#16a085,color:#fff
    style SENDER fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## The Produce Request Lifecycle

```mermaid
sequenceDiagram
    participant App as .NET App
    participant Ser as Serializer
    participant Par as Partitioner
    participant Buf as Buffer
    participant Linger as Linger Timer
    participant Net as Network Thread
    participant Broker as Kafka Broker
    participant Rep as Replica Brokers

    App->>Ser: ProduceAsync(topic, message)
    Ser->>Ser: Serialize Key → byte[]
    Ser->>Ser: Serialize Value → byte[]
    Ser->>Par: Determine partition

    alt Key is not null
        Par->>Par: hash(key) % numPartitions
    else Key is null
        Par->>Par: Round-robin (sticky partitioner)
    end

    Par->>Buf: Append to partition buffer

    alt Buffer full (batch.size reached)
        Buf->>Net: Send immediately
    else Buffer not full
        Linger->>Linger: Wait up to linger.ms
        Linger->>Net: Timer fired, send batch
    end

    Net->>Broker: ProduceRequest(batch)

    alt acks = 0
        Note over Broker: Don't wait for any ack
        Broker-->>Net: (no response)
    else acks = 1
        Broker->>Broker: Write to leader log
        Broker-->>Net: Ack(offset)
    else acks = all
        Broker->>Broker: Write to leader log
        Broker->>Rep: Replicate to followers
        Rep-->>Broker: Replication ack
        Broker-->>Net: Ack(offset)
    end

    Net-->>App: DeliveryResult(partition, offset)
```

---

## Batching Internals

```mermaid
graph TB
    subgraph "Record Accumulator"
        subgraph "Buffer for Partition 0"
            B0_R1["Record 1 (100 bytes)"]
            B0_R2["Record 2 (200 bytes)"]
            B0_R3["Record 3 (150 bytes)"]
            B0_SPACE["... room for 15,834 more bytes"]
        end
        subgraph "Buffer for Partition 1"
            B1_R1["Record 1 (500 bytes)"]
            B1_SPACE["... room for 15,884 more bytes"]
        end
        subgraph "Buffer for Partition 2"
            B2_EMPTY["(empty — waiting for records)"]
        end
    end

    TRIGGER["Send Triggers:<br/>1. batch.size (16384 bytes) reached<br/>2. linger.ms (5ms) timer fires<br/>3. Flush() called manually<br/>Whichever comes FIRST"]

    style B0_R1 fill:#3498db,stroke:#2980b9,color:#fff
    style B0_R2 fill:#3498db,stroke:#2980b9,color:#fff
    style B0_R3 fill:#3498db,stroke:#2980b9,color:#fff
    style B1_R1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style B2_EMPTY fill:#95a5a6,stroke:#7f8c8d,color:#fff
    style TRIGGER fill:#f39c12,stroke:#e67e22,color:#fff
```

### Batch Size vs Linger Tradeoffs

```mermaid
graph LR
    subgraph "Low Latency Config"
        LL["linger.ms = 0<br/>batch.size = 16384<br/><br/>Send immediately<br/>Small batches<br/>Higher network overhead<br/>Lower throughput"]
    end

    subgraph "Balanced Config"
        BAL["linger.ms = 5<br/>batch.size = 16384<br/><br/>Wait up to 5ms for more records<br/>Medium batches<br/>Good balance"]
    end

    subgraph "High Throughput Config"
        HT["linger.ms = 50<br/>batch.size = 131072<br/><br/>Wait up to 50ms<br/>Large batches<br/>Lower network overhead<br/>Higher latency"]
    end

    LL --> BAL --> HT

    style LL fill:#3498db,stroke:#2980b9,color:#fff
    style BAL fill:#2ecc71,stroke:#27ae60,color:#fff
    style HT fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Acknowledgment Modes (Acks)

```mermaid
graph TB
    subgraph "Acks = 0 (Fire and Forget)"
        A0_P[Producer] -->|"Send"| A0_L[Leader]
        A0_NOTE["No acknowledgment<br/>Fastest but may lose data<br/>Use for: logs, metrics"]
    end

    subgraph "Acks = 1 (Leader Only)"
        A1_P[Producer] -->|"Send"| A1_L[Leader]
        A1_L -->|"Ack"| A1_P
        A1_L -.->|"Replicate async"| A1_F1[Follower 1]
        A1_L -.->|"Replicate async"| A1_F2[Follower 2]
        A1_NOTE["Leader acks before replication<br/>Leader crash = data loss<br/>Use for: acceptable loss scenarios"]
    end

    subgraph "Acks = All / -1 (Full ISR)"
        AA_P[Producer] -->|"Send"| AA_L[Leader]
        AA_L -->|"Replicate"| AA_F1[Follower 1]
        AA_L -->|"Replicate"| AA_F2[Follower 2]
        AA_F1 -->|"Ack"| AA_L
        AA_F2 -->|"Ack"| AA_L
        AA_L -->|"Ack"| AA_P
        AA_NOTE["All ISR replicas must ack<br/>Slowest but safest<br/>Use for: orders, payments"]
    end

    style A0_NOTE fill:#e74c3c,stroke:#c0392b,color:#fff
    style A1_NOTE fill:#f39c12,stroke:#e67e22,color:#fff
    style AA_NOTE fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Idempotent Producer

Prevents duplicate messages caused by network retries.

```mermaid
sequenceDiagram
    participant P as Producer (PID=42)
    participant B as Broker

    Note over P,B: Without Idempotence

    P->>B: Produce(seq=0, "Order A")
    B->>B: Write to log
    B--xP: Ack LOST (network timeout)
    P->>B: Retry: Produce(seq=0, "Order A")
    B->>B: Write to log AGAIN
    Note over B: DUPLICATE! "Order A" written twice

    Note over P,B: With Idempotence (EnableIdempotence=true)

    P->>B: Produce(PID=42, seq=0, "Order A")
    B->>B: Write to log, store PID+seq
    B--xP: Ack LOST (network timeout)
    P->>B: Retry: Produce(PID=42, seq=0, "Order A")
    B->>B: Check: PID=42, seq=0 already seen
    B-->>P: Ack(offset=original) — DEDUPED
    Note over B: No duplicate! Broker rejected the retry
```

### How PID + Sequence Number Works

```mermaid
graph TB
    subgraph "Producer (PID=42)"
        SEQ["Sequence Counter<br/>per partition"]
        MSG1["Message 1: seq=0"]
        MSG2["Message 2: seq=1"]
        MSG3["Message 3: seq=2"]
    end

    subgraph "Broker — Partition 0"
        LOG["Log: offset → (PID, seq)"]
        E1["Offset 100: (PID=42, seq=0)"]
        E2["Offset 101: (PID=42, seq=1)"]
        E3["Offset 102: (PID=42, seq=2)"]

        CHECK{"Incoming: PID=42, seq=1<br/>Already seen?<br/>seq <= last_seq(PID=42)?"}
        CHECK -->|"Yes"| DEDUP["DuplicateSequenceException<br/>Return existing offset"]
        CHECK -->|"No"| WRITE["Append to log"]
        CHECK -->|"seq > last+1"| OUTOFORDER["OutOfOrderSequenceException<br/>Fatal error"]
    end

    style DEDUP fill:#2ecc71,stroke:#27ae60,color:#fff
    style OUTOFORDER fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Serialization

```mermaid
graph LR
    subgraph "Serialization Flow"
        OBJ["C# Object<br/>OrderEvent"] --> SER["Serializer"]
        SER --> BYTES["byte[]"]
        BYTES --> KAFKA["Kafka Message Value"]
    end

    subgraph "Deserialization Flow"
        KAFKA2["Kafka Message Value"] --> BYTES2["byte[]"]
        BYTES2 --> DESER["Deserializer"]
        DESER --> OBJ2["C# Object<br/>OrderEvent"]
    end

    subgraph "Common Formats"
        F1["JSON (System.Text.Json)<br/>Human readable, schema-less<br/>Larger size"]
        F2["Avro (Confluent Schema Registry)<br/>Compact binary, schema enforced<br/>Schema evolution"]
        F3["Protobuf (Google.Protobuf)<br/>Compact binary, typed<br/>Cross-language"]
    end

    style SER fill:#3498db,stroke:#2980b9,color:#fff
    style DESER fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Custom JSON Serializer Example

```csharp
using System.Text.Json;
using Confluent.Kafka;

// Custom serializer using System.Text.Json source generators
public class JsonSerializer<T> : ISerializer<T>
{
    private readonly JsonSerializerOptions _options;

    public JsonSerializer(JsonSerializerOptions? options = null)
    {
        _options = options ?? new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
            DefaultIgnoreCondition = System.Text.Json.Serialization.JsonIgnoreCondition.WhenWritingNull
        };
    }

    public byte[] Serialize(T data, SerializationContext context)
    {
        if (data == null) return Array.Empty<byte>();
        return JsonSerializer.SerializeToUtf8Bytes(data, _options);
    }
}

public class JsonDeserializer<T> : IDeserializer<T>
{
    private readonly JsonSerializerOptions _options;

    public JsonDeserializer(JsonSerializerOptions? options = null)
    {
        _options = options ?? new JsonSerializerOptions
        {
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase
        };
    }

    public T Deserialize(ReadOnlySpan<byte> data, bool isNull, SerializationContext context)
    {
        if (isNull || data.IsEmpty) return default!;
        return JsonSerializer.Deserialize<T>(data, _options)!;
    }
}

// Usage
var producer = new ProducerBuilder<string, OrderEvent>(config)
    .SetValueSerializer(new JsonSerializer<OrderEvent>())
    .Build();
```

---

## Compression

```mermaid
graph TB
    subgraph "Compression Flow"
        BATCH["Batch (10 messages, 15 KB)"]
        COMP["Compress entire batch"]
        CBATCH["Compressed batch (4 KB)<br/>70% reduction"]
        SEND["Send over network"]
    end

    BATCH --> COMP --> CBATCH --> SEND

    subgraph "Compression Types"
        NONE["None<br/>CPU: 0 | Size: 100%<br/>Use: low-latency only"]
        SNAPPY["Snappy<br/>CPU: Low | Size: ~40%<br/>Use: general purpose"]
        LZ4["LZ4<br/>CPU: Low | Size: ~35%<br/>Use: high throughput"]
        GZIP["Gzip<br/>CPU: High | Size: ~25%<br/>Use: max compression"]
        ZSTD["Zstd<br/>CPU: Medium | Size: ~28%<br/>Use: best ratio/speed"]
    end

    style SNAPPY fill:#2ecc71,stroke:#27ae60,color:#fff
    style LZ4 fill:#2ecc71,stroke:#27ae60,color:#fff
    style ZSTD fill:#3498db,stroke:#2980b9,color:#fff
```

---

## ProduceAsync vs Produce Pattern

```mermaid
sequenceDiagram
    participant App as Application

    Note over App: Pattern 1: ProduceAsync (await each)
    App->>App: await ProduceAsync("msg1")
    Note over App: Wait for ack...
    App->>App: await ProduceAsync("msg2")
    Note over App: Wait for ack...
    App->>App: await ProduceAsync("msg3")
    Note over App: Total: 3 round trips

    Note over App: Pattern 2: Produce (fire callbacks)
    App->>App: Produce("msg1", callback)
    App->>App: Produce("msg2", callback)
    App->>App: Produce("msg3", callback)
    App->>App: Flush()
    Note over App: All 3 batched in 1 round trip!
    Note over App: Callbacks fire after flush
```

### .NET Code Patterns

```csharp
// Pattern 1: ProduceAsync — Simple, lower throughput
for (int i = 0; i < 1000; i++)
{
    var result = await producer.ProduceAsync("orders",
        new Message<string, string> { Key = $"key-{i}", Value = $"value-{i}" });
    // Each call waits for broker ack
}

// Pattern 2: Produce + Flush — High throughput
var deliveryCount = 0;
for (int i = 0; i < 1000; i++)
{
    producer.Produce("orders",
        new Message<string, string> { Key = $"key-{i}", Value = $"value-{i}" },
        report =>
        {
            if (report.Error.IsError)
                Console.WriteLine($"Failed: {report.Error.Reason}");
            else
                Interlocked.Increment(ref deliveryCount);
        });
}
producer.Flush(TimeSpan.FromSeconds(30));
Console.WriteLine($"Delivered: {deliveryCount}");

// Pattern 3: ProduceAsync + Task.WhenAll — Balanced
var tasks = new List<Task<DeliveryResult<string, string>>>();
for (int i = 0; i < 1000; i++)
{
    tasks.Add(producer.ProduceAsync("orders",
        new Message<string, string> { Key = $"key-{i}", Value = $"value-{i}" }));
}
await Task.WhenAll(tasks);
```

---

## Producer Error Handling

```mermaid
flowchart TB
    SEND[ProduceAsync] --> RESULT{Result?}

    RESULT -->|Success| OK["DeliveryResult<br/>Partition + Offset"]

    RESULT -->|ProduceException| ERR{Error Type?}

    ERR -->|"Local_QueueFull<br/>Buffer full"| SOL1["Solutions:<br/>1. Increase queue.buffering.max.messages<br/>2. Slow down producer<br/>3. Call Flush() more often"]

    ERR -->|"Local_MsgTimedOut<br/>No ack in time"| SOL2["Solutions:<br/>1. Increase message.timeout.ms<br/>2. Check broker health<br/>3. Retry with backoff"]

    ERR -->|"Broker: NotLeaderForPartition"| SOL3["Solutions:<br/>1. Auto-handled by librdkafka<br/>2. Producer refreshes metadata<br/>3. Retries to new leader"]

    ERR -->|"Broker: TopicAuthorizationFailed"| SOL4["Solutions:<br/>1. Check ACL configuration<br/>2. Verify credentials"]

    ERR -->|"Broker: RecordTooLarge"| SOL5["Solutions:<br/>1. Increase max.message.bytes<br/>2. Compress messages<br/>3. Split large payloads"]

    style OK fill:#2ecc71,stroke:#27ae60,color:#fff
    style SOL1 fill:#f39c12,stroke:#e67e22,color:#fff
    style SOL2 fill:#f39c12,stroke:#e67e22,color:#fff
    style SOL3 fill:#3498db,stroke:#2980b9,color:#fff
    style SOL4 fill:#e74c3c,stroke:#c0392b,color:#fff
    style SOL5 fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Producer Configuration Reference

| Config | Default | Description | Recommendation |
|--------|---------|-------------|----------------|
| `Acks` | `Leader` | How many replicas must ack | `All` for durability |
| `EnableIdempotence` | `false` | Prevent duplicates | `true` always |
| `LingerMs` | `5` | Max wait before sending batch | `5-50` based on latency needs |
| `BatchSize` | `16384` | Max batch size in bytes | `16384-131072` |
| `CompressionType` | `None` | Batch compression | `Snappy` or `Lz4` |
| `MessageTimeoutMs` | `300000` | Max time for delivery | `30000` for interactive |
| `MaxInFlight` | `5` | Max unacked requests per connection | `5` with idempotence |
| `BufferMemory` | `33554432` | Total buffer memory (32MB) | Increase for high throughput |
| `RetryBackoffMs` | `100` | Wait between retries | `100-1000` |
| `MessageMaxBytes` | `1000000` | Max single message size | Match broker `max.message.bytes` |

---

## Use Case: E-Commerce Order Producer

```mermaid
sequenceDiagram
    participant API as Order API
    participant VAL as Validator
    participant PROD as Kafka Producer
    participant P0 as orders P0
    participant P1 as orders P1
    participant P2 as orders P2

    API->>VAL: POST /orders {customerId, items}
    VAL->>VAL: Validate request
    VAL->>PROD: ProduceAsync(key=customerId, value=order)

    PROD->>PROD: Serialize to JSON
    PROD->>PROD: hash("customer-123") % 3 = 1

    PROD->>P1: Batch send to Partition 1
    P1-->>PROD: Ack (offset=42)
    PROD-->>API: DeliveryResult

    Note over P1: All orders for customer-123<br/>go to Partition 1<br/>= FIFO order guaranteed

    API->>API: Return 202 Accepted<br/>{orderId, partition: 1, offset: 42}
```
