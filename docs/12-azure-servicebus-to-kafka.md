# 12 — Azure Service Bus to Kafka — Complete Migration Guide

> If you know Service Bus, you already know 60% of Kafka. This guide maps every concept.

---

## Architecture Comparison

```mermaid
graph TB
    subgraph "Azure Service Bus"
        SB_NS["Namespace<br/>my-bus.servicebus.windows.net"]
        SB_Q["Queue<br/>(Point-to-Point)"]
        SB_T["Topic<br/>(Pub/Sub)"]
        SB_S1["Subscription 1<br/>+ SQL Filter"]
        SB_S2["Subscription 2<br/>+ Correlation Filter"]
        SB_DLQ["Dead Letter Queue<br/>(Built-in)"]
        SB_SESSION["Sessions<br/>(Ordered Processing)"]
        SB_DEFER["Deferred Messages"]
        SB_SCHED["Scheduled Messages"]

        SB_NS --> SB_Q
        SB_NS --> SB_T
        SB_T --> SB_S1
        SB_T --> SB_S2
        SB_Q --> SB_DLQ
        SB_Q --> SB_SESSION
        SB_Q --> SB_DEFER
        SB_Q --> SB_SCHED
    end

    subgraph "Apache Kafka"
        K_CL["Cluster<br/>localhost:9092"]
        K_T["Topic<br/>(Always Pub/Sub)"]
        K_P["Partitions<br/>(Parallelism Unit)"]
        K_CG1["Consumer Group 1<br/>(like Subscription 1)"]
        K_CG2["Consumer Group 2<br/>(like Subscription 2)"]
        K_DLT["DLQ Topic<br/>(You Build It)"]
        K_KEY["Message Key<br/>(like Session ID)"]
        K_SEEK["Seek / Replay<br/>(no SB equivalent!)"]

        K_CL --> K_T
        K_T --> K_P
        K_P --> K_CG1
        K_P --> K_CG2
        K_T --> K_DLT
        K_P --> K_KEY
        K_P --> K_SEEK
    end

    SB_NS -.->|"maps to"| K_CL
    SB_T -.->|"maps to"| K_T
    SB_S1 -.->|"maps to"| K_CG1
    SB_DLQ -.->|"maps to"| K_DLT
    SB_SESSION -.->|"maps to"| K_KEY

    style SB_NS fill:#0078d4,stroke:#005a9e,color:#fff
    style SB_T fill:#0078d4,stroke:#005a9e,color:#fff
    style SB_Q fill:#0078d4,stroke:#005a9e,color:#fff
    style K_CL fill:#e74c3c,stroke:#c0392b,color:#fff
    style K_T fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Concept-by-Concept Mapping

### 1. Connection

```mermaid
graph LR
    subgraph "Service Bus"
        SB_CONN["ServiceBusClient(<br/>  connectionString<br/>)"]
    end

    subgraph "Kafka"
        K_CONN["ProducerConfig {<br/>  BootstrapServers = 'localhost:9092'<br/>}"]
    end

    SB_CONN -.->|"equivalent"| K_CONN

    style SB_CONN fill:#0078d4,stroke:#005a9e,color:#fff
    style K_CONN fill:#e74c3c,stroke:#c0392b,color:#fff
```

```csharp
// ─── Azure Service Bus ───
var client = new ServiceBusClient("Endpoint=sb://my-bus.servicebus.windows.net/;SharedAccessKey=...");

// ─── Apache Kafka ───
var config = new ProducerConfig { BootstrapServers = "localhost:9092" };
// Kafka discovers all brokers from just one bootstrap server
```

### 2. Sending Messages

```mermaid
sequenceDiagram
    participant SB as Service Bus Flow
    participant K as Kafka Flow

    Note over SB: ServiceBusSender
    SB->>SB: var sender = client.CreateSender("orders")
    SB->>SB: var msg = new ServiceBusMessage(body)
    SB->>SB: msg.SessionId = "customer-123"
    SB->>SB: msg.ApplicationProperties["source"] = "api"
    SB->>SB: await sender.SendMessageAsync(msg)

    Note over K: IProducer
    K->>K: using var producer = new ProducerBuilder(config).Build()
    K->>K: var msg = new Message { Key="customer-123", Value=body }
    K->>K: msg.Headers.Add("source", bytes)
    K->>K: await producer.ProduceAsync("orders", msg)
```

```csharp
// ─── Azure Service Bus ───
var sender = client.CreateSender("orders");
var message = new ServiceBusMessage(Encoding.UTF8.GetBytes(jsonBody))
{
    MessageId = Guid.NewGuid().ToString(),     // Unique ID
    SessionId = "customer-123",                 // Ordering key
    ContentType = "application/json",
    Subject = "OrderCreated",                   // Event type label
    ApplicationProperties = {
        ["source"] = "web-api",
        ["version"] = "2"
    },
    TimeToLive = TimeSpan.FromHours(24)         // Per-message TTL
};
await sender.SendMessageAsync(message);

// ─── Apache Kafka ───
using var producer = new ProducerBuilder<string, string>(config).Build();
var message = new Message<string, string>
{
    Key = "customer-123",                       // → SessionId (partition routing)
    Value = jsonBody,                           // → Body
    Headers = new Headers
    {
        { "source", Encoding.UTF8.GetBytes("web-api") },
        { "version", Encoding.UTF8.GetBytes("2") },
        { "event-type", Encoding.UTF8.GetBytes("OrderCreated") },
        { "content-type", Encoding.UTF8.GetBytes("application/json") }
    }
    // No per-message TTL — retention is topic-level
};
await producer.ProduceAsync("orders", message);
```

### 3. Receiving Messages

```mermaid
sequenceDiagram
    participant SB as Service Bus
    participant K as Kafka

    Note over SB: PUSH Model (callback)
    SB->>SB: var processor = client.CreateProcessor("orders")
    SB->>SB: processor.ProcessMessageAsync += handler
    SB->>SB: await processor.StartProcessingAsync()
    Note over SB: Messages pushed TO you

    Note over K: PULL Model (you poll)
    K->>K: var consumer = new ConsumerBuilder(config).Build()
    K->>K: consumer.Subscribe("orders")
    K->>K: while (true) { var msg = consumer.Consume(); }
    Note over K: You pull FROM the broker
```

```csharp
// ─── Azure Service Bus (PUSH model) ───
var processor = client.CreateProcessor("orders", new ServiceBusProcessorOptions
{
    MaxConcurrentCalls = 10,
    AutoCompleteMessages = false
});
processor.ProcessMessageAsync += async args =>
{
    var body = args.Message.Body.ToString();
    await ProcessOrder(body);
    await args.CompleteMessageAsync(args.Message);  // Acknowledge
};
processor.ProcessErrorAsync += async args =>
{
    Console.WriteLine($"Error: {args.Exception.Message}");
};
await processor.StartProcessingAsync();

// ─── Apache Kafka (PULL model) ───
var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe("orders");
while (!cts.Token.IsCancellationRequested)
{
    var result = consumer.Consume(TimeSpan.FromSeconds(1));
    if (result == null) continue;
    await ProcessOrder(result.Message.Value);
    consumer.Commit(result);  // Acknowledge (commit offset)
}
```

### 4. Acknowledgment

```mermaid
graph TB
    subgraph "Service Bus Acknowledgment"
        SB_PEEK["PeekLock Mode<br/>(default)"]
        SB_PEEK --> SB_COMP["CompleteMessageAsync()<br/>= message consumed, delete"]
        SB_PEEK --> SB_ABAN["AbandonMessageAsync()<br/>= put back for retry"]
        SB_PEEK --> SB_DL["DeadLetterMessageAsync()<br/>= move to DLQ"]
        SB_PEEK --> SB_DEF["DeferMessageAsync()<br/>= hide, retrieve by sequence"]
    end

    subgraph "Kafka Acknowledgment"
        K_COMMIT["Manual Commit"]
        K_COMMIT --> K_YES["consumer.Commit(result)<br/>= offset moves forward"]
        K_COMMIT --> K_NO["Don't commit<br/>= redelivered on restart"]
        K_COMMIT --> K_DLQ["Produce to DLQ topic<br/>then commit<br/>= skip and move on"]
        K_COMMIT --> K_SEEK["consumer.Seek(offset)<br/>= re-read specific message"]
    end

    SB_COMP -.->|"maps to"| K_YES
    SB_ABAN -.->|"maps to"| K_NO
    SB_DL -.->|"maps to"| K_DLQ

    style SB_COMP fill:#0078d4,stroke:#005a9e,color:#fff
    style K_YES fill:#e74c3c,stroke:#c0392b,color:#fff
```

### 5. Ordering

```mermaid
graph TB
    subgraph "Service Bus: Sessions"
        SB_S1["Message.SessionId = 'C123'<br/>All C123 messages go to<br/>same session receiver<br/>Processed in FIFO order"]
        SB_S2["Session-aware processor<br/>MaxConcurrentSessions = 4"]
    end

    subgraph "Kafka: Partition Keys"
        K_S1["Message.Key = 'C123'<br/>hash(C123) % partitions = P1<br/>All C123 messages go to P1<br/>Processed in FIFO order"]
        K_S2["Consumer reads P1 sequentially<br/>One consumer per partition per group"]
    end

    SB_S1 -.->|"same concept"| K_S1

    style SB_S1 fill:#0078d4,stroke:#005a9e,color:#fff
    style K_S1 fill:#e74c3c,stroke:#c0392b,color:#fff
```

### 6. Dead Letter Queue

```mermaid
sequenceDiagram
    participant SB as Service Bus
    participant K as Kafka

    Note over SB: AUTOMATIC DLQ
    SB->>SB: MaxDeliveryCount = 10
    SB->>SB: Message fails 10 times
    SB->>SB: Broker moves to $DeadLetterQueue
    SB->>SB: Read via: receiver.CreateReceiver(queue, SubQueue.DeadLetter)

    Note over K: MANUAL DLQ (you build)
    K->>K: Consume message, process fails
    K->>K: Retry with backoff (your code)
    K->>K: Max retries exceeded (your logic)
    K->>K: producer.ProduceAsync("orders.dlq", msg)
    K->>K: consumer.Commit() — skip original
    K->>K: Read DLQ: consumer.Subscribe("orders.dlq")
```

### 7. Filtering

```mermaid
graph TB
    subgraph "Service Bus: Server-Side Filtering"
        SB_T["Topic: orders"]
        SB_F1["Subscription: us-orders<br/>SQL Filter: region = 'US'"]
        SB_F2["Subscription: eu-orders<br/>SQL Filter: region = 'EU'"]
        SB_F3["Subscription: high-value<br/>SQL Filter: amount > 1000"]
        SB_T --> SB_F1
        SB_T --> SB_F2
        SB_T --> SB_F3
        SB_NOTE["Broker filters BEFORE delivery<br/>Reduced network traffic"]
    end

    subgraph "Kafka: Client-Side Filtering"
        K_T["Topic: orders"]
        K_C["Consumer reads ALL messages"]
        K_F["Filter in your code:<br/>if (order.Region == 'US')<br/>  ProcessUsOrder(order)"]
        K_T --> K_C --> K_F

        K_ALT["Alternative: Separate topics<br/>us-orders, eu-orders<br/>Producer routes at send time"]
        K_NOTE["No server-side filtering<br/>Consumer sees everything"]
    end

    style SB_NOTE fill:#0078d4,stroke:#005a9e,color:#fff
    style K_NOTE fill:#e74c3c,stroke:#c0392b,color:#fff
```

### 8. Kafka-Only Features (No Service Bus Equivalent)

```mermaid
graph TB
    subgraph "Kafka Superpowers"
        K1["Message Replay<br/>─────────────<br/>Seek to any offset or timestamp<br/>Re-read historical messages<br/>Rebuild state from events"]

        K2["Log Compaction<br/>─────────────<br/>Keep latest value per key<br/>Topic as a key-value store<br/>Infinite retention of state"]

        K3["Stream Processing<br/>─────────────<br/>Built-in consume-transform-produce<br/>Windowed aggregation<br/>Stream joins"]

        K4["Exactly-Once Streaming<br/>─────────────<br/>Transactions across topics<br/>Atomic consume + produce<br/>Zombie fencing"]

        K5["Consumer Lag Monitoring<br/>─────────────<br/>Track exactly how far behind<br/>each consumer group is<br/>Per partition visibility"]
    end

    style K1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style K2 fill:#3498db,stroke:#2980b9,color:#fff
    style K3 fill:#f39c12,stroke:#e67e22,color:#fff
    style K4 fill:#9b59b6,stroke:#8e44ad,color:#fff
    style K5 fill:#1abc9c,stroke:#16a085,color:#fff
```

---

## Feature Comparison Matrix

| Feature | Azure Service Bus | Apache Kafka |
|---------|------------------|-------------|
| **Delivery model** | Push (callback) | Pull (poll loop) |
| **Message retention** | Deleted after consumption | Retained for configured duration |
| **Replay** | No | Yes (seek to any offset/time) |
| **Ordering** | Sessions | Partition key |
| **DLQ** | Built-in, automatic | Manual (you build it) |
| **Filtering** | Server-side (SQL/Correlation) | Client-side only |
| **Throughput** | ~thousands msg/s | Millions msg/s |
| **Transactions** | Cross-entity (queues+topics) | Cross-topic (produce+offset) |
| **Scheduled delivery** | Built-in | No (use delay topics) |
| **Message deferral** | Built-in | No equivalent |
| **Duplicate detection** | Built-in (MessageId window) | Idempotent producer (PID+seq) |
| **Auto-forwarding** | Topic→Queue chain | Consumer-Transform-Producer |
| **Geo-replication** | Geo-DR (active/passive) | MirrorMaker 2 |
| **Managed service** | Fully managed (Azure) | Self-hosted or Confluent Cloud |
| **Schema management** | No built-in | Schema Registry (Confluent) |
| **Log compaction** | No | Yes (keep latest per key) |
| **Consumer groups** | Subscriptions | Native consumer groups |

---

## When to Use Which

```mermaid
graph TB
    Q{Your requirement?}

    Q -->|"Enterprise messaging<br/>Request/Reply<br/>Workflow orchestration"| SB["Azure Service Bus<br/>─────────────<br/>Built-in DLQ<br/>Sessions<br/>Scheduled delivery<br/>Fully managed"]

    Q -->|"Event streaming<br/>High throughput<br/>Event sourcing / replay"| KAFKA["Apache Kafka<br/>─────────────<br/>Millions msg/s<br/>Replay capability<br/>Stream processing<br/>Log compaction"]

    Q -->|"Hybrid: transactional +<br/>event-driven"| BOTH["Use BOTH<br/>─────────────<br/>Service Bus: commands<br/>Kafka: events<br/>Bridge between them"]

    style SB fill:#0078d4,stroke:#005a9e,color:#fff
    style KAFKA fill:#e74c3c,stroke:#c0392b,color:#fff
    style BOTH fill:#9b59b6,stroke:#8e44ad,color:#fff
```

---

## Migration Checklist

```mermaid
flowchart TB
    M1["1. Map Service Bus entities<br/>to Kafka topics"] --> M2["2. Replace SessionId<br/>with Message Key"]
    M2 --> M3["3. Replace push callbacks<br/>with pull consume loop"]
    M3 --> M4["4. Replace CompleteMessage<br/>with Commit offset"]
    M4 --> M5["5. Build retry/DLQ<br/>topics manually"]
    M5 --> M6["6. Replace SQL Filters<br/>with client-side code<br/>or separate topics"]
    M6 --> M7["7. Replace scheduled messages<br/>with delay topic pattern"]
    M7 --> M8["8. Add monitoring<br/>(consumer lag, Kafka UI)"]

    style M1 fill:#3498db,stroke:#2980b9,color:#fff
    style M5 fill:#f39c12,stroke:#e67e22,color:#fff
    style M8 fill:#2ecc71,stroke:#27ae60,color:#fff
```
