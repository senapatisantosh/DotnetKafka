# 06 — Error Handling & Dead Letter Topics

## Error Categories in Kafka

```mermaid
graph TB
    ERR[Kafka Errors]

    ERR --> TRANS["Transient Errors<br/>(retry will fix)"]
    ERR --> PERM["Permanent Errors<br/>(retry won't help)"]
    ERR --> POISON["Poison Messages<br/>(bad data)"]

    TRANS --> T1["Network timeout"]
    TRANS --> T2["Leader not available<br/>(election in progress)"]
    TRANS --> T3["Not enough replicas"]
    TRANS --> T4["Broker overloaded"]

    PERM --> P1["Serialization failure"]
    PERM --> P2["Authorization denied"]
    PERM --> P3["Topic doesn't exist"]
    PERM --> P4["Message too large"]

    POISON --> PO1["Invalid JSON"]
    POISON --> PO2["Missing required fields"]
    POISON --> PO3["Schema mismatch"]
    POISON --> PO4["Business rule violation"]

    style TRANS fill:#f39c12,stroke:#e67e22,color:#fff
    style PERM fill:#e74c3c,stroke:#c0392b,color:#fff
    style POISON fill:#9b59b6,stroke:#8e44ad,color:#fff
```

---

## Retry Strategy — Complete Flow

```mermaid
flowchart TB
    CONSUME["Consume Message"] --> PROCESS["Process Message"]

    PROCESS -->|"Success"| COMMIT["Commit Offset"]
    COMMIT --> CONSUME

    PROCESS -->|"Error"| CLASSIFY{"Classify Error"}

    CLASSIFY -->|"Transient"| RETRY{"Retry Count<br/>< Max?"}
    CLASSIFY -->|"Permanent"| DLQ_SEND["Send to DLQ"]
    CLASSIFY -->|"Poison"| DLQ_SEND

    RETRY -->|"Yes"| BACKOFF["Exponential Backoff<br/>Attempt 1: 100ms<br/>Attempt 2: 200ms<br/>Attempt 3: 400ms<br/>Attempt 4: 800ms<br/>Attempt 5: 1600ms"]
    RETRY -->|"No (max reached)"| RETRY_TOPIC{"Use Retry Topic?"}

    BACKOFF --> PROCESS

    RETRY_TOPIC -->|"Yes"| RT_SEND["Send to Retry Topic<br/>(delayed reprocessing)"]
    RETRY_TOPIC -->|"No"| DLQ_SEND

    RT_SEND --> COMMIT
    DLQ_SEND --> COMMIT

    DLQ_SEND --> DLQ_TOPIC["Dead Letter Topic<br/>with full context"]
    DLQ_TOPIC --> REVIEW["Manual Review<br/>or Automated Recovery"]

    style COMMIT fill:#2ecc71,stroke:#27ae60,color:#fff
    style BACKOFF fill:#f39c12,stroke:#e67e22,color:#fff
    style DLQ_SEND fill:#e74c3c,stroke:#c0392b,color:#fff
    style DLQ_TOPIC fill:#c0392b,stroke:#962d22,color:#fff
```

---

## Azure Service Bus DLQ vs Kafka DLQ

```mermaid
graph TB
    subgraph "Azure Service Bus (Built-in)"
        SB_Q["Queue / Subscription"]
        SB_DLQ["$DeadLetterQueue<br/>─────────────<br/>Automatic routing<br/>MaxDeliveryCount=10<br/>Built into every queue<br/>TTL expiry → DLQ<br/>No code needed"]
        SB_Q -->|"Auto after 10 failures"| SB_DLQ
    end

    subgraph "Apache Kafka (You Build It)"
        K_SRC["Source Topic<br/>orders"]

        K_RT["Retry Topic<br/>orders.retry<br/>─────────────<br/>You create this<br/>You produce to it<br/>You consume from it<br/>You set delay logic"]

        K_DLQ["DLQ Topic<br/>orders.dlq<br/>─────────────<br/>You create this<br/>You produce to it<br/>You set retention<br/>You build recovery"]

        K_SRC -->|"Your retry logic"| K_RT
        K_RT -->|"Max retries exceeded"| K_DLQ
        K_SRC -->|"Poison message"| K_DLQ
    end

    style SB_DLQ fill:#0078d4,stroke:#005a9e,color:#fff
    style K_DLQ fill:#e74c3c,stroke:#c0392b,color:#fff
    style K_RT fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Retry Topic Pattern

```mermaid
sequenceDiagram
    participant SRC as Source Topic
    participant C as Consumer
    participant RT as Retry Topic
    participant DLQ as DLQ Topic

    C->>SRC: Consume message (attempt 1)
    C->>C: Process → FAILS (transient)
    C->>RT: Produce to retry topic<br/>Header: retry-count=1<br/>Header: retry-after=1000ms
    C->>SRC: Commit offset (move on)

    Note over RT: Retry consumer picks up

    C->>RT: Consume retry message
    Note over C: Check: is it time?<br/>retry-after elapsed?
    C->>C: Process → FAILS (transient)
    C->>RT: Produce to retry topic<br/>Header: retry-count=2<br/>Header: retry-after=2000ms

    C->>RT: Consume retry message
    C->>C: Process → FAILS (transient)
    C->>RT: Produce to retry topic<br/>Header: retry-count=3<br/>Header: retry-after=4000ms

    C->>RT: Consume retry message
    Note over C: retry-count=3 >= max(3)
    C->>DLQ: Send to DLQ<br/>Include: original message<br/>+ error details<br/>+ all retry history
```

---

## DLQ Message Structure

```mermaid
graph TB
    subgraph "DLQ Message"
        direction TB
        KEY["Key: (original message key)<br/>'customer-123'"]
        VALUE["Value: (original message value)<br/>'{\"orderId\": \"O-789\", ...}'"]

        subgraph "Headers (context for debugging)"
            H1["dlq-original-topic: orders"]
            H2["dlq-original-partition: 2"]
            H3["dlq-original-offset: 1542"]
            H4["dlq-error-message: Connection refused"]
            H5["dlq-error-type: System.Net.Sockets.SocketException"]
            H6["dlq-retry-count: 3"]
            H7["dlq-first-failure: 2024-01-15T10:30:00Z"]
            H8["dlq-last-failure: 2024-01-15T10:30:12Z"]
            H9["dlq-consumer-group: order-processor"]
        end
    end

    style KEY fill:#3498db,stroke:#2980b9,color:#fff
    style VALUE fill:#2ecc71,stroke:#27ae60,color:#fff
    style H1 fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Poison Message Handling

```mermaid
flowchart TB
    CONSUME["Consume Message"] --> DESER{"Deserialize?"}

    DESER -->|"Success"| VALIDATE{"Validate?"}
    DESER -->|"Fail<br/>(bad JSON, wrong schema)"| POISON_DESER["POISON: Deserialization failure"]

    VALIDATE -->|"Success"| PROCESS["Process Business Logic"]
    VALIDATE -->|"Fail<br/>(missing fields, bad values)"| POISON_VAL["POISON: Validation failure"]

    PROCESS -->|"Success"| COMMIT["Commit Offset"]
    PROCESS -->|"Transient Error"| RETRY["Retry with backoff"]
    PROCESS -->|"Business Error<br/>(e.g., customer not found)"| POISON_BIZ["POISON: Business rule failure"]

    POISON_DESER --> DLQ["Send to DLQ with error context"]
    POISON_VAL --> DLQ
    POISON_BIZ --> DLQ

    DLQ --> COMMIT
    RETRY --> PROCESS

    style POISON_DESER fill:#e74c3c,stroke:#c0392b,color:#fff
    style POISON_VAL fill:#e74c3c,stroke:#c0392b,color:#fff
    style POISON_BIZ fill:#e74c3c,stroke:#c0392b,color:#fff
    style DLQ fill:#c0392b,stroke:#962d22,color:#fff
    style COMMIT fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Circuit Breaker Pattern

```mermaid
stateDiagram-v2
    [*] --> Closed

    Closed --> Open: Failures >= threshold<br/>(e.g., 5 consecutive)
    Closed --> Closed: Success / below threshold

    Open --> HalfOpen: After cool-down period<br/>(e.g., 30 seconds)

    HalfOpen --> Closed: Test message succeeds
    HalfOpen --> Open: Test message fails

    state Closed {
        [*] --> Processing
        Processing --> Processing: Process messages normally
        Processing --> [*]: Track failure count
    }

    state Open {
        [*] --> Paused
        Paused --> Paused: Pause consumption<br/>consumer.Pause(partitions)<br/>Wait for cool-down
        Paused --> [*]: Timer expires
    }

    state HalfOpen {
        [*] --> Testing
        Testing --> Testing: Process ONE message<br/>to test if dependency<br/>is back
        Testing --> [*]: Result determines next state
    }
```

### .NET Code: Circuit Breaker with Consumer

```csharp
using Confluent.Kafka;

var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe("orders");

var consecutiveFailures = 0;
const int failureThreshold = 5;
const int cooldownMs = 30_000;
var circuitOpen = false;
var circuitOpenedAt = DateTime.MinValue;

while (!cts.Token.IsCancellationRequested)
{
    if (circuitOpen)
    {
        // Check if cool-down has elapsed
        if ((DateTime.UtcNow - circuitOpenedAt).TotalMilliseconds >= cooldownMs)
        {
            Console.WriteLine("Circuit half-open: testing...");
            circuitOpen = false;
            consumer.Resume(consumer.Assignment);
        }
        else
        {
            await Task.Delay(1000, cts.Token);
            continue;
        }
    }

    var result = consumer.Consume(TimeSpan.FromSeconds(1));
    if (result == null) continue;

    try
    {
        await ProcessMessage(result);
        consecutiveFailures = 0; // Reset on success
        consumer.Commit(result);
    }
    catch (Exception ex)
    {
        consecutiveFailures++;
        if (consecutiveFailures >= failureThreshold)
        {
            Console.WriteLine($"Circuit OPEN after {consecutiveFailures} failures");
            circuitOpen = true;
            circuitOpenedAt = DateTime.UtcNow;
            consumer.Pause(consumer.Assignment);
        }
    }
}
```

---

## Error Handling Decision Matrix

```mermaid
graph TB
    ERR{Error Type?}

    ERR -->|"Transient<br/>(network, timeout)"| T["Retry with exponential backoff<br/>Max 3-5 attempts<br/>Then → Retry Topic or DLQ"]

    ERR -->|"Deserialization<br/>(bad format)"| D["Send directly to DLQ<br/>Never retry<br/>Fix at source"]

    ERR -->|"Validation<br/>(bad data)"| V["Send directly to DLQ<br/>Never retry<br/>Fix at source"]

    ERR -->|"Dependency down<br/>(DB, API)"| DEP["Circuit breaker<br/>Pause consumption<br/>Wait for recovery"]

    ERR -->|"Rate limited<br/>(external API)"| RL["Backpressure<br/>Slow down consumption<br/>Respect rate limits"]

    ERR -->|"Authorization<br/>(wrong credentials)"| AUTH["STOP consumer<br/>Alert ops team<br/>Fix configuration"]

    style T fill:#f39c12,stroke:#e67e22,color:#fff
    style D fill:#e74c3c,stroke:#c0392b,color:#fff
    style V fill:#e74c3c,stroke:#c0392b,color:#fff
    style DEP fill:#3498db,stroke:#2980b9,color:#fff
    style RL fill:#9b59b6,stroke:#8e44ad,color:#fff
    style AUTH fill:#c0392b,stroke:#962d22,color:#fff
```

---

## DLQ Recovery Strategies

```mermaid
flowchart TB
    DLQ["DLQ Topic<br/>orders.dlq"]

    DLQ --> S1["Strategy 1: Manual Review<br/>─────────────<br/>Human inspects DLQ messages<br/>in Kafka UI (localhost:8080)<br/>Decides action per message"]

    DLQ --> S2["Strategy 2: Auto-Retry Job<br/>─────────────<br/>Scheduled job reads DLQ<br/>Attempts reprocessing<br/>After fix is deployed"]

    DLQ --> S3["Strategy 3: Requeue<br/>─────────────<br/>Produce messages back<br/>to source topic<br/>After root cause fixed"]

    DLQ --> S4["Strategy 4: Archive<br/>─────────────<br/>Move to long-term storage<br/>(S3, Blob Storage)<br/>For audit/compliance"]

    S1 --> ACT1["Fix message → Requeue"]
    S1 --> ACT2["Discard message"]
    S2 --> ACT3["Automatic recovery"]
    S3 --> ACT4["Full reprocessing"]
    S4 --> ACT5["Audit trail only"]

    style S1 fill:#3498db,stroke:#2980b9,color:#fff
    style S2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style S3 fill:#f39c12,stroke:#e67e22,color:#fff
    style S4 fill:#9b59b6,stroke:#8e44ad,color:#fff
```

---

## Use Case: Payment Processing Error Handling

```mermaid
sequenceDiagram
    participant K as payments topic
    participant C as Payment Consumer
    participant GW as Payment Gateway
    participant RT as payments.retry
    participant DLQ as payments.dlq
    participant ALERT as Alert Service

    C->>K: Consume payment event
    C->>GW: Process payment

    alt Success
        GW-->>C: Payment confirmed
        C->>K: Commit offset
    else Gateway timeout (transient)
        GW--xC: Timeout
        C->>C: Retry 1 (100ms backoff)
        C->>GW: Retry payment
        GW--xC: Timeout again
        C->>C: Retry 2 (200ms backoff)
        C->>GW: Retry payment
        GW--xC: Timeout again
        C->>RT: Send to retry topic<br/>(process later)
        C->>K: Commit offset
    else Invalid card (permanent)
        GW-->>C: Card declined: invalid number
        C->>DLQ: Send to DLQ<br/>(permanent error, no retry)
        C->>K: Commit offset
        C->>ALERT: Alert: payment failed
    else Gateway down (dependency)
        GW--xC: Connection refused
        C->>C: Circuit breaker OPEN
        C->>C: Pause consumption 30s
        Note over C: Wait for gateway recovery
        C->>C: Circuit half-open, test
        C->>GW: Test payment
        GW-->>C: Success!
        C->>C: Circuit CLOSED, resume
    end
```

---

## Monitoring Errors

```mermaid
graph TB
    subgraph "Key Metrics to Monitor"
        M1["Consumer Lag<br/>per partition<br/>Alert: > 10,000"]
        M2["DLQ Message Rate<br/>per minute<br/>Alert: > 10/min"]
        M3["Retry Rate<br/>messages retried / total<br/>Alert: > 5%"]
        M4["Circuit Breaker State<br/>open/closed/half-open<br/>Alert: open > 1 min"]
        M5["Processing Errors<br/>per error type<br/>Alert: spike detection"]
        M6["Consumer Rebalance Rate<br/>rebalances per hour<br/>Alert: > 5/hour"]
    end

    M1 --> DASH[Grafana Dashboard]
    M2 --> DASH
    M3 --> DASH
    M4 --> DASH
    M5 --> DASH
    M6 --> DASH

    style M1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style M2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style M3 fill:#f39c12,stroke:#e67e22,color:#fff
    style M4 fill:#f39c12,stroke:#e67e22,color:#fff
    style M5 fill:#3498db,stroke:#2980b9,color:#fff
    style M6 fill:#3498db,stroke:#2980b9,color:#fff
```
