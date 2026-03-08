# 08 — Streaming & Real-Time Processing

## What is Stream Processing?

```mermaid
graph LR
    subgraph "Batch Processing (Traditional)"
        BP_IN["Collect data<br/>over hours/days"] --> BP_PROC["Process<br/>entire batch"] --> BP_OUT["Output<br/>results"]
        BP_NOTE["Latency: minutes to hours<br/>Example: nightly ETL job"]
    end

    subgraph "Stream Processing (Kafka)"
        SP_IN["Continuous<br/>event flow"] --> SP_PROC["Process each<br/>event as it arrives"] --> SP_OUT["Continuous<br/>output"]
        SP_NOTE["Latency: milliseconds to seconds<br/>Example: real-time fraud detection"]
    end

    style BP_NOTE fill:#f39c12,stroke:#e67e22,color:#fff
    style SP_NOTE fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Core Pattern: Consume-Transform-Produce

```mermaid
graph LR
    subgraph "Pipeline Stage 1"
        SRC["raw-events<br/>topic"]
        C1["Consumer"]
        PROC1["Filter &<br/>Validate"]
        P1["Producer"]
        DST1["valid-events<br/>topic"]

        SRC --> C1 --> PROC1 --> P1 --> DST1
    end

    subgraph "Pipeline Stage 2"
        C2["Consumer"]
        PROC2["Enrich &<br/>Categorize"]
        P2["Producer"]
        DST2["enriched-events<br/>topic"]

        DST1 --> C2 --> PROC2 --> P2 --> DST2
    end

    subgraph "Pipeline Stage 3"
        C3["Consumer"]
        PROC3["Aggregate<br/>per window"]
        P3["Producer"]
        DST3["metrics<br/>topic"]

        DST2 --> C3 --> PROC3 --> P3 --> DST3
    end

    style SRC fill:#e74c3c,stroke:#c0392b,color:#fff
    style DST1 fill:#f39c12,stroke:#e67e22,color:#fff
    style DST2 fill:#3498db,stroke:#2980b9,color:#fff
    style DST3 fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Stream Processing Topologies

### Filter

```mermaid
graph LR
    IN["all-orders<br/>1000 msg/s"] --> FILTER{"amount > $100?"}
    FILTER -->|"Yes"| OUT["high-value-orders<br/>200 msg/s"]
    FILTER -->|"No"| DROP["Dropped<br/>800 msg/s"]

    style IN fill:#3498db,stroke:#2980b9,color:#fff
    style OUT fill:#2ecc71,stroke:#27ae60,color:#fff
    style DROP fill:#95a5a6,stroke:#7f8c8d,color:#fff
```

### Map (Transform)

```mermaid
graph LR
    IN["raw-order<br/>{id, customerId, items[], total}"]
    MAP["Transform"]
    OUT["order-summary<br/>{id, total, itemCount, category}"]

    IN --> MAP --> OUT

    style MAP fill:#f39c12,stroke:#e67e22,color:#fff
```

### FlatMap (One-to-Many)

```mermaid
graph LR
    IN["order<br/>{items: [A, B, C]}"]
    FLATMAP["FlatMap"]
    OUT1["item-event: A"]
    OUT2["item-event: B"]
    OUT3["item-event: C"]

    IN --> FLATMAP
    FLATMAP --> OUT1
    FLATMAP --> OUT2
    FLATMAP --> OUT3

    style FLATMAP fill:#9b59b6,stroke:#8e44ad,color:#fff
```

### Branch (Route)

```mermaid
graph TB
    IN["orders topic"]
    BRANCH{"Route by region"}
    US["us-orders topic"]
    EU["eu-orders topic"]
    AP["apac-orders topic"]
    OTHER["other-orders topic"]

    IN --> BRANCH
    BRANCH -->|"US"| US
    BRANCH -->|"EU"| EU
    BRANCH -->|"APAC"| AP
    BRANCH -->|"Default"| OTHER

    style US fill:#3498db,stroke:#2980b9,color:#fff
    style EU fill:#2ecc71,stroke:#27ae60,color:#fff
    style AP fill:#f39c12,stroke:#e67e22,color:#fff
```

### Merge (Many-to-One)

```mermaid
graph LR
    US["us-orders"] --> MERGE["all-orders<br/>topic"]
    EU["eu-orders"] --> MERGE
    AP["apac-orders"] --> MERGE

    style MERGE fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Windowed Aggregation

### Window Types

```mermaid
graph TB
    subgraph "Tumbling Window (Fixed, Non-overlapping)"
        TW_1["Window 1<br/>10:00-10:10"] --> TW_2["Window 2<br/>10:10-10:20"] --> TW_3["Window 3<br/>10:20-10:30"]
        TW_E1["Event @10:03"] --> TW_1
        TW_E2["Event @10:08"] --> TW_1
        TW_E3["Event @10:12"] --> TW_2
        TW_E4["Event @10:22"] --> TW_3
    end

    subgraph "Hopping Window (Fixed, Overlapping)"
        HW_1["Window 1<br/>10:00-10:10"]
        HW_2["Window 2<br/>10:05-10:15"]
        HW_3["Window 3<br/>10:10-10:20"]
        HW_E1["Event @10:07"] --> HW_1
        HW_E1 --> HW_2
        HW_NOTE["Advance = 5min, Size = 10min<br/>Event can be in multiple windows"]
    end

    subgraph "Sliding Window (Event-triggered)"
        SW_E1["Event @10:03"] --> SW_1["Window: 10:03 ± 5min"]
        SW_E2["Event @10:07"] --> SW_2["Window: 10:07 ± 5min"]
        SW_NOTE["Window around each event<br/>Events within diff of each other<br/>are in same window"]
    end

    subgraph "Session Window (Gap-based)"
        SESS_E1["Event @10:00"] --> SESS_1["Session 1"]
        SESS_E2["Event @10:02"] --> SESS_1
        SESS_E3["Event @10:04"] --> SESS_1
        SESS_GAP["... 15 min gap ..."]
        SESS_E4["Event @10:25"] --> SESS_2["Session 2"]
        SESS_NOTE["Inactivity gap = 10min<br/>Session ends when no events for 10min"]
    end

    style TW_1 fill:#3498db,stroke:#2980b9,color:#fff
    style HW_1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style SW_1 fill:#f39c12,stroke:#e67e22,color:#fff
    style SESS_1 fill:#9b59b6,stroke:#8e44ad,color:#fff
```

### Tumbling Window — Detailed

```mermaid
sequenceDiagram
    participant E as Events
    participant W as Window Manager
    participant S as State Store
    participant O as Output

    Note over E,O: Window size: 10 seconds

    E->>W: Order $100 @10:00:03
    W->>S: Window[10:00:00-10:00:10] += $100<br/>Count: 1, Sum: $100

    E->>W: Order $250 @10:00:05
    W->>S: Window[10:00:00-10:00:10] += $250<br/>Count: 2, Sum: $350

    E->>W: Order $75 @10:00:08
    W->>S: Window[10:00:00-10:00:10] += $75<br/>Count: 3, Sum: $425

    Note over W: 10:00:10 — Window closes!

    W->>O: Emit: {window: "10:00:00-10:00:10",<br/>count: 3, sum: $425, avg: $141.67}

    E->>W: Order $500 @10:00:12
    W->>S: Window[10:00:10-10:00:20] += $500<br/>Count: 1, Sum: $500
```

---

## Stream Joins

### KTable-KTable Join (Enrichment)

```mermaid
graph TB
    subgraph "Orders Stream"
        OS["orders topic<br/>Key: orderId"]
        O1["O-1: {customerId: C-1, amount: 500}"]
    end

    subgraph "Customers Table (Compacted Topic)"
        CT["customers topic<br/>Key: customerId<br/>cleanup.policy=compact"]
        C1["C-1: {name: Alice, tier: Gold}"]
        C2["C-2: {name: Bob, tier: Silver}"]
    end

    subgraph "Local State Store"
        CACHE["Customer Cache<br/>(materialized from compacted topic)"]
    end

    subgraph "Output"
        OUT["enriched-orders topic<br/>Key: orderId"]
        E1["O-1: {customer: Alice, tier: Gold, amount: 500}"]
    end

    CT -->|"Continuously<br/>update cache"| CACHE
    OS --> JOIN{"Lookup Join<br/>order.customerId → cache"}
    CACHE --> JOIN
    JOIN --> OUT

    style JOIN fill:#e74c3c,stroke:#c0392b,color:#fff
    style CACHE fill:#f39c12,stroke:#e67e22,color:#fff
```

### Stream-Stream Join (Time-Windowed)

```mermaid
graph TB
    subgraph "Orders Stream"
        O_TOPIC["orders topic"]
        O1["Order O-1<br/>@10:00:00"]
    end

    subgraph "Payments Stream"
        P_TOPIC["payments topic"]
        P1["Payment for O-1<br/>@10:00:05"]
    end

    subgraph "Join Window (10 seconds)"
        JOIN{"Join on orderId<br/>within 10s window"}
    end

    subgraph "Output"
        OUT["confirmed-orders topic"]
        MATCHED["O-1: Matched!<br/>order + payment joined"]
        UNMATCHED["O-2: No payment<br/>within 10s window"]
    end

    O1 --> JOIN
    P1 --> JOIN
    JOIN -->|"Match found"| MATCHED
    JOIN -->|"Window expired<br/>no match"| UNMATCHED

    style JOIN fill:#3498db,stroke:#2980b9,color:#fff
    style MATCHED fill:#2ecc71,stroke:#27ae60,color:#fff
    style UNMATCHED fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Backpressure Handling

```mermaid
graph TB
    subgraph "Problem: Consumer Too Slow"
        FAST_P["Producer: 10,000 msg/s"] --> TOPIC["Topic"]
        TOPIC --> SLOW_C["Consumer: 1,000 msg/s"]
        LAG["Consumer Lag grows<br/>9,000 msg/s accumulating"]
    end

    subgraph "Solutions"
        S1["1. Scale Consumers<br/>Add more instances<br/>(up to partition count)"]
        S2["2. Increase Partitions<br/>More parallelism<br/>(plan ahead)"]
        S3["3. Batch Processing<br/>Process N messages at once<br/>Amortize overhead"]
        S4["4. Async Processing<br/>Process in parallel<br/>(lose ordering per partition)"]
        S5["5. consumer.Pause()<br/>Temporarily stop fetching<br/>from overloaded partitions"]
    end

    style LAG fill:#e74c3c,stroke:#c0392b,color:#fff
    style S1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style S5 fill:#f39c12,stroke:#e67e22,color:#fff
```

### Pause/Resume for Backpressure

```mermaid
sequenceDiagram
    participant C as Consumer
    participant B as Broker
    participant Q as Internal Queue

    C->>B: Fetch (all partitions)
    B-->>C: 5000 messages
    C->>Q: Buffer messages

    Note over Q: Queue size > threshold (1000)

    C->>C: consumer.Pause([P0, P1, P2])
    Note over C: Stop fetching new messages

    loop Process buffered messages
        C->>Q: Dequeue message
        C->>C: Process message
    end

    Note over Q: Queue size < low watermark (100)

    C->>C: consumer.Resume([P0, P1, P2])
    Note over C: Resume fetching

    C->>B: Fetch (all partitions)
    B-->>C: New messages
```

---

## Real-Time Use Cases

### Use Case 1: Fraud Detection Pipeline

```mermaid
graph LR
    subgraph "Ingestion"
        TXN["transactions<br/>topic"]
    end

    subgraph "Real-Time Processing"
        VELOCITY["Velocity Check<br/>Count transactions<br/>per card per minute"]
        GEO["Geo Check<br/>Distance between<br/>consecutive transactions"]
        AMOUNT["Amount Check<br/>Deviation from<br/>normal spending"]
    end

    subgraph "Decision"
        SCORE["Risk Scorer<br/>Combine signals"]
        DECIDE{"Score > 0.8?"}
    end

    subgraph "Actions"
        APPROVE["approved-txns<br/>topic"]
        BLOCK["blocked-txns<br/>topic"]
        ALERT["fraud-alerts<br/>topic"]
    end

    TXN --> VELOCITY
    TXN --> GEO
    TXN --> AMOUNT

    VELOCITY --> SCORE
    GEO --> SCORE
    AMOUNT --> SCORE

    SCORE --> DECIDE
    DECIDE -->|"No"| APPROVE
    DECIDE -->|"Yes"| BLOCK
    DECIDE -->|"Yes"| ALERT

    style TXN fill:#3498db,stroke:#2980b9,color:#fff
    style DECIDE fill:#f39c12,stroke:#e67e22,color:#fff
    style BLOCK fill:#e74c3c,stroke:#c0392b,color:#fff
    style APPROVE fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Use Case 2: Real-Time Dashboard

```mermaid
graph TB
    subgraph "Sources"
        WEB["Web clickstream"]
        APP["Mobile app events"]
        API["API calls"]
    end

    subgraph "Stream Processing"
        AGG["Aggregate<br/>5-second windows"]
        TOP["Top-N<br/>Popular pages"]
        COUNT["Unique users<br/>HyperLogLog"]
    end

    subgraph "Output"
        METRICS["metrics topic<br/>Windowed results"]
        WS["WebSocket Server<br/>Push to browsers"]
        DASH["Live Dashboard<br/>Charts update in real-time"]
    end

    WEB --> AGG
    APP --> AGG
    API --> AGG

    AGG --> TOP
    AGG --> COUNT
    TOP --> METRICS
    COUNT --> METRICS
    METRICS --> WS --> DASH

    style DASH fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Use Case 3: IoT Sensor Pipeline

```mermaid
graph LR
    subgraph "Edge"
        S1["Sensor 1<br/>1000 readings/s"]
        S2["Sensor 2<br/>1000 readings/s"]
        S3["Sensor N<br/>1000 readings/s"]
    end

    subgraph "Ingestion"
        RAW["raw-telemetry<br/>topic<br/>100K msg/s"]
    end

    subgraph "Processing Pipeline"
        DEDUP["Dedup<br/>Remove duplicate readings"]
        SMOOTH["Smooth<br/>Moving average<br/>10-second window"]
        DETECT["Anomaly Detection<br/>Z-score > 3?"]
    end

    subgraph "Output"
        CLEAN["clean-telemetry"]
        ANOMALY["anomalies"]
        ARCHIVE["archive<br/>(S3 sink connector)"]
    end

    S1 --> RAW
    S2 --> RAW
    S3 --> RAW

    RAW --> DEDUP --> SMOOTH --> DETECT
    SMOOTH --> CLEAN
    DETECT -->|"anomaly"| ANOMALY
    CLEAN --> ARCHIVE

    style RAW fill:#e74c3c,stroke:#c0392b,color:#fff
    style ANOMALY fill:#f39c12,stroke:#e67e22,color:#fff
    style CLEAN fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## .NET Code: Windowed Aggregation

```csharp
using System.Collections.Concurrent;
using Confluent.Kafka;

// Simple tumbling window implementation
var windowDuration = TimeSpan.FromSeconds(10);
var windows = new ConcurrentDictionary<string, WindowState>();

using var consumer = new ConsumerBuilder<string, string>(config).Build();
using var producer = new ProducerBuilder<string, string>(producerConfig).Build();
consumer.Subscribe("orders");

while (!cts.Token.IsCancellationRequested)
{
    var result = consumer.Consume(TimeSpan.FromSeconds(1));
    if (result == null)
    {
        EmitClosedWindows();  // Check for expired windows
        continue;
    }

    var order = JsonSerializer.Deserialize<Order>(result.Message.Value);
    var windowKey = GetWindowKey(DateTime.UtcNow, windowDuration);
    var aggKey = $"{windowKey}|{order.Region}";

    windows.AddOrUpdate(aggKey,
        _ => new WindowState(windowKey, order.Region, 1, order.Amount),
        (_, state) => state with
        {
            Count = state.Count + 1,
            TotalAmount = state.TotalAmount + order.Amount
        });
}

void EmitClosedWindows()
{
    var now = DateTime.UtcNow;
    foreach (var (key, state) in windows)
    {
        if (now - state.WindowEnd > TimeSpan.FromSeconds(5)) // Grace period
        {
            producer.Produce("order-metrics", new Message<string, string>
            {
                Key = state.Region,
                Value = JsonSerializer.Serialize(new
                {
                    state.WindowStart,
                    state.WindowEnd,
                    state.Region,
                    state.Count,
                    state.TotalAmount,
                    AverageAmount = state.TotalAmount / state.Count
                })
            });
            windows.TryRemove(key, out _);
        }
    }
}

string GetWindowKey(DateTime ts, TimeSpan window) =>
    new DateTime(ts.Ticks - ts.Ticks % window.Ticks, DateTimeKind.Utc)
        .ToString("o");

record WindowState(
    string WindowStart, string Region,
    int Count, decimal TotalAmount)
{
    public DateTime WindowEnd =>
        DateTime.Parse(WindowStart) + TimeSpan.FromSeconds(10);
}
```
