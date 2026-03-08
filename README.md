# Apache Kafka with .NET — Beginner to Mastery Guide

A comprehensive, recipe-based guide to Apache Kafka using .NET (C#), built for developers who understand Azure Service Bus and want to master Kafka's event streaming platform.

> **Deep-Dive Documentation:** See the [`docs/`](docs/) folder for 10 detailed concept documents with extensive Mermaid diagrams, sequence flows, and use cases covering every topic from fundamentals to production operations.

---

## Table of Contents

1. [What is Kafka?](#1-what-is-kafka)
2. [Kafka vs Azure Service Bus](#2-kafka-vs-azure-service-bus)
3. [Core Architecture](#3-core-architecture)
4. [KRaft Mode (No ZooKeeper)](#4-kraft-mode-no-zookeeper)
5. [Project Setup](#5-project-setup)
6. [Recipe 1: Basic Producer](#6-recipe-1-basic-producer)
7. [Recipe 2: Basic Consumer](#7-recipe-2-basic-consumer)
8. [Recipe 3: Advanced Producer](#8-recipe-3-advanced-producer)
9. [Recipe 4: Advanced Consumer](#9-recipe-4-advanced-consumer)
10. [Topic & Partition Strategy](#10-topic--partition-strategy)
11. [Recipe 5: Error Handling & Dead Letter Topics](#11-recipe-5-error-handling--dead-letter-topics)
12. [Recipe 6: Real-Time Streaming](#12-recipe-6-real-time-streaming)
13. [Delivery Guarantees](#13-delivery-guarantees)
14. [Production Checklist](#14-production-checklist)

---

## 1. What is Kafka?

Apache Kafka is a **distributed event streaming platform** used for building real-time data pipelines and streaming applications.

```mermaid
graph LR
    subgraph "What Kafka Does"
        A[📥 Publish] --> K[Apache Kafka]
        K --> B[📤 Subscribe]
        K --> C[💾 Store]
        K --> D[⚙️ Process]
    end

    style K fill:#e74c3c,stroke:#c0392b,color:#fff
    style A fill:#3498db,stroke:#2980b9,color:#fff
    style B fill:#2ecc71,stroke:#27ae60,color:#fff
    style C fill:#f39c12,stroke:#e67e22,color:#fff
    style D fill:#9b59b6,stroke:#8e44ad,color:#fff
```

### Kafka in One Sentence

> Kafka is a **distributed commit log** where producers append messages to topics, and consumers read them at their own pace — messages are **never deleted** after reading (they expire based on retention policy).

### Why Kafka Over Traditional Message Queues?

| Feature | Traditional Queue (Service Bus) | Kafka |
|---------|-------------------------------|-------|
| Message lifecycle | Deleted after consumption | Retained for configurable duration |
| Replay capability | No (once consumed, gone) | Yes (seek to any offset/timestamp) |
| Throughput | Thousands/sec | Millions/sec |
| Consumer model | Push (broker sends to you) | Pull (you ask the broker) |
| Ordering | Per queue/session | Per partition (guaranteed) |
| Storage | Transient | Durable log (days/weeks/forever) |

---

## 2. Kafka vs Azure Service Bus

Since you already know Azure Service Bus, here's the Rosetta Stone:

```mermaid
graph TB
    subgraph "Azure Service Bus"
        SB_NS[Namespace<br/>= Connection String]
        SB_Q[Queue<br/>= Point-to-Point]
        SB_T[Topic<br/>= Pub/Sub]
        SB_S[Subscription<br/>= Filtered Receiver]
        SB_DLQ[Dead Letter Queue<br/>= Built-in]
        SB_SS[Session<br/>= Ordered Messages]

        SB_NS --> SB_Q
        SB_NS --> SB_T
        SB_T --> SB_S
        SB_Q --> SB_DLQ
        SB_S --> SB_DLQ
        SB_Q --> SB_SS
    end

    subgraph "Apache Kafka"
        K_CL[Cluster<br/>= Bootstrap Servers]
        K_T[Topic<br/>= Category of Events]
        K_P[Partition<br/>= Ordered Shard]
        K_CG[Consumer Group<br/>= Load Balancing]
        K_DLT[Dead Letter Topic<br/>= Custom Implementation]
        K_KEY[Message Key<br/>= Partition Routing]

        K_CL --> K_T
        K_T --> K_P
        K_P --> K_CG
        K_T --> K_DLT
        K_P --> K_KEY
    end

    SB_NS -. "maps to" .-> K_CL
    SB_T -. "maps to" .-> K_T
    SB_S -. "maps to" .-> K_CG
    SB_DLQ -. "maps to" .-> K_DLT
    SB_SS -. "maps to" .-> K_KEY

    style SB_NS fill:#0078d4,stroke:#005a9e,color:#fff
    style SB_Q fill:#0078d4,stroke:#005a9e,color:#fff
    style SB_T fill:#0078d4,stroke:#005a9e,color:#fff
    style SB_S fill:#0078d4,stroke:#005a9e,color:#fff
    style SB_DLQ fill:#0078d4,stroke:#005a9e,color:#fff
    style SB_SS fill:#0078d4,stroke:#005a9e,color:#fff
    style K_CL fill:#e74c3c,stroke:#c0392b,color:#fff
    style K_T fill:#e74c3c,stroke:#c0392b,color:#fff
    style K_P fill:#e74c3c,stroke:#c0392b,color:#fff
    style K_CG fill:#e74c3c,stroke:#c0392b,color:#fff
    style K_DLT fill:#e74c3c,stroke:#c0392b,color:#fff
    style K_KEY fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Detailed Mapping

| Azure Service Bus | Apache Kafka | Notes |
|---|---|---|
| Namespace | Cluster (Bootstrap Servers) | Connection endpoint |
| Queue | Topic (1 consumer group) | Point-to-point pattern |
| Topic | Topic | Pub/sub pattern |
| Subscription | Consumer Group | Each group gets all messages |
| Session ID | Message Key | Guarantees ordering |
| Dead Letter Queue | Dead Letter Topic (custom) | You build it yourself |
| `ServiceBusSender` | `IProducer<K,V>` | Send messages |
| `ServiceBusProcessor` | `IConsumer<K,V>` | Receive messages |
| `CompleteMessageAsync()` | `consumer.Commit()` | Acknowledge processing |
| `AbandonMessageAsync()` | Don't commit offset | Message will be redelivered |
| Peek Lock | Manual offset commit | Control when to acknowledge |
| Auto-Complete | Auto-Commit | Automatic acknowledgment |
| Message TTL | Log Retention | How long messages are kept |
| Duplicate Detection | Idempotent Producer | Prevent duplicate messages |
| Transaction | Kafka Transaction | Atomic multi-message operations |

---

## 3. Core Architecture

### Kafka Cluster Architecture

```mermaid
graph TB
    subgraph "Kafka Cluster (3 Brokers)"
        subgraph "Broker 1 (Controller)"
            B1_P0["orders P0<br/>LEADER"]
            B1_P1["orders P1<br/>FOLLOWER"]
            B1_P2["orders P2<br/>FOLLOWER"]
        end
        subgraph "Broker 2"
            B2_P0["orders P0<br/>FOLLOWER"]
            B2_P1["orders P1<br/>LEADER"]
            B2_P2["orders P2<br/>FOLLOWER"]
        end
        subgraph "Broker 3"
            B3_P0["orders P0<br/>FOLLOWER"]
            B3_P1["orders P1<br/>FOLLOWER"]
            B3_P2["orders P2<br/>LEADER"]
        end
    end

    P[Producer] -->|"key=A"| B1_P0
    P -->|"key=B"| B2_P1
    P -->|"key=C"| B3_P2

    B1_P0 --> C1[Consumer 1]
    B2_P1 --> C2[Consumer 2]
    B3_P2 --> C3[Consumer 3]

    B1_P0 -.->|replicate| B2_P0
    B1_P0 -.->|replicate| B3_P0
    B2_P1 -.->|replicate| B1_P1
    B2_P1 -.->|replicate| B3_P1
    B3_P2 -.->|replicate| B1_P2
    B3_P2 -.->|replicate| B2_P2

    style B1_P0 fill:#2ecc71,stroke:#27ae60,color:#fff
    style B2_P1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style B3_P2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style B1_P1 fill:#95a5a6,stroke:#7f8c8d,color:#fff
    style B1_P2 fill:#95a5a6,stroke:#7f8c8d,color:#fff
    style B2_P0 fill:#95a5a6,stroke:#7f8c8d,color:#fff
    style B2_P2 fill:#95a5a6,stroke:#7f8c8d,color:#fff
    style B3_P0 fill:#95a5a6,stroke:#7f8c8d,color:#fff
    style B3_P1 fill:#95a5a6,stroke:#7f8c8d,color:#fff
```

### Key Concepts

#### Topics and Partitions

```mermaid
graph LR
    subgraph "Topic: orders (3 partitions)"
        subgraph "Partition 0"
            P0_0[Offset 0] --> P0_1[Offset 1] --> P0_2[Offset 2] --> P0_3[Offset 3]
        end
        subgraph "Partition 1"
            P1_0[Offset 0] --> P1_1[Offset 1] --> P1_2[Offset 2]
        end
        subgraph "Partition 2"
            P2_0[Offset 0] --> P2_1[Offset 1] --> P2_2[Offset 2] --> P2_3[Offset 3] --> P2_4[Offset 4]
        end
    end

    W[New Write] -->|"append only"| P0_3
    R[Consumer reads<br/>at own pace] -.->|"current offset"| P1_1

    style P0_3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style P1_1 fill:#3498db,stroke:#2980b9,color:#fff
```

> **Partition** = an ordered, immutable sequence of messages. Like a chapter in a book.
> **Offset** = the position of a message within a partition. Like a page number.

#### Consumer Groups

```mermaid
graph TB
    subgraph "Topic: orders (3 partitions)"
        P0[Partition 0]
        P1[Partition 1]
        P2[Partition 2]
    end

    subgraph "Consumer Group A (3 consumers)"
        CGA1[Consumer A1]
        CGA2[Consumer A2]
        CGA3[Consumer A3]
    end

    subgraph "Consumer Group B (2 consumers)"
        CGB1[Consumer B1]
        CGB2[Consumer B2]
    end

    P0 --> CGA1
    P1 --> CGA2
    P2 --> CGA3

    P0 --> CGB1
    P1 --> CGB1
    P2 --> CGB2

    style P0 fill:#e74c3c,stroke:#c0392b,color:#fff
    style P1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style P2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style CGA1 fill:#3498db,stroke:#2980b9,color:#fff
    style CGA2 fill:#3498db,stroke:#2980b9,color:#fff
    style CGA3 fill:#3498db,stroke:#2980b9,color:#fff
    style CGB1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style CGB2 fill:#2ecc71,stroke:#27ae60,color:#fff
```

> **Rules:**
> - Each partition is consumed by exactly ONE consumer in a group
> - If consumers > partitions, some consumers sit idle
> - If consumers < partitions, some consumers handle multiple partitions
> - Different groups are completely independent (each gets ALL messages)

#### Message Anatomy

```mermaid
graph LR
    subgraph "Kafka Message (Record)"
        direction TB
        K["Key (bytes)<br/>Determines partition"]
        V["Value (bytes)<br/>Your data/payload"]
        H["Headers (key-value pairs)<br/>Metadata"]
        TS["Timestamp<br/>Event time or ingestion time"]
        O["Offset<br/>Position in partition<br/>(assigned by broker)"]
    end

    style K fill:#e74c3c,stroke:#c0392b,color:#fff
    style V fill:#3498db,stroke:#2980b9,color:#fff
    style H fill:#f39c12,stroke:#e67e22,color:#fff
    style TS fill:#2ecc71,stroke:#27ae60,color:#fff
    style O fill:#9b59b6,stroke:#8e44ad,color:#fff
```

---

## 4. KRaft Mode (No ZooKeeper)

### What Changed: ZooKeeper vs KRaft

```mermaid
graph TB
    subgraph "OLD: ZooKeeper Mode"
        ZK[ZooKeeper Ensemble<br/>3+ separate nodes]
        ZB1[Broker 1]
        ZB2[Broker 2]
        ZB3[Broker 3]
        ZK --> ZB1
        ZK --> ZB2
        ZK --> ZB3
    end

    subgraph "NEW: KRaft Mode"
        KB1[Broker 1<br/>+ Controller]
        KB2[Broker 2<br/>+ Controller]
        KB3[Broker 3<br/>+ Controller]
        KB1 <-->|Raft consensus| KB2
        KB2 <-->|Raft consensus| KB3
        KB1 <-->|Raft consensus| KB3
    end

    style ZK fill:#e74c3c,stroke:#c0392b,color:#fff
    style KB1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style KB2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style KB3 fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Why KRaft?

| Aspect | ZooKeeper Mode | KRaft Mode |
|--------|---------------|------------|
| Architecture | Separate ZK cluster needed | Self-contained |
| Setup complexity | 6+ containers minimum | 3 containers |
| Metadata management | External (ZooKeeper) | Internal (Raft log) |
| Failover speed | Seconds to minutes | Sub-second |
| Scalability | Limited by ZK | Scales with cluster |
| Status | **Deprecated since Kafka 3.5** | **Production-ready since 3.3** |

### KRaft Node Roles

```mermaid
graph TB
    subgraph "KRaft Process Roles"
        subgraph "Combined Mode (our setup)"
            CM[broker,controller<br/>Handles data + metadata<br/>Good for small clusters]
        end
        subgraph "Separated Mode (production)"
            BR[broker<br/>Handles data only<br/>Partition storage + replication]
            CT[controller<br/>Handles metadata only<br/>Leader election + config]
        end
    end

    style CM fill:#3498db,stroke:#2980b9,color:#fff
    style BR fill:#2ecc71,stroke:#27ae60,color:#fff
    style CT fill:#f39c12,stroke:#e67e22,color:#fff
```

### Docker Setup (KRaft Mode)

Our `docker-compose.yml` sets up a 3-broker KRaft cluster:

```bash
# Start the cluster
docker compose up -d

# Verify all brokers are running
docker compose ps

# Check cluster health
docker exec kafka-1 kafka-metadata.sh --snapshot /var/lib/kafka/data/__cluster_metadata-0/00000000000000000000.log --cluster-id MkU3OEVBNTcwNTJENDM2Qg

# Create a topic
docker exec kafka-1 kafka-topics.sh --bootstrap-server localhost:29092 --create --topic orders --partitions 3 --replication-factor 3

# List topics
docker exec kafka-1 kafka-topics.sh --bootstrap-server localhost:29092 --list

# Describe a topic (see partition assignments)
docker exec kafka-1 kafka-topics.sh --bootstrap-server localhost:29092 --describe --topic orders

# Open Kafka UI in browser
# http://localhost:8080
```

### Key KRaft Configuration Explained

```yaml
# docker-compose.yml key settings explained:

KAFKA_PROCESS_ROLES: broker,controller    # This node does both roles
KAFKA_NODE_ID: 1                          # Unique ID per node
KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka-1:29093,2@kafka-2:29093,3@kafka-3:29093
#                                 ↑ All controller-eligible nodes vote
CLUSTER_ID: MkU3OEVBNTcwNTJENDM2Qg       # Must be identical across all nodes
```

---

## 5. Project Setup

### Solution Structure

```
DotnetKafka/
├── docker-compose.yml              # Kafka cluster (KRaft mode)
├── DotnetKafka.sln                 # .NET solution
├── README.md                       # This guide
└── src/
    ├── Kafka.BasicProducer/        # Recipe 1: Simple message sending
    ├── Kafka.BasicConsumer/        # Recipe 2: Simple message receiving
    ├── Kafka.AdvancedProducer/     # Recipe 3: Partitioning, transactions, JSON
    ├── Kafka.AdvancedConsumer/     # Recipe 4: Seeking, batching, multi-topic
    ├── Kafka.ErrorHandling/        # Recipe 5: Retry, DLQ, poison messages
    └── Kafka.Streaming/            # Recipe 6: Stream processing pipeline
```

### Quick Start

```bash
# 1. Start Kafka cluster
docker compose up -d

# 2. Wait for brokers to be ready (about 10-15 seconds)
docker compose logs -f kafka-1 | grep "started"

# 3. Create required topics
docker exec kafka-1 kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --topic orders --partitions 3 --replication-factor 3

docker exec kafka-1 kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --topic orders.retry --partitions 3 --replication-factor 3

docker exec kafka-1 kafka-topics.sh --bootstrap-server localhost:29092 \
  --create --topic orders.dlq --partitions 1 --replication-factor 3

# 4. Run a producer
dotnet run --project src/Kafka.BasicProducer

# 5. Run a consumer (in another terminal)
dotnet run --project src/Kafka.BasicConsumer

# 6. Open Kafka UI to visualize
# http://localhost:8080
```

### NuGet Packages Used

| Package | Purpose |
|---------|---------|
| `Confluent.Kafka` | Official .NET Kafka client |
| `System.Text.Json` | JSON serialization |
| `Polly` | Resilience and retry policies |

---

## 6. Recipe 1: Basic Producer

> **Source:** `src/Kafka.BasicProducer/Program.cs`

### How Producing Works

```mermaid
sequenceDiagram
    participant App as .NET Application
    participant PB as ProducerBuilder
    participant Prod as IProducer
    participant Buf as Internal Buffer
    participant Broker as Kafka Broker

    App->>PB: new ProducerBuilder(config)
    PB->>Prod: .Build()

    App->>Prod: ProduceAsync(topic, message)
    Prod->>Buf: Add to batch buffer
    Note over Buf: LingerMs=5, BatchSize=16KB
    Buf->>Broker: Send batch when ready
    Broker-->>Prod: Ack (partition, offset)
    Prod-->>App: DeliveryResult

    App->>Prod: Flush()
    Prod->>Buf: Force send remaining
    Buf->>Broker: Send final batch
```

### Key Configuration

```csharp
var config = new ProducerConfig
{
    BootstrapServers = "localhost:9092",  // Cluster address
    Acks = Acks.All,                      // Wait for all replicas
    EnableIdempotence = true,             // Prevent duplicates
    LingerMs = 5,                         // Batch window (ms)
    BatchSize = 16384,                    // Max batch size (bytes)
    CompressionType = CompressionType.Snappy  // Compress batches
};
```

### Service Bus Comparison

```csharp
// --- Azure Service Bus ---
var client = new ServiceBusClient(connectionString);
var sender = client.CreateSender("orders");
await sender.SendMessageAsync(new ServiceBusMessage("data")
{
    SessionId = "order-123",  // Controls ordering
    ApplicationProperties = { ["source"] = "api" }
});

// --- Apache Kafka ---
using var producer = new ProducerBuilder<string, string>(config).Build();
await producer.ProduceAsync("orders", new Message<string, string>
{
    Key = "order-123",        // Controls partition (= ordering)
    Value = "data",
    Headers = new Headers { { "source", Encoding.UTF8.GetBytes("api") } }
});
```

---

## 7. Recipe 2: Basic Consumer

> **Source:** `src/Kafka.BasicConsumer/Program.cs`

### How Consuming Works

```mermaid
sequenceDiagram
    participant App as .NET Application
    participant Con as IConsumer
    participant Coord as Group Coordinator
    participant Broker as Kafka Broker

    App->>Con: Subscribe("orders")
    Con->>Coord: JoinGroup(group-id)
    Coord->>Con: AssignPartitions([P0, P1])
    Note over Con: Partitions assigned!

    loop Consume Loop
        App->>Con: Consume(timeout)
        Con->>Broker: Fetch(topic, partition, offset)
        Broker-->>Con: Records batch
        Con-->>App: ConsumeResult

        App->>App: Process message
        App->>Con: Commit(offset)
        Con->>Coord: CommitOffset(partition, offset)
    end

    App->>Con: Close()
    Con->>Coord: LeaveGroup
    Note over Coord: Rebalance triggered!
```

### Offset Management (Critical Concept!)

```mermaid
graph LR
    subgraph "Partition 0"
        O0[0] --> O1[1] --> O2[2] --> O3[3] --> O4[4] --> O5[5] --> O6[6]
    end

    CO[Committed Offset = 3<br/>Last acknowledged] -.-> O3
    CP[Consumer Position = 5<br/>Currently reading] -.-> O5
    LEO[Log End Offset = 6<br/>Latest message] -.-> O6

    style O3 fill:#2ecc71,stroke:#27ae60,color:#fff
    style O5 fill:#3498db,stroke:#2980b9,color:#fff
    style O6 fill:#e74c3c,stroke:#c0392b,color:#fff
```

> **Committed Offset:** If the consumer crashes, it resumes from here (offset 4).
> **Consumer Position:** Where the consumer is currently reading.
> **Log End Offset:** The latest message written by producers.

### Auto-Commit vs Manual Commit

```mermaid
graph TB
    subgraph "Auto-Commit (Simpler)"
        AC1[Consume message] --> AC2[Process message]
        AC2 --> AC3[Background thread<br/>commits every 5s]
        AC3 -.->|"Risk: crash between<br/>process and commit<br/>= duplicate processing"| AC1
    end

    subgraph "Manual Commit (Safer)"
        MC1[Consume message] --> MC2[Process message]
        MC2 --> MC3[Explicit Commit]
        MC3 --> MC1
        MC2 -.->|"Risk: crash before commit<br/>= reprocess only this message"| MC1
    end

    style AC3 fill:#f39c12,stroke:#e67e22,color:#fff
    style MC3 fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## 8. Recipe 3: Advanced Producer

> **Source:** `src/Kafka.AdvancedProducer/Program.cs`

### Partitioning Strategies

```mermaid
graph TB
    subgraph "Strategy 1: Key-Based (Default)"
        M1[Message key=user-123] -->|"hash(key) % 3 = 1"| S1P1[Partition 1]
        M2[Message key=user-123] -->|"same hash = same partition"| S1P1
        M3[Message key=user-456] -->|"hash(key) % 3 = 0"| S1P0[Partition 0]
    end

    subgraph "Strategy 2: Explicit Partition"
        M4[VIP message] -->|"TopicPartition(0)"| S2P0[Partition 0<br/>Dedicated VIP]
    end

    subgraph "Strategy 3: Round-Robin (null key)"
        M5[Heartbeat 1] --> S3P0[Partition 0]
        M6[Heartbeat 2] --> S3P1[Partition 1]
        M7[Heartbeat 3] --> S3P2[Partition 2]
    end

    style S1P1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style S2P0 fill:#f39c12,stroke:#e67e22,color:#fff
    style S3P0 fill:#3498db,stroke:#2980b9,color:#fff
    style S3P1 fill:#3498db,stroke:#2980b9,color:#fff
    style S3P2 fill:#3498db,stroke:#2980b9,color:#fff
```

### Transactional Producer Flow

```mermaid
sequenceDiagram
    participant P as Producer
    participant TC as Transaction Coordinator
    participant B1 as Broker (orders topic)
    participant B2 as Broker (inventory topic)
    participant B3 as Broker (notifications topic)

    P->>TC: InitTransactions()
    P->>TC: BeginTransaction()

    P->>B1: Produce("orders", order)
    P->>B2: Produce("inventory", reservation)
    P->>B3: Produce("notifications", alert)

    alt Success
        P->>TC: CommitTransaction()
        TC->>B1: Mark committed
        TC->>B2: Mark committed
        TC->>B3: Mark committed
        Note over B1,B3: All 3 messages become<br/>visible atomically
    else Failure
        P->>TC: AbortTransaction()
        TC->>B1: Mark aborted
        TC->>B2: Mark aborted
        TC->>B3: Mark aborted
        Note over B1,B3: None of the messages<br/>are visible
    end
```

### ProduceAsync vs Produce (Fire-and-Forget)

```mermaid
graph LR
    subgraph "ProduceAsync (await each)"
        PA1[Send 1] -->|await| PA2[Send 2] -->|await| PA3[Send 3]
        PA_L[Latency: ~3x single send]
    end

    subgraph "Produce (callback-based)"
        PF1[Send 1]
        PF2[Send 2]
        PF3[Send 3]
        PF1 --> PF2 --> PF3 -->|Flush| PF4[All callbacks fire]
        PF_L[Latency: ~1x single send<br/>Much higher throughput]
    end

    style PA_L fill:#e74c3c,stroke:#c0392b,color:#fff
    style PF_L fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## 9. Recipe 4: Advanced Consumer

> **Source:** `src/Kafka.AdvancedConsumer/Program.cs`

### Consumer Group Rebalancing

```mermaid
sequenceDiagram
    participant C1 as Consumer 1
    participant C2 as Consumer 2
    participant C3 as Consumer 3 (new)
    participant GC as Group Coordinator

    Note over C1,GC: Initial State: C1=[P0,P1,P2], C2=[]

    C2->>GC: JoinGroup
    GC->>C1: Revoke [P1, P2]
    GC->>C1: Assign [P0]
    GC->>C2: Assign [P1, P2]
    Note over C1,GC: After: C1=[P0], C2=[P1,P2]

    C3->>GC: JoinGroup
    GC->>C2: Revoke [P2]
    GC->>C1: Assign [P0] (no change)
    GC->>C2: Assign [P1]
    GC->>C3: Assign [P2]
    Note over C1,GC: After: C1=[P0], C2=[P1], C3=[P2]

    C3->>GC: LeaveGroup (crash/shutdown)
    GC->>C1: Assign [P0] (no change)
    GC->>C2: Assign [P1, P2]
    Note over C1,GC: After: C1=[P0], C2=[P1,P2]
```

### Subscribe vs Assign

```mermaid
graph TB
    subgraph "Subscribe (Dynamic)"
        S1[consumer.Subscribe topic]
        S2[Broker assigns partitions]
        S3[Rebalancing happens<br/>automatically]
        S4[Consumer Group required]
        S1 --> S2 --> S3 --> S4
    end

    subgraph "Assign (Manual)"
        A1["consumer.Assign(partitions)"]
        A2[You choose partitions]
        A3[No rebalancing]
        A4[No Consumer Group needed]
        A1 --> A2 --> A3 --> A4
    end

    style S4 fill:#3498db,stroke:#2980b9,color:#fff
    style A4 fill:#f39c12,stroke:#e67e22,color:#fff
```

### Seek / Time Travel (Kafka Superpower)

```mermaid
graph LR
    subgraph "Partition 0 Timeline"
        T1["9:00 AM<br/>Offset 0"] --> T2["9:15 AM<br/>Offset 50"]
        T2 --> T3["9:30 AM<br/>Offset 120"]
        T3 --> T4["9:45 AM<br/>Offset 200"]
        T4 --> T5["10:00 AM<br/>Offset 350"]
    end

    SK1[Seek to Offset 120] -.-> T3
    SK2[OffsetsForTimes 9:30AM] -.-> T3

    style T3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style SK1 fill:#3498db,stroke:#2980b9,color:#fff
    style SK2 fill:#2ecc71,stroke:#27ae60,color:#fff
```

> **This is impossible in Azure Service Bus!** Once a message is completed, it's gone.
> In Kafka, you can replay any message at any time within the retention period.

---

## 10. Topic & Partition Strategy

### How Many Partitions?

```mermaid
graph TB
    subgraph "Partition Count Decision"
        Q1{Expected<br/>throughput?}
        Q1 -->|"< 10 MB/s"| A1[3-6 partitions]
        Q1 -->|"10-100 MB/s"| A2[6-12 partitions]
        Q1 -->|"> 100 MB/s"| A3[12-30+ partitions]

        Q2{Need ordering<br/>per entity?}
        Q2 -->|Yes| B1[Partitions >= max<br/>concurrent consumers]
        Q2 -->|No| B2[Optimize for<br/>parallelism only]

        Q3{Consumer count?}
        Q3 -->|"Fixed (3 pods)"| C1[Partition count =<br/>multiple of 3]
        Q3 -->|"Scales 1-10"| C2[Set to max<br/>expected consumers]
    end

    style A1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style A2 fill:#f39c12,stroke:#e67e22,color:#fff
    style A3 fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Topic Naming Conventions

```mermaid
graph LR
    subgraph "Recommended Naming Pattern"
        direction TB
        N1["domain.entity.event<br/><br/>orders.order.created<br/>orders.order.shipped<br/>inventory.stock.updated<br/>payments.payment.processed"]
        N2["domain.entity.version<br/><br/>orders.order.v1<br/>orders.order.v2"]
        N3["Special topics<br/><br/>orders.order.retry<br/>orders.order.dlq<br/>orders.order.compact"]
    end

    style N1 fill:#3498db,stroke:#2980b9,color:#fff
    style N2 fill:#f39c12,stroke:#e67e22,color:#fff
    style N3 fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Partition Key Strategy

```mermaid
graph TB
    subgraph "Choose Your Key Wisely"
        K1["Key = CustomerId<br/>All orders for a customer<br/>in same partition<br/>= ORDERED per customer"]
        K2["Key = OrderId<br/>Each order in a<br/>random partition<br/>= ORDERED per order"]
        K3["Key = null<br/>Round-robin across<br/>all partitions<br/>= NO ordering guarantee"]
        K4["Key = Region<br/>All US orders together<br/>all EU orders together<br/>= ORDERED per region"]
    end

    K1 --> U1[Use when: Customer journey tracking]
    K2 --> U2[Use when: Order lifecycle events]
    K3 --> U3[Use when: Logs, metrics, heartbeats]
    K4 --> U4[Use when: Regional processing]

    style K1 fill:#3498db,stroke:#2980b9,color:#fff
    style K2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style K3 fill:#f39c12,stroke:#e67e22,color:#fff
    style K4 fill:#9b59b6,stroke:#8e44ad,color:#fff
```

### Hot Partition Problem

```mermaid
graph TB
    subgraph "Problem: Skewed Key Distribution"
        HK["Key = 'ACME-Corp'<br/>90% of all orders"]
        OK1["Key = 'SmallCo-1'<br/>5%"]
        OK2["Key = 'SmallCo-2'<br/>5%"]

        HK --> HP[Partition 0<br/>OVERLOADED]
        OK1 --> NP1[Partition 1<br/>mostly idle]
        OK2 --> NP2[Partition 2<br/>mostly idle]
    end

    subgraph "Solution: Composite Key"
        CK["Key = 'ACME-Corp-{shard}'<br/>Split across partitions"]
        CK --> SP0[Partition 0: ACME-Corp-0]
        CK --> SP1[Partition 1: ACME-Corp-1]
        CK --> SP2[Partition 2: ACME-Corp-2]
    end

    style HP fill:#e74c3c,stroke:#c0392b,color:#fff
    style SP0 fill:#2ecc71,stroke:#27ae60,color:#fff
    style SP1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style SP2 fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## 11. Recipe 5: Error Handling & Dead Letter Topics

> **Source:** `src/Kafka.ErrorHandling/Program.cs`

### Error Handling Flow

```mermaid
flowchart TB
    Start[Consume Message] --> Process[Process Message]

    Process -->|Success| Commit[Commit Offset]
    Commit --> Start

    Process -->|Transient Error| Retry{Retry Count<br/>< Max?}
    Retry -->|Yes| Backoff[Exponential Backoff<br/>100ms, 200ms, 400ms]
    Backoff --> Process
    Retry -->|No| DLQ[Send to DLQ Topic]
    DLQ --> Commit

    Process -->|Poison Message| DLQ

    subgraph "Dead Letter Topic"
        DLQ --> DLQ_MSG["Message + metadata:<br/>- Original topic/partition/offset<br/>- Error reason<br/>- Attempt count<br/>- Timestamp<br/>- Original headers"]
    end

    DLQ_MSG --> Review[Manual Review<br/>or Auto-Retry Job]

    style Start fill:#3498db,stroke:#2980b9,color:#fff
    style Commit fill:#2ecc71,stroke:#27ae60,color:#fff
    style DLQ fill:#e74c3c,stroke:#c0392b,color:#fff
    style Backoff fill:#f39c12,stroke:#e67e22,color:#fff
```

### Service Bus DLQ vs Kafka DLQ

```mermaid
graph LR
    subgraph "Service Bus (Built-in)"
        SBQ[Queue] -->|"MaxDeliveryCount=10<br/>Automatic"| SBDLQ[Dead Letter Queue<br/>Built into every<br/>queue/subscription]
    end

    subgraph "Kafka (You Build It)"
        KT[Source Topic] -->|"Your retry logic"| KRT[Retry Topic<br/>Optional intermediate]
        KRT -->|"Max retries exceeded"| KDLQ[DLQ Topic<br/>You create + manage]

        KT -->|"Poison message<br/>Skip retry"| KDLQ
    end

    style SBDLQ fill:#0078d4,stroke:#005a9e,color:#fff
    style KDLQ fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Retry Strategy

```mermaid
graph LR
    subgraph "Exponential Backoff"
        R1[Attempt 1<br/>100ms wait] --> R2[Attempt 2<br/>200ms wait]
        R2 --> R3[Attempt 3<br/>400ms wait]
        R3 --> DLQ[Send to DLQ]
    end

    style R1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style R2 fill:#f39c12,stroke:#e67e22,color:#fff
    style R3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style DLQ fill:#c0392b,stroke:#962d22,color:#fff
```

---

## 12. Recipe 6: Real-Time Streaming

> **Source:** `src/Kafka.Streaming/Program.cs`

### Consume-Transform-Produce Pattern

```mermaid
graph LR
    subgraph "Stage 1: Ingestion"
        API[REST API] --> RT[raw-orders<br/>topic]
    end

    subgraph "Stage 2: Enrichment"
        RT --> SP1[Stream Processor<br/>Enrich + Categorize]
        SP1 --> ET[enriched-orders<br/>topic]
        SP1 -->|"amount > $1000"| HV[high-value-orders<br/>topic]
    end

    subgraph "Stage 3: Analytics"
        ET --> WA[Windowed<br/>Aggregation]
        WA --> MT[metrics<br/>topic]
    end

    subgraph "Stage 4: Action"
        HV --> ALERT[Alert Service]
        MT --> DASH[Dashboard]
        ET --> DB[(Database)]
    end

    style RT fill:#3498db,stroke:#2980b9,color:#fff
    style ET fill:#2ecc71,stroke:#27ae60,color:#fff
    style HV fill:#e74c3c,stroke:#c0392b,color:#fff
    style MT fill:#f39c12,stroke:#e67e22,color:#fff
```

### Exactly-Once Stream Processing

```mermaid
sequenceDiagram
    participant SRC as Source Topic
    participant SP as Stream Processor
    participant TC as Transaction Coordinator
    participant DST as Destination Topic

    loop For each message
        SRC->>SP: Consume message
        SP->>TC: BeginTransaction()
        SP->>SP: Transform/Enrich
        SP->>DST: Produce enriched message
        SP->>TC: SendOffsetsToTransaction<br/>(consumer offset)
        SP->>TC: CommitTransaction()
        Note over SRC,DST: Consumer offset + produced message<br/>committed ATOMICALLY
    end

    Note over SRC,DST: If crash occurs mid-transaction:<br/>Transaction is aborted automatically.<br/>Consumer resumes from last committed offset.<br/>No data loss, no duplicates.
```

### Windowed Aggregation

```mermaid
graph TB
    subgraph "Tumbling Windows (Non-overlapping)"
        TW1["Window 1<br/>10:00:00 - 10:00:10<br/>5 events, $1,200"] --> TW2["Window 2<br/>10:00:10 - 10:00:20<br/>3 events, $800"]
        TW2 --> TW3["Window 3<br/>10:00:20 - 10:00:30<br/>7 events, $2,100"]
    end

    subgraph "Events"
        E1[Order $100 @10:00:02] --> TW1
        E2[Order $500 @10:00:05] --> TW1
        E3[Order $200 @10:00:12] --> TW2
        E4[Order $800 @10:00:25] --> TW3
    end

    style TW1 fill:#3498db,stroke:#2980b9,color:#fff
    style TW2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style TW3 fill:#f39c12,stroke:#e67e22,color:#fff
```

### Stream Join Pattern

```mermaid
graph TB
    subgraph "Topic: orders"
        O1["OrderId=O1<br/>CustomerId=C1<br/>Amount=$500"]
    end

    subgraph "Topic: customers (compacted)"
        C1["CustomerId=C1<br/>Name=Alice<br/>Tier=Gold<br/>Region=US"]
    end

    subgraph "Local State Store"
        Cache["Customer Cache<br/>(from compacted topic)"]
    end

    subgraph "Output: enriched-orders"
        E1["OrderId=O1<br/>Customer=Alice<br/>Tier=Gold<br/>Region=US<br/>Amount=$500"]
    end

    C1 -->|"Continuously update"| Cache
    O1 --> JOIN{Join}
    Cache --> JOIN
    JOIN --> E1

    style JOIN fill:#e74c3c,stroke:#c0392b,color:#fff
    style Cache fill:#f39c12,stroke:#e67e22,color:#fff
    style E1 fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## 13. Delivery Guarantees

### The Three Guarantees

```mermaid
graph TB
    subgraph "At-Most-Once (may lose messages)"
        AMO1[Send message] --> AMO2[Don't wait for ack]
        AMO2 --> AMO3["If broker fails:<br/>message is LOST"]
        AMO_CFG["Config:<br/>Acks = 0<br/>EnableAutoCommit = true"]
    end

    subgraph "At-Least-Once (may duplicate)"
        ALO1[Send message] --> ALO2[Wait for ack]
        ALO2 -->|"timeout/retry"| ALO3["If network blip:<br/>message sent TWICE"]
        ALO_CFG["Config:<br/>Acks = All<br/>EnableAutoCommit = false<br/>Manual Commit after process"]
    end

    subgraph "Exactly-Once (no loss, no duplicates)"
        EO1[Begin Transaction] --> EO2[Produce + Commit Offset]
        EO2 --> EO3[Commit Transaction]
        EO3 --> EO4["Atomic: all or nothing"]
        EO_CFG["Config:<br/>EnableIdempotence = true<br/>TransactionalId = unique-id<br/>IsolationLevel = ReadCommitted"]
    end

    style AMO3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style ALO3 fill:#f39c12,stroke:#e67e22,color:#fff
    style EO4 fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Which Guarantee to Choose?

| Scenario | Guarantee | Why |
|----------|-----------|-----|
| Logs, metrics | At-most-once | Losing a log line is acceptable |
| Order processing | At-least-once | Duplicate detection in DB (idempotent handler) |
| Financial transactions | Exactly-once | Cannot afford duplicates or losses |
| Event sourcing | At-least-once + idempotent consumer | Best balance of safety and performance |

---

## 14. Production Checklist

### Broker Configuration

```mermaid
graph TB
    subgraph "Production Settings"
        R[Replication Factor = 3<br/>Survive 2 broker failures]
        ISR[Min ISR = 2<br/>At least 2 replicas in sync]
        RET[Retention = 7 days<br/>or size-based 100GB]
        COMP[Cleanup Policy<br/>delete or compact]
        PART[Partitions = 3x consumers<br/>Allow scaling room]
    end

    R --> SAFE[Data Safety]
    ISR --> SAFE
    RET --> STORAGE[Storage Planning]
    COMP --> STORAGE
    PART --> SCALE[Scalability]

    style SAFE fill:#2ecc71,stroke:#27ae60,color:#fff
    style STORAGE fill:#3498db,stroke:#2980b9,color:#fff
    style SCALE fill:#f39c12,stroke:#e67e22,color:#fff
```

### Monitoring Key Metrics

| Metric | What It Tells You | Alert Threshold |
|--------|------------------|-----------------|
| Consumer Lag | How far behind consumers are | > 10,000 messages |
| Under-Replicated Partitions | Replication health | > 0 |
| Request Latency (p99) | Broker performance | > 100ms |
| ISR Shrink Rate | Broker instability | Any occurrence |
| Disk Usage | Storage capacity | > 80% |
| Active Controller Count | Cluster health | != 1 |

### End-to-End Architecture

```mermaid
graph TB
    subgraph "Producers"
        API[Web API]
        WRK[Background Worker]
        IOT[IoT Devices]
    end

    subgraph "Kafka Cluster"
        subgraph "Topics"
            T1[raw-events<br/>P=6, RF=3]
            T2[processed-events<br/>P=6, RF=3]
            T3[dead-letters<br/>P=1, RF=3]
        end
    end

    subgraph "Stream Processing"
        SP[Stream Processor<br/>Enrich + Filter + Route]
    end

    subgraph "Consumers"
        DB[(PostgreSQL)]
        ES[(Elasticsearch)]
        S3[(S3 Archive)]
        ALERT[Alert Service]
    end

    subgraph "Monitoring"
        KUI[Kafka UI :8080]
        PROM[Prometheus]
        GRAF[Grafana]
    end

    API --> T1
    WRK --> T1
    IOT --> T1

    T1 --> SP
    SP --> T2
    SP -->|errors| T3

    T2 --> DB
    T2 --> ES
    T2 --> S3
    T2 --> ALERT

    T1 --> KUI
    T2 --> KUI
    T1 --> PROM
    PROM --> GRAF

    style T1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style T2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style T3 fill:#f39c12,stroke:#e67e22,color:#fff
    style SP fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Learning Path

```mermaid
graph LR
    subgraph "Beginner"
        L1[1. Run Docker Compose] --> L2[2. Basic Producer]
        L2 --> L3[3. Basic Consumer]
        L3 --> L4[4. Kafka UI]
    end

    subgraph "Intermediate"
        L4 --> L5[5. Partitioning]
        L5 --> L6[6. Consumer Groups]
        L6 --> L7[7. Error Handling]
        L7 --> L8[8. JSON Serialization]
    end

    subgraph "Advanced"
        L8 --> L9[9. Transactions]
        L9 --> L10[10. Stream Processing]
        L10 --> L11[11. Exactly-Once]
        L11 --> L12[12. Production Tuning]
    end

    style L1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style L4 fill:#2ecc71,stroke:#27ae60,color:#fff
    style L5 fill:#f39c12,stroke:#e67e22,color:#fff
    style L8 fill:#f39c12,stroke:#e67e22,color:#fff
    style L9 fill:#e74c3c,stroke:#c0392b,color:#fff
    style L12 fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Quick Reference

### Common Kafka CLI Commands

```bash
# Topic management
kafka-topics.sh --bootstrap-server localhost:9092 --create --topic my-topic --partitions 3 --replication-factor 3
kafka-topics.sh --bootstrap-server localhost:9092 --list
kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic my-topic
kafka-topics.sh --bootstrap-server localhost:9092 --delete --topic my-topic

# Console producer/consumer (for testing)
kafka-console-producer.sh --bootstrap-server localhost:9092 --topic my-topic
kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic my-topic --from-beginning

# Consumer group management
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group my-group

# Check consumer lag
kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group my-group
```

### .NET Confluent.Kafka Cheat Sheet

```csharp
// Producer
var producer = new ProducerBuilder<string, string>(config).Build();
await producer.ProduceAsync("topic", new Message<string, string> { Key = "k", Value = "v" });
producer.Flush(TimeSpan.FromSeconds(10));

// Consumer
var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe("topic");
var result = consumer.Consume(TimeSpan.FromSeconds(1));
consumer.Commit(result);
consumer.Close();

// Admin
var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = "localhost:9092" }).Build();
await admin.CreateTopicsAsync(new[] { new TopicSpecification { Name = "topic", NumPartitions = 3, ReplicationFactor = 3 } });
```
