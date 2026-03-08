# 11 — Step-by-Step Setup Guide

> Follow this recipe from zero to a running Kafka + .NET application.

---

## Step 0: Prerequisites Checklist

```mermaid
flowchart TB
    START["Step 0: Verify Prerequisites"] --> C1{"Docker Desktop<br/>installed?"}
    C1 -->|"No"| I1["Install Docker Desktop<br/>docker.com/products/docker-desktop"]
    C1 -->|"Yes"| C2{".NET 8 SDK<br/>installed?"}
    I1 --> C2

    C2 -->|"No"| I2["Install .NET 8<br/>dotnet.microsoft.com/download"]
    C2 -->|"Yes"| C3{"IDE<br/>ready?"}
    I2 --> C3

    C3 -->|"No"| I3["VS Code + C# Dev Kit<br/>or Visual Studio 2022<br/>or JetBrains Rider"]
    C3 -->|"Yes"| READY["Ready!"]
    I3 --> READY

    style START fill:#3498db,stroke:#2980b9,color:#fff
    style READY fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Verify Commands

```bash
docker --version        # Docker 24+ expected
docker compose version  # Docker Compose V2
dotnet --version        # 8.0.x expected
```

---

## Step 1: Clone and Explore the Project

```mermaid
sequenceDiagram
    participant You as You
    participant Git as Git
    participant FS as File System

    You->>Git: git clone <repo-url>
    Git-->>FS: Create project structure

    You->>FS: Explore structure
    Note over FS: DotnetKafka/<br/>├── docker-compose.yml<br/>├── DotnetKafka.sln<br/>├── README.md<br/>├── docs/<br/>│   ├── 01-kafka-fundamentals.md<br/>│   ├── ... (10 concept docs)<br/>└── src/<br/>    ├── Kafka.BasicProducer/<br/>    ├── Kafka.BasicConsumer/<br/>    ├── Kafka.AdvancedProducer/<br/>    ├── Kafka.AdvancedConsumer/<br/>    ├── Kafka.ErrorHandling/<br/>    └── Kafka.Streaming/
```

```bash
git clone <repo-url>
cd DotnetKafka
dotnet restore
```

---

## Step 2: Start Kafka Cluster (KRaft Mode)

```mermaid
sequenceDiagram
    participant You as You (Terminal)
    participant DC as Docker Compose
    participant K1 as kafka-1
    participant K2 as kafka-2
    participant K3 as kafka-3
    participant UI as kafka-ui

    You->>DC: docker compose up -d
    DC->>K1: Start broker 1 (port 9092)
    DC->>K2: Start broker 2 (port 9093)
    DC->>K3: Start broker 3 (port 9094)
    DC->>UI: Start Kafka UI (port 8080)

    Note over K1,K3: KRaft election begins...
    K1->>K2: RequestVote
    K1->>K3: RequestVote
    K2-->>K1: VoteGranted
    K3-->>K1: VoteGranted
    Note over K1: Elected Controller Leader

    K2->>K1: RegisterBroker
    K3->>K1: RegisterBroker
    Note over K1,K3: Cluster READY

    You->>UI: Open http://localhost:8080
    UI-->>You: Kafka dashboard
```

### Commands

```bash
# Start the 3-broker KRaft cluster
docker compose up -d

# Verify all 4 containers are running
docker compose ps

# Watch logs (wait for "started" message)
docker compose logs -f kafka-1 | head -50

# Verify cluster is healthy
docker exec kafka-1 kafka-broker-api-versions.sh --bootstrap-server localhost:29092
```

### What's Running Now

```mermaid
graph LR
    subgraph "Your Machine"
        subgraph "Docker Network"
            K1["kafka-1<br/>Broker + Controller<br/>Internal: 29092<br/>External: 9092"]
            K2["kafka-2<br/>Broker + Controller<br/>Internal: 29092<br/>External: 9093"]
            K3["kafka-3<br/>Broker + Controller<br/>Internal: 29092<br/>External: 9094"]
            UI["kafka-ui<br/>Web Dashboard<br/>Port: 8080"]

            K1 <-->|"Raft + Replication"| K2
            K2 <-->|"Raft + Replication"| K3
            K1 <-->|"Raft + Replication"| K3
        end

        APP[".NET App<br/>connects to<br/>localhost:9092"]
        BROWSER["Browser<br/>localhost:8080"]
    end

    APP --> K1
    BROWSER --> UI

    style K1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style K2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style K3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style UI fill:#3498db,stroke:#2980b9,color:#fff
    style APP fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Step 3: Create Topics

```mermaid
sequenceDiagram
    participant You as You (Terminal)
    participant K1 as kafka-1 (Controller)
    participant K2 as kafka-2
    participant K3 as kafka-3

    You->>K1: Create topic "orders" (3 partitions, RF=3)

    K1->>K1: Assign partition leaders:<br/>P0→Broker1, P1→Broker2, P2→Broker3

    K1->>K2: Replicate P0 (follower)
    K1->>K3: Replicate P0 (follower)
    K2->>K1: Replicate P1 (follower)
    K2->>K3: Replicate P1 (follower)
    K3->>K1: Replicate P2 (follower)
    K3->>K2: Replicate P2 (follower)

    K1-->>You: Topic created!

    You->>K1: Describe topic
    K1-->>You: orders: 3 partitions, RF=3<br/>P0: leader=1, replicas=[1,2,3], ISR=[1,2,3]<br/>P1: leader=2, replicas=[1,2,3], ISR=[1,2,3]<br/>P2: leader=3, replicas=[1,2,3], ISR=[1,2,3]
```

### Commands

```bash
# Create main topic
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server localhost:29092 \
  --create --topic orders \
  --partitions 3 \
  --replication-factor 3

# Create retry and DLQ topics
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server localhost:29092 \
  --create --topic orders.retry \
  --partitions 3 \
  --replication-factor 3

docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server localhost:29092 \
  --create --topic orders.dlq \
  --partitions 1 \
  --replication-factor 3

# Create streaming topics
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server localhost:29092 \
  --create --topic raw-orders \
  --partitions 3 \
  --replication-factor 3

docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server localhost:29092 \
  --create --topic enriched-orders \
  --partitions 3 \
  --replication-factor 3

docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server localhost:29092 \
  --create --topic high-value-orders \
  --partitions 3 \
  --replication-factor 3

# Verify all topics
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server localhost:29092 --list

# Inspect a topic
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server localhost:29092 \
  --describe --topic orders
```

### Topic Layout After Creation

```mermaid
graph TB
    subgraph "Kafka Cluster — Topic Map"
        subgraph "Broker 1"
            B1_O0["orders P0 LEADER"]
            B1_O1["orders P1 follower"]
            B1_O2["orders P2 follower"]
            B1_R0["orders.retry P0 LEADER"]
        end
        subgraph "Broker 2"
            B2_O0["orders P0 follower"]
            B2_O1["orders P1 LEADER"]
            B2_O2["orders P2 follower"]
            B2_R1["orders.retry P1 LEADER"]
        end
        subgraph "Broker 3"
            B3_O0["orders P0 follower"]
            B3_O1["orders P1 follower"]
            B3_O2["orders P2 LEADER"]
            B3_R2["orders.retry P2 LEADER"]
        end
    end

    style B1_O0 fill:#2ecc71,stroke:#27ae60,color:#fff
    style B2_O1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style B3_O2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style B1_R0 fill:#3498db,stroke:#2980b9,color:#fff
    style B2_R1 fill:#3498db,stroke:#2980b9,color:#fff
    style B3_R2 fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Step 4: Run the Basic Producer

```mermaid
sequenceDiagram
    participant T as Terminal 1
    participant PROD as Kafka.BasicProducer
    participant K as Kafka Cluster

    T->>PROD: dotnet run
    PROD->>PROD: Build ProducerConfig<br/>BootstrapServers=localhost:9092<br/>Acks=All, Idempotence=true

    loop 10 messages
        PROD->>PROD: Create Message<br/>Key="order-{i}", Value=JSON
        PROD->>K: ProduceAsync("orders", msg)
        K-->>PROD: DeliveryResult<br/>(partition=1, offset=3)
        PROD->>T: Print: Delivered to orders [1] @3
    end

    PROD->>K: Flush()
    PROD->>T: All messages delivered!
```

### Command

```bash
# Terminal 1: Run the producer
dotnet run --project src/Kafka.BasicProducer
```

### Expected Output

```
=== Kafka Basic Producer ===
Sending 10 order messages to topic 'orders'...

[1/10] Delivered to: orders [1] @0
  Key: order-1, Value: {"orderId":"order-1","customerId":"customer-3",...}
[2/10] Delivered to: orders [0] @0
  Key: order-2, Value: {"orderId":"order-2","customerId":"customer-1",...}
...
[10/10] Delivered to: orders [2] @3

All messages delivered successfully!
```

---

## Step 5: Run the Basic Consumer

```mermaid
sequenceDiagram
    participant T as Terminal 2
    participant CON as Kafka.BasicConsumer
    participant GC as Group Coordinator
    participant K as Kafka Cluster

    T->>CON: dotnet run
    CON->>GC: Subscribe("orders")<br/>GroupId="order-processing-group"
    GC->>CON: Assign partitions [P0, P1, P2]
    Note over CON: PartitionsAssigned handler fires

    loop Consume loop
        CON->>K: Consume(1000ms timeout)
        K-->>CON: Message(key, value, partition, offset)
        CON->>T: Print message details
        CON->>GC: Commit(offset)
    end

    T->>CON: Ctrl+C
    CON->>GC: LeaveGroup
    Note over GC: Rebalance triggered
```

### Command

```bash
# Terminal 2: Run the consumer
dotnet run --project src/Kafka.BasicConsumer
```

### Expected Output

```
=== Kafka Basic Consumer ===
Listening to topic: orders
Consumer group: order-processing-group
Press Ctrl+C to stop...

Partitions assigned: [orders [0], orders [1], orders [2]]

Received: Key=order-2, Partition=0, Offset=0
  Value: {"orderId":"order-2","customerId":"customer-1",...}
  -> Committed offset 0

Received: Key=order-1, Partition=1, Offset=0
  Value: {"orderId":"order-1","customerId":"customer-3",...}
  -> Committed offset 0
...
```

---

## Step 6: Observe in Kafka UI

```mermaid
graph TB
    subgraph "Kafka UI — http://localhost:8080"
        NAV["Navigation"]
        NAV --> TOPICS["Topics Page<br/>─────────────<br/>See all topics<br/>Partition count<br/>Message count<br/>Size on disk"]
        NAV --> CONSUMERS["Consumer Groups<br/>─────────────<br/>Group: order-processing-group<br/>Members: 1<br/>Lag: 0<br/>Partitions assigned"]
        NAV --> MESSAGES["Topic Messages<br/>─────────────<br/>Browse messages<br/>Filter by key/value<br/>See headers<br/>Jump to offset"]
        NAV --> BROKERS["Brokers<br/>─────────────<br/>3 brokers online<br/>Disk usage<br/>Partition distribution"]
    end

    style TOPICS fill:#3498db,stroke:#2980b9,color:#fff
    style CONSUMERS fill:#2ecc71,stroke:#27ae60,color:#fff
    style MESSAGES fill:#f39c12,stroke:#e67e22,color:#fff
    style BROKERS fill:#e74c3c,stroke:#c0392b,color:#fff
```

Open your browser to `http://localhost:8080` and explore:

1. **Topics** — Click `orders` to see partitions, messages, and settings
2. **Consumer Groups** — See `order-processing-group`, lag, and assigned partitions
3. **Messages** — Browse individual messages, inspect keys, values, and headers

---

## Step 7: Run Advanced Examples

```mermaid
graph TB
    subgraph "Running Order"
        S1["Step 7a: Advanced Producer<br/>Partitioning, Transactions, JSON"] --> S2["Step 7b: Advanced Consumer<br/>Seeking, Batch, Multi-Topic"]
        S2 --> S3["Step 7c: Error Handling<br/>Retry, DLQ, Circuit Breaker"]
        S3 --> S4["Step 7d: Streaming<br/>Transform, Window, Join"]
    end

    style S1 fill:#3498db,stroke:#2980b9,color:#fff
    style S2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style S3 fill:#f39c12,stroke:#e67e22,color:#fff
    style S4 fill:#e74c3c,stroke:#c0392b,color:#fff
```

```bash
# Terminal 1: Advanced producer (partitioning strategies, transactions)
dotnet run --project src/Kafka.AdvancedProducer

# Terminal 2: Advanced consumer (seek, batch, multi-topic)
dotnet run --project src/Kafka.AdvancedConsumer

# Terminal 1: Error handling (retry, DLQ, poison messages)
dotnet run --project src/Kafka.ErrorHandling

# Terminal 1: Streaming pipeline (consume-transform-produce)
dotnet run --project src/Kafka.Streaming
```

---

## Step 8: Experiment — Multiple Consumers

```mermaid
sequenceDiagram
    participant T1 as Terminal 1
    participant T2 as Terminal 2
    participant GC as Group Coordinator

    T1->>GC: Consumer 1 joins "order-group"
    GC->>T1: Assigned: P0, P1, P2
    Note over T1: Consuming ALL 3 partitions

    T2->>GC: Consumer 2 joins "order-group"
    GC->>T1: Rebalance! Revoke P1, P2
    GC->>T1: Assigned: P0
    GC->>T2: Assigned: P1, P2
    Note over T1,T2: Load balanced!

    Note over T2: Stop Consumer 2 (Ctrl+C)
    T2->>GC: LeaveGroup
    GC->>T1: Rebalance! Assigned: P0, P1, P2
    Note over T1: Back to consuming ALL
```

### Try It

```bash
# Terminal 1: First consumer
dotnet run --project src/Kafka.BasicConsumer

# Terminal 2: Second consumer (same group)
dotnet run --project src/Kafka.BasicConsumer

# Terminal 3: Send messages and watch them distribute
dotnet run --project src/Kafka.BasicProducer

# Stop Terminal 2 (Ctrl+C) — watch Terminal 1 pick up all partitions
```

---

## Step 9: Inspect with CLI Tools

```mermaid
graph LR
    subgraph "Useful Inspection Commands"
        CMD1["List topics<br/>kafka-topics.sh --list"]
        CMD2["Describe topic<br/>kafka-topics.sh --describe"]
        CMD3["Consumer groups<br/>kafka-consumer-groups.sh --describe"]
        CMD4["Console consumer<br/>kafka-console-consumer.sh"]
        CMD5["Console producer<br/>kafka-console-producer.sh"]
    end

    style CMD1 fill:#3498db,stroke:#2980b9,color:#fff
    style CMD2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style CMD3 fill:#f39c12,stroke:#e67e22,color:#fff
    style CMD4 fill:#9b59b6,stroke:#8e44ad,color:#fff
```

```bash
# Check consumer lag
docker exec kafka-1 kafka-consumer-groups.sh \
  --bootstrap-server localhost:29092 \
  --describe --group order-processing-group

# Consume from CLI (quick test)
docker exec kafka-1 kafka-console-consumer.sh \
  --bootstrap-server localhost:29092 \
  --topic orders --from-beginning --max-messages 5

# Produce from CLI (quick test)
docker exec -it kafka-1 kafka-console-producer.sh \
  --bootstrap-server localhost:29092 \
  --topic orders --property "key.separator=:" --property "parse.key=true"
# Type: mykey:myvalue (then Enter)

# Check topic config
docker exec kafka-1 kafka-configs.sh \
  --bootstrap-server localhost:29092 \
  --entity-type topics --entity-name orders --describe
```

---

## Step 10: Clean Up

```mermaid
flowchart LR
    STOP["docker compose down"] --> CLEAN{"Keep data?"}
    CLEAN -->|"Yes"| DONE["Volumes preserved<br/>Restart with docker compose up -d"]
    CLEAN -->|"No"| PURGE["docker compose down -v<br/>Removes all Kafka data"]
    PURGE --> FRESH["Fresh start next time"]

    style STOP fill:#f39c12,stroke:#e67e22,color:#fff
    style PURGE fill:#e74c3c,stroke:#c0392b,color:#fff
    style FRESH fill:#2ecc71,stroke:#27ae60,color:#fff
```

```bash
# Stop containers (keep data)
docker compose down

# Stop and delete all data (fresh start)
docker compose down -v
```

---

## Complete Setup Flow Summary

```mermaid
flowchart TB
    S0["Step 0<br/>Install Prerequisites<br/>Docker, .NET 8, IDE"] --> S1["Step 1<br/>Clone Repository<br/>dotnet restore"]
    S1 --> S2["Step 2<br/>Start Kafka Cluster<br/>docker compose up -d"]
    S2 --> S3["Step 3<br/>Create Topics<br/>kafka-topics.sh --create"]
    S3 --> S4["Step 4<br/>Run Producer<br/>dotnet run BasicProducer"]
    S4 --> S5["Step 5<br/>Run Consumer<br/>dotnet run BasicConsumer"]
    S5 --> S6["Step 6<br/>Explore Kafka UI<br/>localhost:8080"]
    S6 --> S7["Step 7<br/>Advanced Examples<br/>Transactions, Streaming"]
    S7 --> S8["Step 8<br/>Multi-Consumer Test<br/>Rebalancing demo"]
    S8 --> S9["Step 9<br/>CLI Inspection<br/>kafka-consumer-groups.sh"]
    S9 --> S10["Step 10<br/>Clean Up<br/>docker compose down"]

    style S0 fill:#95a5a6,stroke:#7f8c8d,color:#fff
    style S2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style S3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style S4 fill:#3498db,stroke:#2980b9,color:#fff
    style S5 fill:#3498db,stroke:#2980b9,color:#fff
    style S6 fill:#f39c12,stroke:#e67e22,color:#fff
    style S7 fill:#9b59b6,stroke:#8e44ad,color:#fff
    style S8 fill:#9b59b6,stroke:#8e44ad,color:#fff
```
