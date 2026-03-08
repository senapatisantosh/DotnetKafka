# 02 — KRaft Mode Deep Dive

## The Problem: ZooKeeper

Before KRaft, Kafka depended on Apache ZooKeeper for metadata management. This created operational complexity.

```mermaid
graph TB
    subgraph "ZooKeeper Mode (Legacy)"
        subgraph "ZooKeeper Ensemble (3 nodes)"
            ZK1[ZK Node 1]
            ZK2[ZK Node 2]
            ZK3[ZK Node 3]
            ZK1 <--> ZK2
            ZK2 <--> ZK3
            ZK1 <--> ZK3
        end

        subgraph "Kafka Cluster (3 brokers)"
            KB1[Broker 1]
            KB2[Broker 2]
            KB3[Broker 3]
        end

        ZK1 --> KB1
        ZK2 --> KB2
        ZK3 --> KB3

        STORE["ZooKeeper Stores:<br/>- Broker registrations<br/>- Topic configs<br/>- Partition assignments<br/>- Controller election<br/>- ACLs<br/>- Consumer offsets (old clients)"]
    end

    PROBLEM["Problems:<br/>1. Two separate systems to operate<br/>2. Two different security configs<br/>3. ZK becomes bottleneck at scale<br/>4. Slow controller failover (minutes)<br/>5. Partition limit ~200K"]

    style ZK1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style ZK2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style ZK3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style PROBLEM fill:#f39c12,stroke:#e67e22,color:#000
```

---

## The Solution: KRaft

KRaft (Kafka Raft) moves metadata management **inside Kafka itself** using the Raft consensus protocol.

```mermaid
graph TB
    subgraph "KRaft Mode (Modern)"
        subgraph "Kafka Cluster"
            KC1["Broker 1<br/>+ Controller<br/>LEADER"]
            KC2["Broker 2<br/>+ Controller<br/>FOLLOWER"]
            KC3["Broker 3<br/>+ Controller<br/>FOLLOWER"]

            KC1 <-->|"Raft Protocol<br/>(metadata replication)"| KC2
            KC2 <-->|"Raft Protocol"| KC3
            KC1 <-->|"Raft Protocol"| KC3
        end

        META["Controller Quorum Stores:<br/>- Broker registrations<br/>- Topic configs<br/>- Partition assignments<br/>- Feature flags<br/>All in an internal __cluster_metadata topic"]
    end

    BENEFIT["Benefits:<br/>1. Single system to operate<br/>2. One security config<br/>3. Millisecond controller failover<br/>4. Partition limit: millions<br/>5. Simpler deployment"]

    style KC1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style KC2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style KC3 fill:#2ecc71,stroke:#27ae60,color:#fff
    style BENEFIT fill:#3498db,stroke:#2980b9,color:#fff
```

---

## How KRaft Consensus Works

```mermaid
sequenceDiagram
    participant C1 as Controller 1 (Leader)
    participant C2 as Controller 2 (Follower)
    participant C3 as Controller 3 (Follower)
    participant ML as Metadata Log

    Note over C1,C3: Normal Operation

    C1->>ML: Write metadata change<br/>(e.g., new topic created)
    C1->>C2: Replicate log entry
    C1->>C3: Replicate log entry
    C2-->>C1: Ack
    C3-->>C1: Ack
    Note over C1: Majority (2/3) acked<br/>Entry committed

    Note over C1,C3: Leader Failure

    Note over C1: Controller 1 CRASHES
    C2->>C3: Start election (higher epoch)
    C3-->>C2: Vote for C2
    Note over C2: C2 becomes new leader<br/>(has all committed entries)
    C2->>C3: Replicate any missing entries
```

### Raft vs ZooKeeper Comparison

| Aspect | ZooKeeper (ZAB) | KRaft (Raft) |
|--------|----------------|--------------|
| Leader election | Separate system | Built into Kafka |
| Metadata storage | ZK znodes | Internal `__cluster_metadata` topic |
| Failover time | 10-30 seconds | < 1 second |
| Max partitions | ~200,000 | Millions |
| Protocol | ZAB (ZooKeeper Atomic Broadcast) | Raft consensus |
| Operational burden | High (two systems) | Low (one system) |

---

## KRaft Node Roles

```mermaid
graph TB
    subgraph "Role: controller"
        CTRL["Responsibilities:<br/>- Metadata management<br/>- Leader election<br/>- Config changes<br/>- Partition assignment<br/><br/>Does NOT store data!"]
    end

    subgraph "Role: broker"
        BRKR["Responsibilities:<br/>- Store partition data<br/>- Serve produce requests<br/>- Serve fetch requests<br/>- Replication<br/><br/>Does NOT manage metadata!"]
    end

    subgraph "Role: broker,controller (Combined)"
        BOTH["Does both:<br/>- All broker duties<br/>- All controller duties<br/><br/>Good for: dev, small clusters<br/>Max recommended: 3-5 nodes"]
    end

    style CTRL fill:#f39c12,stroke:#e67e22,color:#fff
    style BRKR fill:#3498db,stroke:#2980b9,color:#fff
    style BOTH fill:#2ecc71,stroke:#27ae60,color:#fff
```

### When to Use Combined vs Separated

```mermaid
graph TB
    Q{Cluster size?}

    Q -->|"1-5 nodes<br/>(dev/small)"| COMBINED["Combined Mode<br/>KAFKA_PROCESS_ROLES=broker,controller<br/><br/>All nodes do everything<br/>Simpler to operate"]

    Q -->|"6+ nodes<br/>(production)"| SEPARATED["Separated Mode<br/><br/>3 dedicated controllers<br/>N dedicated brokers<br/><br/>Controllers: lightweight VMs<br/>Brokers: storage-optimized VMs"]

    COMBINED --> EX1["Example: 3-node cluster<br/>Node 1: broker,controller<br/>Node 2: broker,controller<br/>Node 3: broker,controller"]

    SEPARATED --> EX2["Example: 9-node cluster<br/>Node 1-3: controller only<br/>Node 4-9: broker only"]

    style COMBINED fill:#2ecc71,stroke:#27ae60,color:#fff
    style SEPARATED fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Controller Quorum Voters

```mermaid
sequenceDiagram
    participant V1 as Voter 1 (Leader)
    participant V2 as Voter 2
    participant V3 as Voter 3

    Note over V1,V3: KAFKA_CONTROLLER_QUORUM_VOTERS=<br/>1@kafka-1:29093,2@kafka-2:29093,3@kafka-3:29093

    Note over V1,V3: Cluster Startup

    V1->>V2: Request vote (epoch 1)
    V1->>V3: Request vote (epoch 1)
    V2-->>V1: Grant vote
    V3-->>V1: Grant vote
    Note over V1: V1 elected leader<br/>(majority: 2 out of 3 votes)

    Note over V1,V3: Metadata Update (create topic)

    V1->>V1: Append to local log
    V1->>V2: Replicate entry
    V1->>V3: Replicate entry
    V2-->>V1: Ack
    Note over V1: Committed (majority acked)
    V3-->>V1: Ack (late, already committed)

    Note over V1,V3: V1 Crashes

    V2->>V3: Request vote (epoch 2)
    V3-->>V2: Grant vote
    Note over V2: V2 elected leader
    V2->>V3: Resume replication
```

---

## Metadata Topic: `__cluster_metadata`

```mermaid
graph LR
    subgraph "__cluster_metadata Topic"
        R1["Record 1<br/>RegisterBroker<br/>broker.id=1"]
        R2["Record 2<br/>RegisterBroker<br/>broker.id=2"]
        R3["Record 3<br/>TopicRecord<br/>name=orders"]
        R4["Record 4<br/>PartitionRecord<br/>topic=orders P=0<br/>leader=1 replicas=[1,2,3]"]
        R5["Record 5<br/>PartitionRecord<br/>topic=orders P=1<br/>leader=2 replicas=[1,2,3]"]
        R6["Record 6<br/>ConfigRecord<br/>retention.ms=604800000"]

        R1 --> R2 --> R3 --> R4 --> R5 --> R6
    end

    CTRL["Active Controller<br/>writes to this topic"]
    BROKERS["All Brokers<br/>read this topic<br/>to stay in sync"]

    CTRL --> R6
    R1 --> BROKERS

    style CTRL fill:#f39c12,stroke:#e67e22,color:#fff
    style BROKERS fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Docker Configuration Explained

```mermaid
graph TB
    subgraph "Listener Configuration"
        L1["PLAINTEXT://0.0.0.0:29092<br/>Inter-broker communication<br/>(internal Docker network)"]
        L2["CONTROLLER://0.0.0.0:29093<br/>Raft protocol communication<br/>(controller quorum only)"]
        L3["EXTERNAL://0.0.0.0:9092<br/>Client connections<br/>(your .NET app connects here)"]
    end

    subgraph "Advertised Listeners"
        A1["PLAINTEXT://kafka-1:29092<br/>Other brokers connect<br/>using Docker DNS"]
        A2["EXTERNAL://localhost:9092<br/>Your .NET app connects<br/>using host port mapping"]
    end

    L1 --> A1
    L3 --> A2

    APP[".NET App<br/>localhost:9092"] --> L3
    BROKER["Other Brokers<br/>kafka-1:29092"] --> L1
    CTRL_NODE["Controllers<br/>kafka-1:29093"] --> L2

    style L1 fill:#3498db,stroke:#2980b9,color:#fff
    style L2 fill:#f39c12,stroke:#e67e22,color:#fff
    style L3 fill:#2ecc71,stroke:#27ae60,color:#fff
    style APP fill:#9b59b6,stroke:#8e44ad,color:#fff
```

### Port Mapping

```mermaid
graph LR
    subgraph "Host Machine"
        HP1["localhost:9092"] --> DP1["kafka-1:9092"]
        HP2["localhost:9093"] --> DP2["kafka-2:9092"]
        HP3["localhost:9094"] --> DP3["kafka-3:9092"]
        HP4["localhost:8080"] --> DP4["kafka-ui:8080"]
    end

    subgraph "Docker Network"
        DP1
        DP2
        DP3
        DP4
    end

    style HP1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style HP2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style HP3 fill:#2ecc71,stroke:#27ae60,color:#fff
    style HP4 fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Cluster Startup Sequence

```mermaid
sequenceDiagram
    participant D as Docker Compose
    participant K1 as Kafka-1
    participant K2 as Kafka-2
    participant K3 as Kafka-3

    D->>K1: Start container
    D->>K2: Start container
    D->>K3: Start container

    Note over K1,K3: Phase 1: Format storage

    K1->>K1: Format log dirs with CLUSTER_ID
    K2->>K2: Format log dirs with CLUSTER_ID
    K3->>K3: Format log dirs with CLUSTER_ID

    Note over K1,K3: Phase 2: Controller election

    K1->>K2: RequestVote(epoch=1)
    K1->>K3: RequestVote(epoch=1)
    K2-->>K1: VoteGranted
    K3-->>K1: VoteGranted
    Note over K1: K1 elected active controller

    Note over K1,K3: Phase 3: Broker registration

    K1->>K1: Register as broker (BrokerRegistration)
    K2->>K1: Register as broker
    K3->>K1: Register as broker
    K1->>K1: All brokers registered

    Note over K1,K3: Phase 4: Ready for clients

    K1->>K1: Accept client connections
    K2->>K2: Accept client connections
    K3->>K3: Accept client connections
```

---

## Migration from ZooKeeper to KRaft

```mermaid
flowchart TB
    START[Existing ZooKeeper Cluster<br/>Kafka 3.x] --> STEP1

    STEP1["Step 1: Upgrade Kafka<br/>to 3.6+ (bridge release)"]
    STEP1 --> STEP2

    STEP2["Step 2: Deploy KRaft controllers<br/>(separate nodes, read-only)"]
    STEP2 --> STEP3

    STEP3["Step 3: Migrate metadata<br/>kafka-metadata.sh --migrate"]
    STEP3 --> STEP4

    STEP4["Step 4: Switch brokers<br/>to KRaft mode"]
    STEP4 --> STEP5

    STEP5["Step 5: Decommission<br/>ZooKeeper ensemble"]
    STEP5 --> DONE

    DONE[Pure KRaft Cluster]

    style START fill:#e74c3c,stroke:#c0392b,color:#fff
    style DONE fill:#2ecc71,stroke:#27ae60,color:#fff
    style STEP3 fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## KRaft Configuration Reference

| Setting | Description | Example |
|---------|-------------|---------|
| `KAFKA_PROCESS_ROLES` | Node role(s) | `broker,controller` |
| `KAFKA_NODE_ID` | Unique node identifier | `1` |
| `KAFKA_CONTROLLER_QUORUM_VOTERS` | All controller-eligible nodes | `1@host1:9093,2@host2:9093` |
| `KAFKA_CONTROLLER_LISTENER_NAMES` | Listener for Raft protocol | `CONTROLLER` |
| `CLUSTER_ID` | Cluster identifier (same on all nodes) | `MkU3OEVBNTcwNTJENDM2Qg` |

### Generate a New Cluster ID

```bash
# Generate a random cluster ID
kafka-storage.sh random-uuid
# Output: MkU3OEVBNTcwNTJENDM2Qg

# Format storage directories
kafka-storage.sh format -t MkU3OEVBNTcwNTJENDM2Qg -c /etc/kafka/server.properties
```

---

## .NET Code: Verifying KRaft Cluster

```csharp
using Confluent.Kafka;
using Confluent.Kafka.Admin;

var adminConfig = new AdminClientConfig
{
    BootstrapServers = "localhost:9092"
};

using var admin = new AdminClientBuilder(adminConfig).Build();

// Get cluster metadata
var metadata = admin.GetMetadata(TimeSpan.FromSeconds(10));
Console.WriteLine($"Cluster ID: {metadata.ClusterId}");
Console.WriteLine($"Brokers: {metadata.Brokers.Count}");

foreach (var broker in metadata.Brokers)
{
    Console.WriteLine($"  Broker {broker.BrokerId}: {broker.Host}:{broker.Port}");
}

Console.WriteLine($"Topics: {metadata.Topics.Count}");
foreach (var topic in metadata.Topics)
{
    Console.WriteLine($"  {topic.Topic}: {topic.Partitions.Count} partitions");
    foreach (var partition in topic.Partitions)
    {
        Console.WriteLine(
            $"    P{partition.PartitionId}: " +
            $"Leader={partition.Leader}, " +
            $"Replicas=[{string.Join(",", partition.Replicas)}], " +
            $"ISR=[{string.Join(",", partition.InSyncReplicas)}]");
    }
}
```
