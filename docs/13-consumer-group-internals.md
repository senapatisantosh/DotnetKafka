# 13 — Consumer Group Internals

> Everything that happens beneath `consumer.Subscribe()` and `consumer.Consume()`.

---

## Consumer Group Lifecycle — Complete View

```mermaid
stateDiagram-v2
    [*] --> FindingCoordinator: consumer.Subscribe()

    FindingCoordinator --> Joining: Coordinator found

    Joining --> AwaitingSync: JoinGroupResponse received
    AwaitingSync --> Stable: SyncGroupResponse received<br/>(partitions assigned)

    Stable --> Stable: Heartbeat OK + Consume()
    Stable --> PreparingRebalance: Rebalance needed<br/>(new member, member left,<br/>topic partition change)

    PreparingRebalance --> Joining: onPartitionsRevoked() done

    Stable --> Dead: consumer.Close()
    Stable --> Dead: Session timeout<br/>(no heartbeat)
    Stable --> Dead: MaxPollInterval exceeded

    Dead --> [*]
```

---

## The Group Coordinator

```mermaid
graph TB
    subgraph "How Coordinator is Chosen"
        GID["GroupId = 'order-group'"]
        HASH["hash('order-group') % 50<br/>= partition 17 of __consumer_offsets"]
        LEADER["Leader of __consumer_offsets P17<br/>= Broker 2"]
        COORD["Broker 2 is the Group Coordinator<br/>for 'order-group'"]

        GID --> HASH --> LEADER --> COORD
    end

    subgraph "Coordinator Responsibilities"
        R1["Track group membership"]
        R2["Trigger rebalances"]
        R3["Store committed offsets"]
        R4["Monitor heartbeats"]
        R5["Fence zombie consumers"]
    end

    COORD --> R1 & R2 & R3 & R4 & R5

    style COORD fill:#e74c3c,stroke:#c0392b,color:#fff
```

### __consumer_offsets Topic

```mermaid
graph TB
    subgraph "__consumer_offsets (Internal Topic)"
        direction TB
        NOTE["50 partitions by default<br/>Stores offset commits from ALL consumer groups<br/>Each record: (group, topic, partition) → offset"]

        R1["Key: (order-group, orders, 0)<br/>Value: offset=142, metadata='', timestamp=..."]
        R2["Key: (order-group, orders, 1)<br/>Value: offset=98, metadata='', timestamp=..."]
        R3["Key: (analytics-group, orders, 0)<br/>Value: offset=50, metadata='', timestamp=..."]
    end

    C1["Consumer Group 1<br/>consumer.Commit()"] --> R1
    C2["Consumer Group 2<br/>consumer.Commit()"] --> R3

    style NOTE fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## JoinGroup Protocol — Step by Step

```mermaid
sequenceDiagram
    participant C1 as Consumer 1
    participant C2 as Consumer 2
    participant GC as Group Coordinator

    Note over C1,GC: Phase 1: FindCoordinator

    C1->>GC: FindCoordinatorRequest(group="order-group")
    GC-->>C1: host=broker-2, port=9092

    Note over C1,GC: Phase 2: JoinGroup

    C1->>GC: JoinGroupRequest<br/>memberId="" (new member)<br/>protocolType="consumer"<br/>protocols=[range, cooperative-sticky]<br/>sessionTimeout=45000<br/>rebalanceTimeout=300000

    Note over GC: Coordinator waits for<br/>rebalanceTimeout for all members

    C2->>GC: JoinGroupRequest<br/>memberId="" (new member)

    Note over GC: All members joined.<br/>Pick leader (first member = C1)<br/>Select protocol (cooperative-sticky)

    GC-->>C1: JoinGroupResponse<br/>memberId="consumer-1-uuid"<br/>leaderId="consumer-1-uuid" (YOU are leader)<br/>generationId=1<br/>members=[C1, C2]

    GC-->>C2: JoinGroupResponse<br/>memberId="consumer-2-uuid"<br/>leaderId="consumer-1-uuid" (C1 is leader)<br/>generationId=1<br/>members=[] (only leader gets member list)

    Note over C1,GC: Phase 3: SyncGroup (Leader assigns)

    C1->>C1: Run assignor on topic metadata:<br/>Topic "orders" has 3 partitions<br/>C1 → [P0, P1]<br/>C2 → [P2]

    C1->>GC: SyncGroupRequest<br/>generationId=1<br/>assignments={C1:[P0,P1], C2:[P2]}

    C2->>GC: SyncGroupRequest<br/>generationId=1<br/>assignments={} (empty, not leader)

    GC-->>C1: SyncGroupResponse<br/>assignment=[orders-P0, orders-P1]
    GC-->>C2: SyncGroupResponse<br/>assignment=[orders-P2]

    Note over C1,C2: Both consumers now fetching data!
```

---

## Heartbeat Mechanism

```mermaid
sequenceDiagram
    participant C as Consumer
    participant HB as Heartbeat Thread
    participant GC as Coordinator

    Note over C,GC: Heartbeat keeps the session alive<br/>heartbeat.interval.ms = 3000<br/>session.timeout.ms = 45000

    loop Every 3 seconds
        HB->>GC: HeartbeatRequest(generationId=1)
        alt Normal
            GC-->>HB: HeartbeatResponse(errorCode=NONE)
        else Rebalance Needed
            GC-->>HB: HeartbeatResponse(errorCode=REBALANCE_IN_PROGRESS)
            HB->>C: Signal: rejoin needed!
        end
    end

    Note over C,GC: If no heartbeat for 45 seconds...
    Note over GC: Consumer considered DEAD<br/>Remove from group<br/>Trigger rebalance
```

### Session Timeout vs Max Poll Interval

```mermaid
graph TB
    subgraph "session.timeout.ms (45s)"
        ST["Heartbeat thread sends heartbeats<br/>If no heartbeat for 45s → consumer dead<br/>Covers: network issues, JVM crash"]
    end

    subgraph "max.poll.interval.ms (300s)"
        MPI["Time between Consume() calls<br/>If > 300s between polls → consumer dead<br/>Covers: slow processing, stuck consumer"]
    end

    subgraph "Scenario: Slow Processing"
        S1["Consume() returns message"] --> S2["Process for 6 minutes..."]
        S2 --> S3["Consume() called again"]
        HB_OK["Heartbeat thread: still alive ✓"]
        MPI_FAIL["max.poll exceeded: consumer removed ✗"]
    end

    S2 --> HB_OK
    S2 --> MPI_FAIL

    style ST fill:#3498db,stroke:#2980b9,color:#fff
    style MPI fill:#f39c12,stroke:#e67e22,color:#fff
    style MPI_FAIL fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Partition Assignment Strategies — Deep Dive

### Range Assignor

```mermaid
graph TB
    subgraph "Input"
        TOPICS["Topics: orders(3P), payments(3P)"]
        CONSUMERS["Consumers: C1, C2"]
    end

    subgraph "Algorithm (per topic)"
        STEP1["Sort consumers: [C1, C2]"]
        STEP2["Partitions per consumer = 3 / 2 = 1 remainder 1"]
        STEP3["C1 gets extra: P0, P1 (range 0..1)"]
        STEP4["C2 gets: P2 (range 2..2)"]
    end

    subgraph "Result"
        R_C1["C1: orders[P0,P1] + payments[P0,P1]<br/>4 partitions"]
        R_C2["C2: orders[P2] + payments[P2]<br/>2 partitions"]
        R_NOTE["UNEVEN! C1 has double the load<br/>because remainders always go to first consumers"]
    end

    style R_NOTE fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Round-Robin Assignor

```mermaid
graph TB
    subgraph "Input"
        TOPICS["Topics: orders(3P), payments(3P)"]
        CONSUMERS["Consumers: C1, C2"]
    end

    subgraph "Algorithm"
        STEP1["Sort ALL partitions:<br/>orders-P0, orders-P1, orders-P2,<br/>payments-P0, payments-P1, payments-P2"]
        STEP2["Distribute round-robin"]
    end

    subgraph "Result"
        R_C1["C1: orders-P0, orders-P2, payments-P1<br/>3 partitions"]
        R_C2["C2: orders-P1, payments-P0, payments-P2<br/>3 partitions"]
        R_NOTE["EVEN distribution across all topics"]
    end

    style R_NOTE fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Cooperative Sticky Assignor

```mermaid
sequenceDiagram
    participant C1 as C1 [P0,P1,P2]
    participant C2 as C2 (joining)
    participant GC as Coordinator

    Note over C1,GC: Eager (old): STOP ALL → reassign → START ALL
    Note over C1,GC: Cooperative: STOP ONLY moved → reassign → START moved

    Note over C1,GC: Cooperative Rebalance:

    C2->>GC: JoinGroup

    GC->>C1: Revoke ONLY [P2]
    Note over C1: Still serving P0 and P1!
    C1->>C1: onPartitionsRevoked([P2])

    GC->>C1: Assigned: [P0, P1] (kept)
    GC->>C2: Assigned: [P2] (received)
    C2->>C2: onPartitionsAssigned([P2])

    Note over C1,C2: Minimal disruption<br/>P0 and P1 never stopped!
```

```mermaid
graph TB
    subgraph "Comparison"
        EAGER["Eager Rebalance<br/>─────────────<br/>1. ALL consumers stop<br/>2. Revoke ALL partitions<br/>3. Reassign everything<br/>4. ALL consumers resume<br/><br/>Downtime: seconds to minutes"]

        COOP["Cooperative Rebalance<br/>─────────────<br/>1. Only MOVED partitions revoked<br/>2. Other partitions keep working<br/>3. Reassign only moved partitions<br/>4. Moved partitions resume<br/><br/>Downtime: milliseconds"]
    end

    style EAGER fill:#e74c3c,stroke:#c0392b,color:#fff
    style COOP fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Generation ID — Zombie Fencing

```mermaid
sequenceDiagram
    participant OLD as Consumer (gen=1)
    participant NEW as Consumer (gen=2)
    participant GC as Coordinator

    Note over OLD,GC: Consumer in generation 1

    OLD->>OLD: Processing message...<br/>network partition!

    Note over GC: No heartbeat for 45s<br/>Consumer declared dead

    GC->>GC: Trigger rebalance<br/>generationId = 2
    NEW->>GC: JoinGroup
    GC-->>NEW: Welcome! generationId=2

    Note over OLD: Network recovers!
    OLD->>GC: HeartbeatRequest(generationId=1)
    GC-->>OLD: Error: ILLEGAL_GENERATION
    Note over OLD: Rejected! Must rejoin

    OLD->>GC: CommitOffset(generationId=1)
    GC-->>OLD: Error: ILLEGAL_GENERATION
    Note over OLD: Offset commit rejected!<br/>Prevents zombie from messing up offsets
```

---

## Static Group Membership

```mermaid
graph TB
    subgraph "Without Static Membership"
        D1["Consumer restarts<br/>(rolling deploy)"]
        D2["Leaves group<br/>(session timeout)"]
        D3["Rebalance triggered"]
        D4["Partitions shuffled"]
        D5["Consumer rejoins"]
        D6["Another rebalance"]
        D1 --> D2 --> D3 --> D4 --> D5 --> D6
        D_NOTE["2 rebalances per restart!<br/>With 10 consumers: 20 rebalances for rolling deploy"]
    end

    subgraph "With Static Membership"
        S1["Consumer restarts<br/>(group.instance.id='worker-1')"]
        S2["Consumer rejoins<br/>with same instance.id"]
        S3["Coordinator recognizes<br/>same static member"]
        S4["NO rebalance<br/>Same partitions assigned"]
        S1 --> S2 --> S3 --> S4
        S_NOTE["Zero rebalances during restart!<br/>Coordinator remembers partition assignment"]
    end

    style D_NOTE fill:#e74c3c,stroke:#c0392b,color:#fff
    style S_NOTE fill:#2ecc71,stroke:#27ae60,color:#fff
```

### .NET Configuration

```csharp
var config = new ConsumerConfig
{
    BootstrapServers = "localhost:9092",
    GroupId = "order-processors",

    // Static membership — survives restarts without rebalance
    GroupInstanceId = $"worker-{Environment.MachineName}",

    // Use cooperative rebalancing
    PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,

    SessionTimeoutMs = 45000,
    HeartbeatIntervalMs = 3000,
    MaxPollIntervalMs = 300000
};
```

---

## Rebalance Listeners — Best Practices

```mermaid
flowchart TB
    subgraph "onPartitionsRevoked"
        REV1["Called BEFORE partitions taken away"]
        REV2["Flush any buffered data"]
        REV3["Commit current offsets"]
        REV4["Close open resources<br/>(DB connections, file handles)"]
        REV1 --> REV2 --> REV3 --> REV4
    end

    subgraph "onPartitionsAssigned"
        ASS1["Called AFTER new partitions assigned"]
        ASS2["Initialize resources for new partitions"]
        ASS3["Optionally seek to specific offset"]
        ASS4["Start processing"]
        ASS1 --> ASS2 --> ASS3 --> ASS4
    end

    subgraph "onPartitionsLost"
        LOST1["Called when partitions taken<br/>WITHOUT clean revocation"]
        LOST2["Cannot commit offsets<br/>(already reassigned)"]
        LOST3["Just clean up resources"]
        LOST1 --> LOST2 --> LOST3
    end

    style REV1 fill:#f39c12,stroke:#e67e22,color:#fff
    style ASS1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style LOST1 fill:#e74c3c,stroke:#c0392b,color:#fff
```

```csharp
using var consumer = new ConsumerBuilder<string, string>(config)
    .SetPartitionsAssignedHandler((c, partitions) =>
    {
        Console.WriteLine($"Assigned: [{string.Join(", ", partitions)}]");
        // Optional: seek to specific offsets
        // foreach (var tp in partitions)
        //     c.Seek(new TopicPartitionOffset(tp, Offset.Beginning));
    })
    .SetPartitionsRevokedHandler((c, partitions) =>
    {
        Console.WriteLine($"Revoked: [{string.Join(", ", partitions)}]");
        // Commit current offsets before losing partitions
        try { c.Commit(); } catch { /* ignore */ }
    })
    .SetPartitionsLostHandler((c, partitions) =>
    {
        Console.WriteLine($"Lost: [{string.Join(", ", partitions)}]");
        // Cannot commit — just clean up
    })
    .Build();
```

---

## Consumer Group Scaling Scenarios

```mermaid
graph TB
    subgraph "6 Partitions, Scaling Consumers"
        direction TB
        SC1["1 Consumer<br/>P0,P1,P2,P3,P4,P5<br/>All load on one instance"]
        SC2["2 Consumers<br/>C1: P0,P1,P2<br/>C2: P3,P4,P5"]
        SC3["3 Consumers<br/>C1: P0,P1<br/>C2: P2,P3<br/>C3: P4,P5"]
        SC6["6 Consumers (IDEAL)<br/>C1:P0, C2:P1, C3:P2<br/>C4:P3, C5:P4, C6:P5"]
        SC8["8 Consumers (WASTE)<br/>C1:P0, C2:P1, ..., C6:P5<br/>C7: IDLE, C8: IDLE"]

        SC1 -->|"+1"| SC2 -->|"+1"| SC3 -->|"+3"| SC6 -->|"+2"| SC8
    end

    style SC1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style SC6 fill:#2ecc71,stroke:#27ae60,color:#fff
    style SC8 fill:#f39c12,stroke:#e67e22,color:#fff
```
