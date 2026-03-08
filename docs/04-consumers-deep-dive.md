# 04 — Consumers Deep Dive

## Consumer Architecture Overview

```mermaid
graph TB
    subgraph "Kafka Cluster"
        P0["orders P0<br/>(Broker 1)"]
        P1["orders P1<br/>(Broker 2)"]
        P2["orders P2<br/>(Broker 3)"]
    end

    subgraph "Consumer Internals"
        FETCH["Fetcher<br/>Pulls batches from brokers"]
        DESER["Deserializer<br/>byte[] → C# objects"]
        INT["Interceptor<br/>(optional) Pre-process"]
        QUEUE["Internal Queue<br/>Buffered records"]
        POLL["consumer.Consume()<br/>Returns next record"]
    end

    subgraph "Consumer Group Protocol"
        COORD["Group Coordinator<br/>(on one broker)"]
        HB["Heartbeat Thread<br/>Sends every 3s"]
        REBAL["Rebalance Listener<br/>React to partition changes"]
    end

    P0 --> FETCH
    P1 --> FETCH
    P2 --> FETCH
    FETCH --> DESER
    DESER --> INT
    INT --> QUEUE
    QUEUE --> POLL

    HB --> COORD
    COORD --> REBAL

    style FETCH fill:#3498db,stroke:#2980b9,color:#fff
    style COORD fill:#f39c12,stroke:#e67e22,color:#fff
    style POLL fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Consumer Group Protocol — Full Sequence

```mermaid
sequenceDiagram
    participant C1 as Consumer 1
    participant C2 as Consumer 2
    participant GC as Group Coordinator (Broker)

    Note over C1,GC: Phase 1: FindCoordinator

    C1->>GC: FindCoordinatorRequest(group="order-group")
    GC-->>C1: CoordinatorResponse(broker=2)
    C2->>GC: FindCoordinatorRequest(group="order-group")
    GC-->>C2: CoordinatorResponse(broker=2)

    Note over C1,GC: Phase 2: JoinGroup

    C1->>GC: JoinGroupRequest(member=C1, protocols=[range, roundrobin])
    C2->>GC: JoinGroupRequest(member=C2, protocols=[range, roundrobin])
    Note over GC: Wait for all members (rebalance timeout)
    GC-->>C1: JoinGroupResponse(leader=C1, members=[C1,C2])
    GC-->>C2: JoinGroupResponse(leader=C1, members=[])

    Note over C1,GC: Phase 3: SyncGroup (Leader assigns partitions)

    C1->>C1: Run assignor: C1=[P0,P1], C2=[P2]
    C1->>GC: SyncGroupRequest(assignments={C1:[P0,P1], C2:[P2]})
    C2->>GC: SyncGroupRequest(empty — not the leader)
    GC-->>C1: SyncGroupResponse(assignment=[P0,P1])
    GC-->>C2: SyncGroupResponse(assignment=[P2])

    Note over C1,GC: Phase 4: Heartbeat + Fetch

    loop Every 3 seconds
        C1->>GC: HeartbeatRequest
        GC-->>C1: HeartbeatResponse(OK)
        C2->>GC: HeartbeatRequest
        GC-->>C2: HeartbeatResponse(OK)
    end

    C1->>GC: FetchRequest(P0, offset=0)
    GC-->>C1: FetchResponse(records)
```

---

## Rebalancing — All Scenarios

### Scenario 1: New Consumer Joins

```mermaid
sequenceDiagram
    participant C1 as Consumer 1 [P0,P1,P2]
    participant C2 as Consumer 2 (NEW)
    participant GC as Coordinator

    Note over C1: Currently handling all 3 partitions

    C2->>GC: JoinGroup(group="order-group")
    GC->>C1: Rebalance! (via heartbeat response)

    C1->>C1: onPartitionsRevoked([P0,P1,P2])<br/>Commit offsets, cleanup

    C1->>GC: JoinGroup (re-join)
    C2->>GC: JoinGroup

    GC->>C1: You are leader, assign partitions
    C1->>C1: Assign: C1=[P0,P1], C2=[P2]

    GC-->>C1: Your partitions: [P0,P1]
    GC-->>C2: Your partitions: [P2]

    C1->>C1: onPartitionsAssigned([P0,P1])
    C2->>C2: onPartitionsAssigned([P2])

    Note over C1,C2: C1: P0,P1 | C2: P2
```

### Scenario 2: Consumer Crashes

```mermaid
sequenceDiagram
    participant C1 as Consumer 1 [P0]
    participant C2 as Consumer 2 [P1,P2]
    participant GC as Coordinator

    Note over C2: Consumer 2 CRASHES!

    GC->>GC: No heartbeat from C2<br/>for 45 seconds (session.timeout.ms)

    GC->>C1: Rebalance triggered!

    C1->>C1: onPartitionsRevoked([P0])
    C1->>GC: JoinGroup (re-join alone)
    GC-->>C1: Your partitions: [P0,P1,P2]
    C1->>C1: onPartitionsAssigned([P0,P1,P2])

    Note over C1: C1 now handles ALL partitions
    Note over C1: Messages on P1,P2 resume<br/>from last committed offset
```

### Scenario 3: Cooperative Rebalancing (Incremental)

```mermaid
sequenceDiagram
    participant C1 as Consumer 1 [P0,P1,P2]
    participant C2 as Consumer 2 (NEW)
    participant GC as Coordinator

    Note over C1,GC: Cooperative Sticky Assignor<br/>(partition.assignment.strategy=CooperativeSticky)

    C2->>GC: JoinGroup

    Note over GC: First rebalance: revoke only what moves

    GC->>C1: Revoke only [P2]
    C1->>C1: onPartitionsRevoked([P2])<br/>Still serving P0, P1!
    C1->>GC: JoinGroup
    C2->>GC: JoinGroup

    GC-->>C1: Partitions: [P0,P1] (no change)
    GC-->>C2: Partitions: [P2]

    Note over C1,C2: Minimal disruption!<br/>C1 never stopped serving P0,P1
```

---

## Offset Management — Every Pattern

### Auto-Commit

```mermaid
sequenceDiagram
    participant App as Application
    participant Con as Consumer
    participant GC as Coordinator

    Note over App,GC: EnableAutoCommit = true<br/>AutoCommitIntervalMs = 5000

    App->>Con: Consume()
    Con-->>App: Message(offset=0)
    App->>App: Process message

    App->>Con: Consume()
    Con-->>App: Message(offset=1)

    Note over Con: 5 seconds elapsed
    Con->>GC: Auto-commit(offset=2)
    Note over GC: If crash now: resume from 2

    App->>Con: Consume()
    Con-->>App: Message(offset=2)
    App->>App: Processing... CRASH!

    Note over App: Restart: resumes from offset 2<br/>Message 2 processed AGAIN (duplicate)
```

### Manual Commit (Synchronous)

```mermaid
sequenceDiagram
    participant App as Application
    participant Con as Consumer
    participant GC as Coordinator

    Note over App,GC: EnableAutoCommit = false

    App->>Con: Consume()
    Con-->>App: Message(offset=0)
    App->>App: Process message

    App->>Con: Commit(offset=0+1)
    Con->>GC: OffsetCommit(offset=1)
    GC-->>Con: OK
    Note over GC: Safe point: offset 1

    App->>Con: Consume()
    Con-->>App: Message(offset=1)
    App->>App: Process message
    Note over App: CRASH before commit!

    Note over App: Restart: resumes from offset 1<br/>Message 1 reprocessed (at-least-once)
```

### Manual Commit (Batch)

```mermaid
sequenceDiagram
    participant App as Application
    participant Con as Consumer
    participant GC as Coordinator

    Note over App,GC: Commit every N messages

    loop Batch of 100 messages
        App->>Con: Consume()
        Con-->>App: Message(offset=N)
        App->>App: Process + accumulate
    end

    App->>Con: Commit(last offset + 1)
    Con->>GC: OffsetCommit
    Note over GC: Committed once for 100 messages<br/>More efficient, larger reprocess window
```

---

## Seek — Time Travel

```mermaid
flowchart TB
    START["consumer.Subscribe('orders')"]
    START --> ASSIGNED["Partitions Assigned:<br/>[P0, P1, P2]"]

    ASSIGNED --> CHOICE{Seek Strategy?}

    CHOICE -->|"Beginning"| BEG["consumer.Seek(P0, Offset.Beginning)<br/>Read from the very start<br/>Use: Rebuild state, reprocess all"]

    CHOICE -->|"End"| END_SEEK["consumer.Seek(P0, Offset.End)<br/>Skip to newest messages<br/>Use: Only care about new events"]

    CHOICE -->|"Specific Offset"| OFFSET["consumer.Seek(P0, new Offset(42))<br/>Jump to exact position<br/>Use: Resume from known point"]

    CHOICE -->|"Timestamp"| TIME["OffsetsForTimes(P0, timestamp)<br/>→ Offset closest to time<br/>consumer.Seek(P0, offset)<br/>Use: Replay from yesterday 9AM"]

    style BEG fill:#3498db,stroke:#2980b9,color:#fff
    style END_SEEK fill:#f39c12,stroke:#e67e22,color:#fff
    style OFFSET fill:#2ecc71,stroke:#27ae60,color:#fff
    style TIME fill:#9b59b6,stroke:#8e44ad,color:#fff
```

### Timestamp-Based Seek

```mermaid
sequenceDiagram
    participant App as Application
    participant Con as Consumer
    participant B as Broker

    App->>Con: Subscribe("orders")
    Note over Con: Partitions assigned: P0, P1, P2

    App->>App: Target: yesterday 14:00 UTC
    App->>Con: OffsetsForTimes([<br/>  P0 @ 2024-01-15T14:00Z,<br/>  P1 @ 2024-01-15T14:00Z,<br/>  P2 @ 2024-01-15T14:00Z<br/>])
    Con->>B: ListOffsets request
    B-->>Con: [P0=1042, P1=893, P2=1567]

    App->>Con: Seek(P0, 1042)
    App->>Con: Seek(P1, 893)
    App->>Con: Seek(P2, 1567)

    Note over App: Now reading from yesterday 2PM!
    App->>Con: Consume()
    Con-->>App: First message at ~14:00
```

---

## Subscribe vs Assign

```mermaid
graph TB
    subgraph "Subscribe (Dynamic Assignment)"
        S_CODE["consumer.Subscribe('orders')"]
        S1["Joins consumer group"]
        S2["Broker assigns partitions"]
        S3["Rebalancing on group changes"]
        S4["Offset tracking: per group"]
        S5["Cannot mix with Assign"]
        S_CODE --> S1 --> S2 --> S3 --> S4 --> S5

        S_USE["Use when:<br/>- Multiple consumers share work<br/>- Auto-scaling consumers<br/>- Standard consumer group pattern"]
    end

    subgraph "Assign (Manual Assignment)"
        A_CODE["consumer.Assign([P0, P2])"]
        A1["No consumer group needed"]
        A2["You pick exact partitions"]
        A3["No rebalancing"]
        A4["Offset tracking: manual"]
        A5["Cannot mix with Subscribe"]
        A_CODE --> A1 --> A2 --> A3 --> A4 --> A5

        A_USE["Use when:<br/>- Specific partition reading<br/>- Replay/audit tooling<br/>- External offset management<br/>- Exactly-once with external store"]
    end

    style S_CODE fill:#3498db,stroke:#2980b9,color:#fff
    style A_CODE fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Consumer Lag

```mermaid
graph LR
    subgraph "Partition 0"
        direction LR
        O0["0"] --> O1["1"] --> O2["2"] --> O3["3"] --> O4["4"] --> O5["5"]
        O5 --> O6["6"] --> O7["7"] --> O8["8"] --> O9["9"] --> O10["10"]
    end

    COMMIT["Committed: 5"] -.-> O5
    LEO["Log End: 10"] -.-> O10

    LAG["Consumer Lag = 5<br/>(10 - 5 = 5 messages behind)"]

    style O5 fill:#2ecc71,stroke:#27ae60,color:#fff
    style O10 fill:#e74c3c,stroke:#c0392b,color:#fff
    style LAG fill:#f39c12,stroke:#e67e22,color:#fff
```

### What Lag Means

```mermaid
graph TB
    LAG{Consumer Lag}

    LAG -->|"= 0"| HEALTHY["Healthy<br/>Consumer caught up<br/>Real-time processing"]
    LAG -->|"< 1000"| OK["Acceptable<br/>Slight delay<br/>Normal fluctuation"]
    LAG -->|"1000 - 10000"| WARN["Warning<br/>Consumer falling behind<br/>Scale consumers or optimize"]
    LAG -->|"> 10000"| CRIT["Critical<br/>Consumer way behind<br/>Investigate: slow processing?<br/>Not enough consumers?<br/>Poison messages blocking?"]
    LAG -->|"Growing steadily"| TREND["Trend Alert<br/>Production rate > consumption rate<br/>Must add consumers or partitions"]

    style HEALTHY fill:#2ecc71,stroke:#27ae60,color:#fff
    style OK fill:#3498db,stroke:#2980b9,color:#fff
    style WARN fill:#f39c12,stroke:#e67e22,color:#fff
    style CRIT fill:#e74c3c,stroke:#c0392b,color:#fff
    style TREND fill:#c0392b,stroke:#962d22,color:#fff
```

---

## Partition Assignment Strategies

```mermaid
graph TB
    subgraph "Range Assignor (Default)"
        R_T1["Topic: orders<br/>P0, P1, P2"]
        R_T2["Topic: payments<br/>P0, P1, P2"]

        R_C1["Consumer 1:<br/>orders P0,P1<br/>payments P0,P1"]
        R_C2["Consumer 2:<br/>orders P2<br/>payments P2"]

        R_NOTE["Assigns consecutive ranges per topic<br/>Can be uneven with odd partition counts"]
    end

    subgraph "Round-Robin Assignor"
        RR_ALL["All partitions sorted:<br/>orders-P0, orders-P1, orders-P2,<br/>payments-P0, payments-P1, payments-P2"]

        RR_C1["Consumer 1:<br/>orders-P0, orders-P2, payments-P1"]
        RR_C2["Consumer 2:<br/>orders-P1, payments-P0, payments-P2"]

        RR_NOTE["Distributes evenly across all topics<br/>More balanced than Range"]
    end

    subgraph "Cooperative Sticky"
        CS_NOTE["Like Round-Robin but:<br/>1. Minimizes partition movement<br/>2. Incremental rebalance<br/>3. No stop-the-world pauses<br/><br/>RECOMMENDED for production"]
    end

    style R_NOTE fill:#f39c12,stroke:#e67e22,color:#fff
    style RR_NOTE fill:#3498db,stroke:#2980b9,color:#fff
    style CS_NOTE fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Multi-Topic Consumption

```mermaid
graph TB
    subgraph "Pattern 1: Subscribe to Multiple Topics"
        SUB["consumer.Subscribe(['orders', 'payments', 'refunds'])"]
        SUB --> LOOP["while (true)<br/>  var result = consumer.Consume()<br/>  switch (result.Topic)<br/>    case 'orders': HandleOrder()<br/>    case 'payments': HandlePayment()<br/>    case 'refunds': HandleRefund()"]
    end

    subgraph "Pattern 2: Regex Subscription"
        REG["consumer.Subscribe('^order.*')<br/><br/>Matches: orders, order-events, order-dlq<br/>Auto-subscribes to new matching topics!"]
    end

    subgraph "Pattern 3: Separate Consumers per Topic"
        C1["Consumer 1: Subscribe('orders')"]
        C2["Consumer 2: Subscribe('payments')"]
        C3["Consumer 3: Subscribe('refunds')"]
        NOTE["Each has its own processing logic<br/>Independent error handling<br/>Independent scaling"]
    end

    style SUB fill:#3498db,stroke:#2980b9,color:#fff
    style REG fill:#f39c12,stroke:#e67e22,color:#fff
    style NOTE fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Consumer Configuration Reference

| Config | Default | Description | Recommendation |
|--------|---------|-------------|----------------|
| `GroupId` | required | Consumer group identifier | Unique per application |
| `AutoOffsetReset` | `Latest` | Where to start if no offset | `Earliest` for new groups |
| `EnableAutoCommit` | `true` | Auto-commit offsets | `false` for reliability |
| `AutoCommitIntervalMs` | `5000` | Auto-commit frequency | N/A if manual commit |
| `SessionTimeoutMs` | `45000` | Session timeout | `45000` |
| `HeartbeatIntervalMs` | `3000` | Heartbeat frequency | `SessionTimeout / 15` |
| `MaxPollIntervalMs` | `300000` | Max processing time | Match your max processing time |
| `FetchMinBytes` | `1` | Min fetch response size | `1` for low latency |
| `FetchMaxBytes` | `52428800` | Max fetch response size | Tune for memory |
| `MaxPartitionFetchBytes` | `1048576` | Max bytes per partition | Tune for message size |
| `IsolationLevel` | `ReadUncommitted` | Transaction visibility | `ReadCommitted` for EOS |

---

## Use Case: Order Processing Consumer

```mermaid
sequenceDiagram
    participant K as Kafka (orders topic)
    participant C as Order Consumer
    participant DB as PostgreSQL
    participant NEXT as Kafka (notifications topic)

    loop Consume Loop
        K->>C: Consume() → Order event
        C->>C: Deserialize JSON → OrderEvent

        alt OrderCreated
            C->>DB: INSERT INTO orders
            C->>NEXT: Produce("Send confirmation email")
            C->>K: Commit offset
        else OrderUpdated
            C->>DB: UPDATE orders SET status=
            C->>K: Commit offset
        else OrderCancelled
            C->>DB: UPDATE orders SET cancelled=true
            C->>NEXT: Produce("Send cancellation email")
            C->>DB: UPDATE inventory (restore stock)
            C->>K: Commit offset
        else Deserialization Error
            C->>C: Log error, skip message
            C->>K: Commit offset (move past poison)
        end
    end
```
