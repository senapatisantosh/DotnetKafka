# 20 — Glossary

> Every Kafka term explained with visual context.

---

## Core Concepts

```mermaid
graph TB
    subgraph "Kafka Mental Map"
        CLUSTER["Cluster"] -->|"contains"| BROKER["Broker"]
        BROKER -->|"hosts"| TOPIC["Topic"]
        TOPIC -->|"divided into"| PARTITION["Partition"]
        PARTITION -->|"contains"| RECORD["Record"]
        RECORD -->|"has"| OFFSET["Offset"]
        PARTITION -->|"replicated as"| REPLICA["Replica"]
        REPLICA -->|"one is"| LEADER["Leader"]
        REPLICA -->|"others are"| FOLLOWER["Follower"]
    end

    style CLUSTER fill:#e74c3c,stroke:#c0392b,color:#fff
    style TOPIC fill:#3498db,stroke:#2980b9,color:#fff
    style PARTITION fill:#2ecc71,stroke:#27ae60,color:#fff
    style RECORD fill:#f39c12,stroke:#e67e22,color:#fff
```

---

### A

**ACK (Acknowledgment)**
Confirmation from the broker that a message was received. Controlled by the `acks` producer config: `0` (none), `1` (leader only), `all` (all ISR replicas).

**Admin Client**
API for managing Kafka resources (create/delete topics, alter configs, describe cluster). In .NET: `AdminClientBuilder`.

**Assign**
Manually assign specific partitions to a consumer (`consumer.Assign()`). Bypasses consumer group protocol. No rebalancing.

### B

**Batch**
Multiple records grouped together for efficient network transfer. Controlled by `batch.size` and `linger.ms`.

**Bootstrap Servers**
Initial broker addresses the client connects to. Kafka auto-discovers all other brokers via metadata. Only need one working address.

**Broker**
A single Kafka server instance. Stores partitions, handles produce/fetch requests, replicates data.

### C

**Cleanup Policy**
How old data is handled: `delete` (remove after retention period), `compact` (keep latest value per key), or `compact,delete` (both).

**Commit (Offset)**
Record the consumer's position so it can resume after restart. Like `CompleteMessageAsync()` in Service Bus.

**Compaction**
Log compaction removes old records with the same key, keeping only the latest value. Makes a topic act like a key-value store.

**Consumer**
Client that reads records from topics. In .NET: `IConsumer<TKey, TValue>`.

**Consumer Group**
A set of consumers that share the work of reading a topic. Each partition is read by exactly one consumer in the group.

**Consumer Lag**
The difference between the latest offset in the partition and the consumer's committed offset. Measures how far behind the consumer is.

**Controller**
The broker responsible for managing partition leader election and cluster metadata. In KRaft mode, controllers form a Raft quorum.

### D

**Dead Letter Topic (DLT/DLQ)**
A topic where unprocessable messages are sent. Unlike Service Bus, this is not built-in — you create and manage it yourself.

**Delivery Guarantee**
The reliability promise: at-most-once, at-least-once, or exactly-once.

### E

**Epoch**
A monotonically increasing number used for fencing (preventing zombie producers/consumers from corrupting data).

**Exactly-Once Semantics (EOS)**
Guarantee that each record is processed exactly once. Requires idempotent producer + transactions + `ReadCommitted` isolation.

### F

**Fetch**
The consumer's request to the broker for records from a partition.

**Follower**
A replica that passively copies data from the leader. Becomes leader if the current leader fails.

### G

**Generation ID**
A number that increments with each rebalance. Used to fence zombie consumers from committing offsets from old generations.

**Group Coordinator**
The broker responsible for managing a specific consumer group (membership, rebalancing, offset storage).

### H

**Header**
Key-value metadata attached to a record. Like `ApplicationProperties` in Service Bus. Not used for routing.

**Heartbeat**
Periodic signal from consumer to group coordinator to indicate it's alive. Default: every 3 seconds.

**High Watermark**
The offset up to which all ISR replicas have replicated. Consumers can only read up to this point.

### I

**Idempotent Producer**
A producer that guarantees no duplicate messages even on retries. Uses Producer ID (PID) + sequence numbers.

**ISR (In-Sync Replicas)**
The set of replicas that are fully caught up with the leader. The leader only considers a write committed when all ISR replicas have it.

**Isolation Level**
Controls transaction visibility for consumers: `ReadUncommitted` (see all) or `ReadCommitted` (only committed transactions).

### K

**Key**
The routing component of a record. Determines which partition the record goes to. Like `SessionId` in Service Bus.

**KRaft**
Kafka Raft — the metadata management protocol that replaces ZooKeeper. Uses the Raft consensus algorithm.

### L

**Leader**
The replica that handles all reads and writes for a partition. Other replicas (followers) copy from the leader.

**Linger**
Time the producer waits for more records before sending a batch (`linger.ms`). Higher = better batching, higher latency.

**Log**
Kafka's core data structure — an append-only, ordered sequence of records. Each partition is a log.

**Log Segment**
A physical file on disk containing a portion of a partition's log. Rotated when `log.segment.bytes` or `log.roll.ms` is reached.

### M

**Message**
See **Record**. Same thing, different name.

**MirrorMaker**
Tool for replicating data between Kafka clusters (cross-datacenter replication).

### O

**Offset**
A unique, sequential ID for each record within a partition. Like a page number in a book. Never reused.

### P

**Partition**
An ordered, immutable sequence of records within a topic. The unit of parallelism. One consumer per partition per group.

**Producer**
Client that writes records to topics. In .NET: `IProducer<TKey, TValue>`.

**Producer ID (PID)**
Unique identifier assigned to idempotent producers. Used with sequence numbers to detect duplicates.

### R

**Rebalance**
The process of redistributing partitions among consumers in a group. Triggered by consumer join/leave/crash.

**Record**
The fundamental unit of data in Kafka. Contains: key, value, headers, timestamp, offset, partition.

**Replica**
A copy of a partition stored on a broker. One replica is the leader; others are followers.

**Replication Factor**
How many copies of each partition exist across brokers. RF=3 means 3 copies on 3 different brokers.

**Retention**
How long (or how much) data is kept. `retention.ms` for time-based, `retention.bytes` for size-based.

### S

**Schema Registry**
A service that stores and enforces schemas for Kafka messages. Supports Avro, Protobuf, and JSON Schema.

**Seek**
Move the consumer's read position to a specific offset or timestamp. Kafka's superpower — enables replay.

**Segment**
See **Log Segment**.

**Session Timeout**
If no heartbeat is received within this duration, the consumer is considered dead. Default: 45 seconds.

**Subscribe**
Dynamically join a consumer group and let the coordinator assign partitions (`consumer.Subscribe()`).

### T

**Timestamp**
Each record has a timestamp — either `CreateTime` (when produced) or `LogAppendTime` (when received by broker).

**Topic**
A named category for records. Like a table in a database or a feed in a pub/sub system.

**Transaction**
Atomic multi-partition write operation. Produce to multiple topics and commit consumer offsets as a single atomic unit.

**Transactional ID**
Unique identifier for a transactional producer. Used for zombie fencing across producer restarts.

### Z

**Zombie**
A consumer or producer that the cluster considers dead but is still running (due to network partition). Fenced by epoch/generation.

---

## Azure Service Bus ↔ Kafka Glossary

| Service Bus Term | Kafka Term |
|---|---|
| Namespace | Cluster |
| Queue | Topic (single consumer group) |
| Topic | Topic |
| Subscription | Consumer Group |
| Session ID | Message Key |
| Dead Letter Queue | Dead Letter Topic |
| ServiceBusSender | IProducer |
| ServiceBusProcessor | IConsumer |
| CompleteMessage | Commit offset |
| AbandonMessage | Don't commit |
| DeadLetterMessage | Produce to DLQ topic |
| PeekLock | Manual commit |
| ReceiveAndDelete | Auto-commit |
| MaxDeliveryCount | Your retry logic |
| ScheduledEnqueue | Delay topic pattern |
| Message TTL | Topic retention |
| Duplicate Detection | Idempotent producer |

---

## Configuration Quick Reference

```mermaid
graph TB
    subgraph "Producer Configs"
        PC1["BootstrapServers: cluster address"]
        PC2["Acks: 0 / 1 / All"]
        PC3["EnableIdempotence: true/false"]
        PC4["LingerMs: batch wait time"]
        PC5["BatchSize: max batch bytes"]
        PC6["CompressionType: none/snappy/lz4/gzip/zstd"]
        PC7["TransactionalId: for EOS"]
    end

    subgraph "Consumer Configs"
        CC1["GroupId: consumer group name"]
        CC2["AutoOffsetReset: Earliest/Latest"]
        CC3["EnableAutoCommit: true/false"]
        CC4["SessionTimeoutMs: heartbeat deadline"]
        CC5["MaxPollIntervalMs: processing deadline"]
        CC6["IsolationLevel: ReadCommitted/ReadUncommitted"]
        CC7["PartitionAssignmentStrategy: Range/RoundRobin/CooperativeSticky"]
    end

    subgraph "Topic Configs"
        TC1["num.partitions: partition count"]
        TC2["replication.factor: replica count"]
        TC3["retention.ms: time retention"]
        TC4["cleanup.policy: delete/compact"]
        TC5["min.insync.replicas: safety threshold"]
        TC6["max.message.bytes: max message size"]
    end

    style PC2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style CC1 fill:#3498db,stroke:#2980b9,color:#fff
    style TC5 fill:#f39c12,stroke:#e67e22,color:#fff
```
