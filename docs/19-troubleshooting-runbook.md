# 19 — Troubleshooting Runbook

> Diagnose and fix common Kafka issues step by step.

---

## Issue 1: Consumer Lag Growing

```mermaid
flowchart TB
    ALERT["Consumer lag > threshold"] --> CHECK1{"Consumer<br/>running?"}

    CHECK1 -->|"No"| FIX1["Check container/pod logs<br/>Restart consumer<br/>Verify Kafka connectivity"]

    CHECK1 -->|"Yes"| CHECK2{"Processing<br/>speed OK?"}

    CHECK2 -->|"Slow"| CHECK3{"External<br/>dependency?"}
    CHECK2 -->|"Normal"| CHECK4{"Ingestion rate<br/>increased?"}

    CHECK3 -->|"DB slow"| FIX2["Fix query performance<br/>Add caching layer<br/>Increase connection pool"]
    CHECK3 -->|"API timeout"| FIX3["Add circuit breaker<br/>Increase timeout<br/>Add retry with backoff"]
    CHECK3 -->|"No"| FIX4["Profile consumer code<br/>Optimize deserialization<br/>Reduce per-message work"]

    CHECK4 -->|"Yes"| FIX5["Scale consumers<br/>(up to partition count)<br/>Add more partitions if needed"]
    CHECK4 -->|"No"| CHECK5{"Frequent<br/>rebalancing?"}

    CHECK5 -->|"Yes"| FIX6["Increase session.timeout.ms<br/>Use CooperativeSticky<br/>Use static group membership"]
    CHECK5 -->|"No"| FIX7["Check max.poll.interval.ms<br/>Check for poison messages<br/>Review DLQ topic"]

    style ALERT fill:#e74c3c,stroke:#c0392b,color:#fff
    style FIX5 fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Diagnostic Commands

```bash
# Check lag per partition
docker exec kafka-1 kafka-consumer-groups.sh \
  --bootstrap-server localhost:29092 \
  --describe --group order-processing-group

# Output:
# GROUP            TOPIC    PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
# order-group      orders   0          142             145             3
# order-group      orders   1          98              9850            9752  ← Problem!
# order-group      orders   2          201             203             2
```

---

## Issue 2: Producer Delivery Failures

```mermaid
flowchart TB
    ERR["ProduceException"] --> TYPE{Error Type}

    TYPE -->|"Local_QueueFull"| D1["Internal buffer full<br/>───<br/>1. Increase queue.buffering.max.messages<br/>2. Increase buffer.memory<br/>3. Call Flush() more often<br/>4. Slow down produce rate"]

    TYPE -->|"Local_MsgTimedOut"| D2["Message timed out<br/>───<br/>1. Increase message.timeout.ms<br/>2. Check broker health<br/>3. Check network latency<br/>4. Check ISR status"]

    TYPE -->|"Broker_NotLeaderForPartition"| D3["Partition leadership changed<br/>───<br/>Auto-handled by librdkafka<br/>Check for broker instability<br/>Usually transient"]

    TYPE -->|"Broker_RecordTooLarge"| D4["Message too big<br/>───<br/>Broker max: message.max.bytes<br/>Topic max: max.message.bytes<br/>Producer max: message.max.bytes<br/>All three must allow the size"]

    TYPE -->|"Broker_TopicAuthorizationFailed"| D5["Not authorized<br/>───<br/>Check ACLs<br/>Check SASL credentials<br/>Check topic exists"]

    style D1 fill:#f39c12,stroke:#e67e22,color:#fff
    style D4 fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Issue 3: Rebalancing Storms

```mermaid
flowchart TB
    SYMPTOM["Frequent rebalances<br/>> 5 per hour"] --> CAUSE{Cause?}

    CAUSE -->|"Consumer restarts"| FIX1["Use static group membership<br/>group.instance.id = unique-per-pod<br/>session.timeout.ms = 300000"]

    CAUSE -->|"Slow processing"| FIX2["Increase max.poll.interval.ms<br/>Batch process messages<br/>Reduce processing time"]

    CAUSE -->|"Network issues"| FIX3["Increase session.timeout.ms<br/>Increase heartbeat.interval.ms<br/>Check network stability"]

    CAUSE -->|"Eager rebalancing"| FIX4["Switch to CooperativeSticky<br/>partition.assignment.strategy<br/>Minimizes disruption"]

    CAUSE -->|"Rolling deploys"| FIX5["Use static membership +<br/>CooperativeSticky +<br/>Higher session timeout<br/>Deploy one pod at a time"]

    style SYMPTOM fill:#e74c3c,stroke:#c0392b,color:#fff
    style FIX4 fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Issue 4: Under-Replicated Partitions

```mermaid
flowchart TB
    ALERT["Under-replicated partitions > 0"] --> IDENTIFY["Identify affected brokers"]

    IDENTIFY --> CHECK1{"Broker<br/>down?"}
    CHECK1 -->|"Yes"| FIX1["Restart broker<br/>Check disk space<br/>Check JVM heap"]

    CHECK1 -->|"No"| CHECK2{"Disk I/O<br/>high?"}
    CHECK2 -->|"Yes"| FIX2["Check disk health (SMART)<br/>Move partitions to other brokers<br/>Replace failing disk"]

    CHECK2 -->|"No"| CHECK3{"Network<br/>saturated?"}
    CHECK3 -->|"Yes"| FIX3["Check NIC utilization<br/>Reduce replication traffic<br/>Add network bandwidth"]

    CHECK3 -->|"No"| FIX4["Check GC pauses<br/>Increase replica.lag.time.max.ms<br/>Reduce log.segment.bytes"]

    style ALERT fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Diagnostic Commands

```bash
# Check under-replicated partitions
docker exec kafka-1 kafka-topics.sh \
  --bootstrap-server localhost:29092 \
  --describe --under-replicated-partitions

# Check broker disk usage
docker exec kafka-1 du -sh /var/lib/kafka/data/

# Check log directory
docker exec kafka-1 kafka-log-dirs.sh \
  --bootstrap-server localhost:29092 \
  --describe --broker-list 1,2,3
```

---

## Issue 5: Messages Not Appearing

```mermaid
flowchart TB
    SYMPTOM["Consumer not receiving messages"] --> CHECK1{"Topic<br/>exists?"}

    CHECK1 -->|"No"| FIX1["Create the topic<br/>kafka-topics.sh --create"]
    CHECK1 -->|"Yes"| CHECK2{"Producer<br/>sending?"}

    CHECK2 -->|"No"| FIX2["Check producer logs<br/>Verify bootstrap servers<br/>Check producer errors"]
    CHECK2 -->|"Yes"| CHECK3{"Consumer<br/>subscribed to<br/>right topic?"}

    CHECK3 -->|"No"| FIX3["Check topic name spelling<br/>Check Subscribe() call"]
    CHECK3 -->|"Yes"| CHECK4{"Auto offset<br/>reset?"}

    CHECK4 -->|"Latest"| FIX4["Messages produced before<br/>consumer started<br/>Set AutoOffsetReset=Earliest<br/>or seek to beginning"]
    CHECK4 -->|"Earliest"| CHECK5{"Isolation<br/>level?"}

    CHECK5 -->|"ReadCommitted"| FIX5["Producer not using transactions?<br/>Messages are uncommitted<br/>Switch to ReadUncommitted or<br/>ensure producer commits"]
    CHECK5 -->|"ReadUncommitted"| CHECK6{"Consumer<br/>group lag?"}

    CHECK6 -->|"Lag = 0"| FIX6["Consumer caught up<br/>No new messages being produced"]
    CHECK6 -->|"Lag > 0"| FIX7["Check for exceptions<br/>in consume loop<br/>Check max.poll.interval.ms"]

    style SYMPTOM fill:#e74c3c,stroke:#c0392b,color:#fff
    style FIX4 fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Issue 6: Connection Errors

```mermaid
flowchart TB
    ERR["Connection Error<br/>broker not available"] --> CHECK1{"Can you<br/>reach the broker?"}

    CHECK1 -->|"telnet fails"| NET{"Network<br/>issue?"}
    NET -->|"Docker"| FIX1["Check: container running?<br/>Check: port mapping correct?<br/>Use docker compose ps<br/>Use EXTERNAL listener port"]
    NET -->|"Remote"| FIX2["Check firewall rules<br/>Check security groups<br/>Check DNS resolution<br/>Check advertised.listeners"]

    CHECK1 -->|"telnet works"| CHECK2{"Auth<br/>error?"}
    CHECK2 -->|"Yes"| FIX3["Check SASL credentials<br/>Check security.protocol<br/>Check SSL certificates"]
    CHECK2 -->|"No"| CHECK3{"Metadata<br/>error?"}

    CHECK3 -->|"Yes"| FIX4["advertised.listeners misconfigured<br/>Broker returning internal hostname<br/>that client can't resolve<br/>Fix: set EXTERNAL listener"]

    style ERR fill:#e74c3c,stroke:#c0392b,color:#fff
    style FIX1 fill:#f39c12,stroke:#e67e22,color:#fff
    style FIX4 fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Issue 7: Duplicate Messages

```mermaid
flowchart TB
    SYMPTOM["Duplicate messages<br/>in consumer"] --> CAUSE{Source?}

    CAUSE -->|"Producer retries"| FIX1["Enable idempotence<br/>EnableIdempotence = true<br/>Acks = All"]

    CAUSE -->|"Consumer reprocessing"| FIX2["Use manual commit<br/>Commit AFTER processing<br/>Make consumer idempotent:<br/>- DB unique constraint<br/>- Check offset before process<br/>- Idempotency key in cache"]

    CAUSE -->|"Rebalance during<br/>processing"| FIX3["Commit in onPartitionsRevoked<br/>Use CooperativeSticky<br/>Reduce processing time"]

    CAUSE -->|"At-least-once<br/>semantics"| FIX4["Switch to exactly-once<br/>Use transactions<br/>Or accept + deduplicate"]

    style SYMPTOM fill:#e74c3c,stroke:#c0392b,color:#fff
    style FIX1 fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Quick Diagnostic Commands

```bash
# ─── Cluster Health ───
# List all brokers
docker exec kafka-1 kafka-metadata.sh --snapshot /var/lib/kafka/data/__cluster_metadata-0/00000000000000000000.log --cluster-id MkU3OEVBNTcwNTJENDM2Qg 2>/dev/null | head -20

# ─── Topic Issues ───
# Describe all topics (look for ISR < replicas)
docker exec kafka-1 kafka-topics.sh --bootstrap-server localhost:29092 --describe

# Under-replicated partitions
docker exec kafka-1 kafka-topics.sh --bootstrap-server localhost:29092 --describe --under-replicated-partitions

# ─── Consumer Issues ───
# Describe all consumer groups
docker exec kafka-1 kafka-consumer-groups.sh --bootstrap-server localhost:29092 --describe --all-groups

# Reset consumer group offset (CAREFUL!)
docker exec kafka-1 kafka-consumer-groups.sh --bootstrap-server localhost:29092 \
  --group order-group --topic orders --reset-offsets --to-earliest --execute

# ─── Message Issues ───
# Read latest messages (quick check)
docker exec kafka-1 kafka-console-consumer.sh --bootstrap-server localhost:29092 \
  --topic orders --from-beginning --max-messages 5

# Read from specific offset
docker exec kafka-1 kafka-console-consumer.sh --bootstrap-server localhost:29092 \
  --topic orders --partition 0 --offset 100 --max-messages 5

# ─── Performance ───
# Producer performance test
docker exec kafka-1 kafka-producer-perf-test.sh --topic perf-test \
  --num-records 100000 --record-size 1000 --throughput -1 \
  --producer-props bootstrap.servers=localhost:29092

# Consumer performance test
docker exec kafka-1 kafka-consumer-perf-test.sh --topic perf-test \
  --bootstrap-server localhost:29092 --messages 100000
```
