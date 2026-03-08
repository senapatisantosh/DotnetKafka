# 10 — Production Operations

## Production Architecture

```mermaid
graph TB
    subgraph "Load Balancer"
        LB["Application Load Balancer"]
    end

    subgraph "Application Tier"
        APP1["API Server 1<br/>Producer"]
        APP2["API Server 2<br/>Producer"]
        APP3["API Server 3<br/>Producer"]
    end

    subgraph "Kafka Cluster (KRaft)"
        subgraph "Controllers (3 nodes)"
            C1["Controller 1<br/>4 CPU, 8 GB RAM"]
            C2["Controller 2"]
            C3["Controller 3"]
        end
        subgraph "Brokers (6 nodes)"
            B1["Broker 1<br/>16 CPU, 64 GB RAM<br/>2 TB NVMe SSD"]
            B2["Broker 2"]
            B3["Broker 3"]
            B4["Broker 4"]
            B5["Broker 5"]
            B6["Broker 6"]
        end
    end

    subgraph "Consumer Tier"
        CG1["Consumer Group 1<br/>Order Processors (6 instances)"]
        CG2["Consumer Group 2<br/>Analytics Pipeline (6 instances)"]
        CG3["Consumer Group 3<br/>Search Indexer (3 instances)"]
    end

    subgraph "Monitoring"
        PROM["Prometheus"]
        GRAF["Grafana"]
        PD["PagerDuty"]
    end

    LB --> APP1 & APP2 & APP3
    APP1 & APP2 & APP3 --> B1 & B2 & B3
    B1 & B2 & B3 --> CG1 & CG2 & CG3
    B1 --> PROM --> GRAF --> PD

    style C1 fill:#f39c12,stroke:#e67e22,color:#fff
    style B1 fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Monitoring — Key Metrics Dashboard

```mermaid
graph TB
    subgraph "Broker Metrics"
        BM1["Under-Replicated Partitions<br/>Alert: > 0<br/>Meaning: Replication falling behind"]
        BM2["Active Controller Count<br/>Alert: != 1<br/>Meaning: Split brain or no leader"]
        BM3["Request Latency p99<br/>Alert: > 100ms<br/>Meaning: Broker overloaded"]
        BM4["Log Flush Latency<br/>Alert: > 50ms<br/>Meaning: Disk I/O issue"]
        BM5["Network Handler Idle %<br/>Alert: < 20%<br/>Meaning: Network saturated"]
    end

    subgraph "Topic Metrics"
        TM1["Messages In/s<br/>per topic<br/>Track throughput"]
        TM2["Bytes In/Out/s<br/>per broker<br/>Capacity planning"]
        TM3["ISR Shrink/Expand<br/>per partition<br/>Replication stability"]
    end

    subgraph "Consumer Metrics"
        CM1["Consumer Lag<br/>per group/partition<br/>Alert: > 10,000"]
        CM2["Rebalance Rate<br/>per group<br/>Alert: > 5/hour"]
        CM3["Commit Latency<br/>per group<br/>Alert: > 500ms"]
    end

    style BM1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style BM2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style CM1 fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Monitoring Architecture

```mermaid
graph LR
    subgraph "Kafka Cluster"
        BROKER["Brokers<br/>JMX Metrics"]
    end

    subgraph "Collection"
        JMX["JMX Exporter<br/>(sidecar)"]
        EXPORTER["kafka-exporter<br/>(consumer lag)"]
    end

    subgraph "Storage & Visualization"
        PROM["Prometheus<br/>Time-series DB"]
        GRAF["Grafana<br/>Dashboards"]
        ALERT["Alertmanager<br/>→ PagerDuty / Slack"]
    end

    BROKER --> JMX --> PROM
    BROKER --> EXPORTER --> PROM
    PROM --> GRAF
    PROM --> ALERT

    style PROM fill:#e74c3c,stroke:#c0392b,color:#fff
    style GRAF fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Security Configuration

```mermaid
graph TB
    subgraph "Security Layers"
        subgraph "1. Authentication (Who are you?)"
            AUTH_SASL["SASL/PLAIN<br/>Username + password"]
            AUTH_SSL["mTLS<br/>Client certificates"]
            AUTH_SCRAM["SASL/SCRAM<br/>Challenge-response"]
        end

        subgraph "2. Authorization (What can you do?)"
            ACL["ACLs (Access Control Lists)<br/>─────────────<br/>ALLOW user:producer WRITE topic:orders<br/>ALLOW user:consumer READ topic:orders<br/>DENY user:* WRITE topic:audit-log"]
        end

        subgraph "3. Encryption (Protect in transit)"
            TLS["TLS/SSL<br/>All traffic encrypted<br/>Between clients and brokers<br/>Between brokers (inter-broker)"]
        end
    end

    CLIENT["Client"] -->|"TLS"| AUTH_SASL
    AUTH_SASL --> ACL
    ACL -->|"Allowed"| BROKER["Broker"]

    style AUTH_SASL fill:#3498db,stroke:#2980b9,color:#fff
    style ACL fill:#f39c12,stroke:#e67e22,color:#fff
    style TLS fill:#2ecc71,stroke:#27ae60,color:#fff
```

### .NET Client Security Config

```csharp
// SASL/PLAIN with TLS
var config = new ProducerConfig
{
    BootstrapServers = "kafka.prod.example.com:9093",
    SecurityProtocol = SecurityProtocol.SaslSsl,
    SaslMechanism = SaslMechanism.Plain,
    SaslUsername = Environment.GetEnvironmentVariable("KAFKA_USERNAME"),
    SaslPassword = Environment.GetEnvironmentVariable("KAFKA_PASSWORD"),
    SslCaLocation = "/etc/ssl/certs/kafka-ca.pem"
};

// mTLS (mutual TLS)
var mtlsConfig = new ProducerConfig
{
    BootstrapServers = "kafka.prod.example.com:9093",
    SecurityProtocol = SecurityProtocol.Ssl,
    SslCaLocation = "/etc/ssl/certs/ca.pem",
    SslCertificateLocation = "/etc/ssl/certs/client.pem",
    SslKeyLocation = "/etc/ssl/certs/client-key.pem",
    SslKeyPassword = Environment.GetEnvironmentVariable("SSL_KEY_PASSWORD")
};
```

---

## Schema Evolution

```mermaid
graph TB
    subgraph "Schema Registry"
        SR["Confluent Schema Registry<br/>Stores and validates schemas"]
        V1["v1: {orderId, amount}"]
        V2["v2: {orderId, amount, currency}"]
        V3["v3: {orderId, amount, currency, region}"]
        V1 --> V2 --> V3
    end

    subgraph "Compatibility Modes"
        BACK["BACKWARD (default)<br/>New schema can read old data<br/>Can ADD optional fields<br/>Can DELETE fields"]
        FWD["FORWARD<br/>Old schema can read new data<br/>Can DELETE optional fields<br/>Can ADD fields"]
        FULL["FULL<br/>Both backward + forward<br/>Can ADD/DELETE optional fields only"]
        NONE["NONE<br/>No compatibility check<br/>DANGEROUS"]
    end

    style BACK fill:#2ecc71,stroke:#27ae60,color:#fff
    style FWD fill:#3498db,stroke:#2980b9,color:#fff
    style FULL fill:#f39c12,stroke:#e67e22,color:#fff
    style NONE fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Schema Evolution Strategies

```mermaid
sequenceDiagram
    participant OLD as Old Consumer (v1)
    participant NEW as New Producer (v2)
    participant SR as Schema Registry
    participant TOPIC as Kafka Topic

    Note over OLD,TOPIC: Backward Compatible Change

    NEW->>SR: Register schema v2<br/>{orderId, amount, currency}
    SR->>SR: Check: can v2 read v1 data?<br/>Yes (currency is optional)
    SR-->>NEW: Schema ID: 2

    NEW->>TOPIC: Produce with schema v2<br/>{orderId: "O1", amount: 100, currency: "USD"}

    OLD->>TOPIC: Consume message
    OLD->>OLD: Deserialize with v1 schema
    OLD->>OLD: {orderId: "O1", amount: 100}<br/>currency field IGNORED
    Note over OLD: Works fine!<br/>Old consumer ignores new field
```

---

## Performance Tuning

### Producer Tuning

```mermaid
graph TB
    subgraph "Throughput Optimization"
        PT1["batch.size = 131072 (128KB)<br/>Larger batches = fewer requests"]
        PT2["linger.ms = 20-50<br/>Wait longer to fill batches"]
        PT3["compression.type = lz4<br/>Compress batches, reduce network"]
        PT4["buffer.memory = 67108864 (64MB)<br/>More buffering capacity"]
        PT5["max.in.flight = 5<br/>Pipeline multiple requests"]
    end

    subgraph "Latency Optimization"
        PL1["batch.size = 16384 (16KB)<br/>Smaller batches sent sooner"]
        PL2["linger.ms = 0-5<br/>Send immediately"]
        PL3["acks = 1<br/>Don't wait for all replicas"]
        PL4["compression.type = none<br/>Skip compression overhead"]
    end

    style PT1 fill:#3498db,stroke:#2980b9,color:#fff
    style PL1 fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Consumer Tuning

```mermaid
graph TB
    subgraph "Throughput Optimization"
        CT1["fetch.min.bytes = 1048576 (1MB)<br/>Wait for more data per fetch"]
        CT2["fetch.max.wait.ms = 500<br/>Max wait for min bytes"]
        CT3["max.partition.fetch.bytes = 10485760<br/>More data per partition per fetch"]
        CT4["Process in batches<br/>Consume N, then commit once"]
    end

    subgraph "Latency Optimization"
        CL1["fetch.min.bytes = 1<br/>Return immediately with any data"]
        CL2["fetch.max.wait.ms = 100<br/>Short wait time"]
        CL3["Commit after each message<br/>Minimal reprocessing on crash"]
    end

    style CT1 fill:#3498db,stroke:#2980b9,color:#fff
    style CL1 fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Disaster Recovery

### Multi-Datacenter Replication

```mermaid
graph LR
    subgraph "DC 1 (Primary)"
        K1["Kafka Cluster 1<br/>Active"]
        APP1["Applications<br/>Produce + Consume"]
        APP1 --> K1
    end

    subgraph "DC 2 (DR)"
        K2["Kafka Cluster 2<br/>Standby"]
        APP2["Applications<br/>Standby"]
    end

    MM["MirrorMaker 2<br/>Replicates topics<br/>Preserves offsets"]

    K1 -->|"Async replication"| MM --> K2

    subgraph "Failover"
        F1["1. Detect DC1 failure"]
        F2["2. Promote DC2 to active"]
        F3["3. Switch DNS to DC2"]
        F4["4. Consumers resume from<br/>translated offsets"]
        F1 --> F2 --> F3 --> F4
    end

    style K1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style K2 fill:#f39c12,stroke:#e67e22,color:#fff
    style MM fill:#3498db,stroke:#2980b9,color:#fff
```

### Backup Strategy

```mermaid
graph TB
    subgraph "Tier 1: Replication (minutes)"
        REP["Replication Factor = 3<br/>Data on 3 brokers<br/>Survive 2 broker failures"]
    end

    subgraph "Tier 2: MirrorMaker (minutes-hours)"
        MM["Cross-DC replication<br/>Async, near real-time<br/>Survive datacenter failure"]
    end

    subgraph "Tier 3: S3 Archival (hours-days)"
        S3["Kafka Connect S3 Sink<br/>Archive to object storage<br/>Long-term retention<br/>Compliance requirements"]
    end

    subgraph "Recovery Time"
        RT1["Broker failure: seconds (ISR failover)"]
        RT2["DC failure: minutes (MirrorMaker + DNS)"]
        RT3["Data corruption: hours (S3 restore)"]
    end

    style REP fill:#2ecc71,stroke:#27ae60,color:#fff
    style MM fill:#f39c12,stroke:#e67e22,color:#fff
    style S3 fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Capacity Planning

```mermaid
graph TB
    subgraph "Input Parameters"
        I1["Message size: 1 KB avg"]
        I2["Throughput: 10,000 msg/s"]
        I3["Retention: 7 days"]
        I4["Replication factor: 3"]
        I5["Compression ratio: 50%"]
    end

    subgraph "Calculations"
        C1["Raw data rate:<br/>10,000 msg/s × 1 KB = 10 MB/s"]
        C2["With replication:<br/>10 MB/s × 3 = 30 MB/s"]
        C3["Daily storage (pre-compression):<br/>10 MB/s × 86,400s × 3 replicas = 2.6 TB/day"]
        C4["With compression (50%):<br/>2.6 TB × 0.5 = 1.3 TB/day"]
        C5["7-day retention:<br/>1.3 TB × 7 = 9.1 TB total"]
    end

    subgraph "Result"
        R1["Brokers: 3-6 (depending on CPU/network)"]
        R2["Disk per broker: 3-4 TB NVMe SSD"]
        R3["RAM per broker: 32-64 GB<br/>(OS page cache!)"]
        R4["Network: 10 Gbps per broker"]
        R5["Partitions: 30<br/>(10K msg/s ÷ ~500 msg/s per partition)"]
    end

    I1 --> C1
    I2 --> C1
    C1 --> C2
    I4 --> C2
    C2 --> C3
    I5 --> C4
    C3 --> C4
    I3 --> C5
    C4 --> C5
    C5 --> R1 & R2 & R3 & R4 & R5

    style R2 fill:#f39c12,stroke:#e67e22,color:#fff
    style R5 fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Operational Runbook — Common Issues

### Issue 1: Consumer Lag Growing

```mermaid
flowchart TB
    ALERT["Alert: Consumer lag > 10,000"] --> CHECK1{"Is consumer<br/>running?"}

    CHECK1 -->|"No"| FIX1["Restart consumer<br/>Check crash logs"]
    CHECK1 -->|"Yes"| CHECK2{"Processing<br/>speed OK?"}

    CHECK2 -->|"Slow"| CHECK3{"External<br/>dependency<br/>slow?"}
    CHECK2 -->|"Normal"| CHECK4{"Production rate<br/>increased?"}

    CHECK3 -->|"Yes (DB slow)"| FIX2["Fix dependency<br/>or add caching"]
    CHECK3 -->|"No"| FIX3["Profile consumer<br/>Optimize processing"]

    CHECK4 -->|"Yes"| FIX4["Scale consumers<br/>(up to partition count)"]
    CHECK4 -->|"No"| FIX5["Check for rebalancing storms<br/>Increase session.timeout.ms"]

    style ALERT fill:#e74c3c,stroke:#c0392b,color:#fff
    style FIX1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style FIX4 fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Issue 2: Under-Replicated Partitions

```mermaid
flowchart TB
    ALERT["Alert: Under-replicated partitions > 0"] --> CHECK1{"Which broker<br/>is affected?"}

    CHECK1 --> CHECK2{"Broker<br/>responsive?"}

    CHECK2 -->|"No"| FIX1["Restart broker<br/>Check disk/network"]
    CHECK2 -->|"Yes"| CHECK3{"Disk I/O<br/>high?"}

    CHECK3 -->|"Yes"| FIX2["Check disk health<br/>Rebalance partitions<br/>Add more brokers"]
    CHECK3 -->|"No"| CHECK4{"Network<br/>issues?"}

    CHECK4 -->|"Yes"| FIX3["Check network connectivity<br/>Cross-AZ latency"]
    CHECK4 -->|"No"| FIX4["Check broker logs<br/>May need more memory<br/>for page cache"]

    style ALERT fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Production Checklist

```mermaid
graph TB
    subgraph "Before Go-Live"
        PRE1["Replication factor >= 3"]
        PRE2["min.insync.replicas = 2"]
        PRE3["acks = all on producers"]
        PRE4["Idempotence enabled"]
        PRE5["Monitoring + alerts configured"]
        PRE6["DLQ topics created"]
        PRE7["Security (TLS + Auth) enabled"]
        PRE8["Capacity tested with load test"]
        PRE9["Backup strategy defined"]
        PRE10["Runbook documented"]
    end

    style PRE1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style PRE5 fill:#f39c12,stroke:#e67e22,color:#fff
    style PRE7 fill:#e74c3c,stroke:#c0392b,color:#fff
```

| Category | Setting | Dev | Production |
|----------|---------|-----|------------|
| **Durability** | `replication.factor` | 1 | 3 |
| **Durability** | `min.insync.replicas` | 1 | 2 |
| **Producer** | `acks` | 1 | all |
| **Producer** | `enable.idempotence` | false | true |
| **Consumer** | `enable.auto.commit` | true | false |
| **Consumer** | `isolation.level` | read_uncommitted | read_committed |
| **Retention** | `retention.ms` | 1 hour | 7+ days |
| **Security** | `security.protocol` | PLAINTEXT | SASL_SSL |
| **Monitoring** | JMX export | optional | required |
| **Partitions** | count | 1-3 | based on throughput |
