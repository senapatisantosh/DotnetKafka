# 05 — Partitioning & Ordering Strategy

## The Fundamental Rule

```mermaid
graph TB
    RULE["ORDERING IS GUARANTEED ONLY WITHIN A SINGLE PARTITION"]

    RULE --> R1["Messages with the SAME KEY<br/>→ SAME partition<br/>→ ORDERED relative to each other"]
    RULE --> R2["Messages with DIFFERENT KEYS<br/>→ May be on different partitions<br/>→ NO ordering guarantee between them"]
    RULE --> R3["Messages with NULL KEY<br/>→ Round-robin across partitions<br/>→ NO ordering guarantee at all"]

    style RULE fill:#e74c3c,stroke:#c0392b,color:#fff
    style R1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style R2 fill:#f39c12,stroke:#e67e22,color:#fff
    style R3 fill:#3498db,stroke:#2980b9,color:#fff
```

---

## How Partition Assignment Works

```mermaid
sequenceDiagram
    participant P as Producer
    participant Part as Partitioner
    participant Hash as Murmur2 Hash
    participant T as Topic (3 partitions)

    P->>Part: Message(key="customer-123")
    Part->>Hash: hash("customer-123")
    Hash-->>Part: hash = 947382651
    Part->>Part: 947382651 % 3 = 1
    Part->>T: → Partition 1

    P->>Part: Message(key="customer-123")
    Part->>Hash: hash("customer-123")
    Hash-->>Part: hash = 947382651
    Part->>Part: 947382651 % 3 = 1
    Part->>T: → Partition 1 (SAME!)

    P->>Part: Message(key="customer-456")
    Part->>Hash: hash("customer-456")
    Hash-->>Part: hash = 283746591
    Part->>Part: 283746591 % 3 = 0
    Part->>T: → Partition 0 (DIFFERENT)

    P->>Part: Message(key=null)
    Part->>Part: Sticky round-robin
    Part->>T: → Next available partition
```

---

## Partition Key Design Patterns

### Pattern 1: Entity-Based Key

```mermaid
graph TB
    subgraph "Key = CustomerId"
        C1["customer-123"] -->|"All events for this customer"| P0["Partition 0"]
        C1_E1["OrderCreated"] --> C1
        C1_E2["OrderPaid"] --> C1
        C1_E3["OrderShipped"] --> C1

        C2["customer-456"] -->|"All events for this customer"| P1["Partition 1"]
    end

    USE["Use when:<br/>- Customer journey tracking<br/>- Account operations<br/>- User session events<br/><br/>Guarantees: All events for one<br/>customer are processed IN ORDER"]

    style P0 fill:#3498db,stroke:#2980b9,color:#fff
    style P1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style USE fill:#f39c12,stroke:#e67e22,color:#fff
```

### Pattern 2: Aggregate-Based Key

```mermaid
graph TB
    subgraph "Key = OrderId"
        O1["order-789"] --> P0["Partition 0"]
        O1_E1["OrderCreated → P0 offset 0"]
        O1_E2["PaymentReceived → P0 offset 5"]
        O1_E3["OrderShipped → P0 offset 12"]
        O1_E4["OrderDelivered → P0 offset 18"]
        O1_E1 --> O1
        O1_E2 --> O1
        O1_E3 --> O1
        O1_E4 --> O1
    end

    USE["Use when:<br/>- Event sourcing per aggregate<br/>- Order lifecycle tracking<br/>- Transaction processing<br/><br/>Better key distribution than CustomerId<br/>if some customers have many orders"]

    style P0 fill:#3498db,stroke:#2980b9,color:#fff
    style USE fill:#f39c12,stroke:#e67e22,color:#fff
```

### Pattern 3: No Key (Maximum Parallelism)

```mermaid
graph TB
    subgraph "Key = null (Round Robin)"
        M1["Log event 1"] --> P0["Partition 0"]
        M2["Log event 2"] --> P1["Partition 1"]
        M3["Log event 3"] --> P2["Partition 2"]
        M4["Log event 4"] --> P0
        M5["Log event 5"] --> P1
    end

    USE["Use when:<br/>- Logs, metrics, heartbeats<br/>- Order doesn't matter<br/>- Maximum throughput needed<br/><br/>No ordering guarantee at all<br/>Best possible distribution"]

    style P0 fill:#3498db,stroke:#2980b9,color:#fff
    style P1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style P2 fill:#f39c12,stroke:#e67e22,color:#fff
```

### Pattern 4: Composite Key

```mermaid
graph TB
    subgraph "Key = Region + CustomerId"
        K1["US:customer-123"] --> P0["Partition 0<br/>(US customers)"]
        K2["US:customer-456"] --> P0
        K3["EU:customer-789"] --> P1["Partition 1<br/>(EU customers)"]
        K4["AP:customer-012"] --> P2["Partition 2<br/>(APAC customers)"]
    end

    USE["Use when:<br/>- Regional processing<br/>- Tenant isolation<br/>- Priority lanes<br/><br/>Groups related entities together<br/>with regional ordering"]

    style P0 fill:#3498db,stroke:#2980b9,color:#fff
    style P1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style P2 fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## The Hot Partition Problem

```mermaid
graph TB
    subgraph "Problem: Skewed Distribution"
        direction TB
        SK_P["Producer sends orders"]
        SK_K1["Key: ACME-Corp<br/>(80% of traffic)"] --> SK_P0["Partition 0<br/>OVERLOADED<br/>800 msg/s"]
        SK_K2["Key: SmallCo<br/>(10%)"] --> SK_P1["Partition 1<br/>100 msg/s"]
        SK_K3["Key: TinyCo<br/>(10%)"] --> SK_P2["Partition 2<br/>100 msg/s"]
    end

    subgraph "Impact"
        I1["Consumer for P0 is overwhelmed"]
        I2["Consumer lag grows on P0"]
        I3["Other consumers sit idle"]
        I4["End-to-end latency spikes"]
    end

    SK_P0 --> I1 --> I2 --> I3 --> I4

    style SK_P0 fill:#e74c3c,stroke:#c0392b,color:#fff
    style SK_P1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style SK_P2 fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Solutions

```mermaid
graph TB
    subgraph "Solution 1: Salted/Sharded Key"
        S1_K["key = 'ACME-Corp-' + (orderId % 4)"]
        S1_K --> S1_1["ACME-Corp-0 → P0"]
        S1_K --> S1_2["ACME-Corp-1 → P1"]
        S1_K --> S1_3["ACME-Corp-2 → P2"]
        S1_K --> S1_4["ACME-Corp-3 → P0"]
        S1_NOTE["Traffic split across partitions<br/>Ordering per entity LOST"]
    end

    subgraph "Solution 2: Custom Partitioner"
        S2_K["if (isHighVolume)<br/>  partition = hash(key + random) % N<br/>else<br/>  partition = hash(key) % N"]
        S2_NOTE["Spread high-volume keys<br/>Keep ordering for small keys"]
    end

    subgraph "Solution 3: More Partitions"
        S3_K["Increase from 3 → 12 partitions<br/>Same key now has 12 buckets"]
        S3_NOTE["Better distribution naturally<br/>Doesn't solve extreme skew"]
    end

    style S1_NOTE fill:#2ecc71,stroke:#27ae60,color:#fff
    style S2_NOTE fill:#3498db,stroke:#2980b9,color:#fff
    style S3_NOTE fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## How Many Partitions?

```mermaid
flowchart TB
    START["How many partitions?"] --> Q1{What's your target<br/>throughput?}

    Q1 -->|"< 1 MB/s"| A1["3 partitions<br/>(minimum for replication)"]
    Q1 -->|"1-10 MB/s"| A2["6 partitions"]
    Q1 -->|"10-100 MB/s"| A3["12 partitions"]
    Q1 -->|"> 100 MB/s"| A4["30+ partitions"]

    A1 --> Q2{Max consumer<br/>instances?}
    A2 --> Q2
    A3 --> Q2
    A4 --> Q2

    Q2 --> CHECK["Partitions >= max consumers<br/>(extra consumers sit idle)"]

    CHECK --> Q3{Need ordering?}
    Q3 -->|"Yes"| FINAL1["Partitions = max(throughput need, consumer count)<br/>Use meaningful keys"]
    Q3 -->|"No"| FINAL2["Partitions = max(throughput need, consumer count)<br/>Use null keys for best distribution"]

    FINAL1 --> WARN["WARNING:<br/>Once set, you CANNOT reduce partitions<br/>Increasing partitions breaks key ordering<br/>for existing data. Plan ahead!"]

    style A1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style A2 fill:#3498db,stroke:#2980b9,color:#fff
    style A3 fill:#f39c12,stroke:#e67e22,color:#fff
    style A4 fill:#e74c3c,stroke:#c0392b,color:#fff
    style WARN fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Partition Count Formula

```
Partitions = max(
    ceil(target_throughput / per_partition_throughput),
    max_consumer_instances
)

Example:
  Target: 50 MB/s
  Per partition: ~10 MB/s (typical SSD)
  Max consumers: 8

  Partitions = max(ceil(50/10), 8) = max(5, 8) = 8
  Round up to 9 (multiple of replication factor 3)
```

---

## Partition Count Change Impact

```mermaid
graph TB
    subgraph "Before: 3 Partitions"
        B_K1["key=A → hash % 3 = 1 → P1"]
        B_K2["key=B → hash % 3 = 0 → P0"]
        B_K3["key=C → hash % 3 = 2 → P2"]
    end

    subgraph "After: 6 Partitions (INCREASED)"
        A_K1["key=A → hash % 6 = 4 → P4"]
        A_K2["key=B → hash % 6 = 0 → P0"]
        A_K3["key=C → hash % 6 = 2 → P2"]

        A_WARN["key=A MOVED from P1 to P4!<br/>New messages for key=A go to P4<br/>Old messages for key=A remain in P1<br/>ORDERING BROKEN for key=A"]
    end

    style B_K1 fill:#3498db,stroke:#2980b9,color:#fff
    style A_K1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style A_WARN fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Consumers vs Partitions Scaling

```mermaid
graph TB
    subgraph "Scenario 1: Consumers = Partitions (Ideal)"
        S1_P0["P0"] --> S1_C1["Consumer 1"]
        S1_P1["P1"] --> S1_C2["Consumer 2"]
        S1_P2["P2"] --> S1_C3["Consumer 3"]
        S1_NOTE["Each consumer handles exactly 1 partition<br/>Maximum parallelism"]
    end

    subgraph "Scenario 2: Consumers < Partitions"
        S2_P0["P0"] --> S2_C1["Consumer 1<br/>(handles P0 + P1)"]
        S2_P1["P1"] --> S2_C1
        S2_P2["P2"] --> S2_C2["Consumer 2"]
        S2_NOTE["Some consumers handle multiple partitions<br/>Works fine, just less parallelism"]
    end

    subgraph "Scenario 3: Consumers > Partitions (WASTE)"
        S3_P0["P0"] --> S3_C1["Consumer 1"]
        S3_P1["P1"] --> S3_C2["Consumer 2"]
        S3_P2["P2"] --> S3_C3["Consumer 3"]
        S3_C4["Consumer 4<br/>IDLE!"]
        S3_NOTE["Extra consumers sit completely idle<br/>Wasted resources"]
    end

    style S1_NOTE fill:#2ecc71,stroke:#27ae60,color:#fff
    style S2_NOTE fill:#3498db,stroke:#2980b9,color:#fff
    style S3_NOTE fill:#e74c3c,stroke:#c0392b,color:#fff
    style S3_C4 fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## Topic Naming Strategy

```mermaid
graph TB
    subgraph "Naming Convention: domain.entity.event"
        N1["ecommerce.order.created"]
        N2["ecommerce.order.shipped"]
        N3["ecommerce.order.cancelled"]
        N4["ecommerce.payment.processed"]
        N5["ecommerce.payment.refunded"]
        N6["inventory.stock.updated"]
        N7["inventory.stock.reserved"]
        N8["notification.email.sent"]
        N9["notification.sms.sent"]
    end

    subgraph "Infrastructure Topics"
        I1["ecommerce.order.retry<br/>(retry topic)"]
        I2["ecommerce.order.dlq<br/>(dead letter topic)"]
        I3["ecommerce.order.compact<br/>(compacted topic for state)"]
    end

    subgraph "Anti-Patterns (Avoid)"
        BAD1["orders ← too generic"]
        BAD2["topic1 ← meaningless"]
        BAD3["john-test-topic ← personal"]
        BAD4["orders_v2_final_FINAL ← version chaos"]
    end

    style N1 fill:#2ecc71,stroke:#27ae60,color:#fff
    style BAD1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style BAD2 fill:#e74c3c,stroke:#c0392b,color:#fff
    style BAD3 fill:#e74c3c,stroke:#c0392b,color:#fff
    style BAD4 fill:#e74c3c,stroke:#c0392b,color:#fff
```

---

## .NET Code: Custom Partitioner

```csharp
using Confluent.Kafka;

// Custom partitioner that routes VIP customers to a dedicated partition
public class VipPartitioner : IPartitioner
{
    private readonly HashSet<string> _vipCustomers = new()
    {
        "customer-gold-1", "customer-gold-2", "customer-enterprise-1"
    };

    public Partition Partition(
        string topic,
        IntPtr keyData,
        int keyLength,
        IntPtr valData,
        int valLength,
        int partitionCount,
        IntPtr opaque)
    {
        if (keyLength == 0)
            return Partition.Any; // round-robin for null keys

        // Read key bytes
        var keyBytes = new byte[keyLength];
        System.Runtime.InteropServices.Marshal.Copy(keyData, keyBytes, 0, keyLength);
        var key = System.Text.Encoding.UTF8.GetString(keyBytes);

        if (_vipCustomers.Contains(key))
            return new Partition(0); // VIP partition

        // Standard hash for everyone else
        var hash = Murmur2(keyBytes);
        return new Partition((int)(hash % (uint)(partitionCount - 1)) + 1);
    }

    public void Dispose() { }

    private static uint Murmur2(byte[] data)
    {
        const uint seed = 0x9747b28c;
        const uint m = 0x5bd1e995;
        const int r = 24;
        uint h = seed ^ (uint)data.Length;
        int i = 0;
        while (data.Length - i >= 4)
        {
            uint k = BitConverter.ToUInt32(data, i);
            k *= m; k ^= k >> r; k *= m;
            h *= m; h ^= k;
            i += 4;
        }
        switch (data.Length - i)
        {
            case 3: h ^= (uint)data[i + 2] << 16; goto case 2;
            case 2: h ^= (uint)data[i + 1] << 8; goto case 1;
            case 1: h ^= data[i]; h *= m; break;
        }
        h ^= h >> 13; h *= m; h ^= h >> 15;
        return h;
    }
}
```

---

## Use Case: Multi-Tenant SaaS Partitioning

```mermaid
graph TB
    subgraph "Topic: saas.events (12 partitions)"
        P0["P0"]
        P1["P1"]
        P2["P2"]
        P3["P3"]
        P4["P4-P11..."]
    end

    subgraph "Tenants"
        T1["Enterprise Tenant A<br/>key='tenant-A:{userId}'<br/>Gets P0-P3 (hashed)"]
        T2["SMB Tenant B<br/>key='tenant-B:{userId}'<br/>Gets P4-P7 (hashed)"]
        T3["Free Tenant C<br/>key='tenant-C:{userId}'<br/>Gets P8-P11 (hashed)"]
    end

    subgraph "Consumer Groups"
        CG1["tenant-a-processors<br/>4 consumers → P0-P3"]
        CG2["tenant-b-processors<br/>4 consumers → P4-P7"]
        CG3["shared-free-processors<br/>4 consumers → P8-P11"]
    end

    T1 --> P0
    T1 --> P1
    T2 --> P2
    T2 --> P3
    T3 --> P4

    P0 --> CG1
    P1 --> CG1
    P2 --> CG2
    P3 --> CG2
    P4 --> CG3

    style T1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style T2 fill:#3498db,stroke:#2980b9,color:#fff
    style T3 fill:#2ecc71,stroke:#27ae60,color:#fff
```
