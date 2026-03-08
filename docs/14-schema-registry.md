# 14 — Schema Registry & Serialization

> How to enforce data contracts between producers and consumers.

---

## The Problem: Schema Drift

```mermaid
sequenceDiagram
    participant P1 as Producer v1
    participant T as orders topic
    participant P2 as Producer v2 (new dev)
    participant C as Consumer

    P1->>T: {"orderId":"O1","amount":100}
    C->>T: Consume → OK ✓

    P2->>T: {"order_id":"O2","total":200,"currency":"USD"}
    Note over P2: Different field names!

    C->>T: Consume → CRASH ✗
    Note over C: Expected "orderId" got "order_id"<br/>Expected "amount" got "total"<br/>No schema enforcement!
```

---

## The Solution: Schema Registry

```mermaid
graph TB
    subgraph "Schema Registry (Confluent)"
        SR["Schema Registry Service<br/>http://localhost:8081"]
        STORE["Schema Store<br/>Versioned schemas per subject"]
        COMPAT["Compatibility Checker<br/>Validates new schemas"]
    end

    subgraph "Producer"
        P_SER["Serializer"]
        P_SER -->|"1. Register/lookup schema"| SR
        SR -->|"2. Return schema ID"| P_SER
        P_SER -->|"3. Serialize: [magic][schemaId][data]"| TOPIC["Kafka Topic"]
    end

    subgraph "Consumer"
        TOPIC -->|"4. Read message"| C_DES["Deserializer"]
        C_DES -->|"5. Extract schema ID"| SR
        SR -->|"6. Return schema"| C_DES
        C_DES -->|"7. Deserialize using schema"| APP["Application"]
    end

    style SR fill:#e74c3c,stroke:#c0392b,color:#fff
    style COMPAT fill:#f39c12,stroke:#e67e22,color:#fff
```

### Wire Format

```mermaid
graph LR
    subgraph "Kafka Message Value (bytes)"
        B0["Byte 0<br/>Magic: 0x00"]
        B1["Bytes 1-4<br/>Schema ID: 42"]
        B2["Bytes 5+<br/>Serialized payload<br/>(Avro/Protobuf/JSON)"]

        B0 --> B1 --> B2
    end

    style B0 fill:#95a5a6,stroke:#7f8c8d,color:#fff
    style B1 fill:#3498db,stroke:#2980b9,color:#fff
    style B2 fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Compatibility Modes

```mermaid
graph TB
    subgraph "BACKWARD (Default)"
        BK["New schema can read OLD data<br/>─────────────<br/>CAN add optional fields (with defaults)<br/>CAN delete fields<br/>CANNOT add required fields<br/>CANNOT change field types"]
        BK_USE["Use when: consumers upgrade first<br/>Old data still readable"]
    end

    subgraph "FORWARD"
        FW["Old schema can read NEW data<br/>─────────────<br/>CAN add fields<br/>CAN delete optional fields<br/>CANNOT delete required fields<br/>CANNOT change field types"]
        FW_USE["Use when: producers upgrade first<br/>New data readable by old consumers"]
    end

    subgraph "FULL"
        FL["Both backward + forward<br/>─────────────<br/>CAN add/delete optional fields only<br/>Most restrictive<br/>Safest for independent deployments"]
        FL_USE["Use when: producers and consumers<br/>deploy independently"]
    end

    subgraph "NONE"
        NN["No compatibility check<br/>─────────────<br/>Any change allowed<br/>DANGEROUS<br/>Can break consumers"]
        NN_USE["Use when: development only"]
    end

    style BK fill:#2ecc71,stroke:#27ae60,color:#fff
    style FW fill:#3498db,stroke:#2980b9,color:#fff
    style FL fill:#f39c12,stroke:#e67e22,color:#fff
    style NN fill:#e74c3c,stroke:#c0392b,color:#fff
```

### Evolution Examples

```mermaid
sequenceDiagram
    participant DEV as Developer
    participant SR as Schema Registry
    participant COMPAT as Compatibility Check

    Note over DEV,COMPAT: BACKWARD compatibility mode

    DEV->>SR: Register v1: {orderId, amount}
    SR-->>DEV: Schema ID: 1 ✓

    DEV->>SR: Register v2: {orderId, amount, currency="USD"}
    SR->>COMPAT: Can v2 read v1 data?
    COMPAT-->>SR: YES (currency has default "USD")
    SR-->>DEV: Schema ID: 2 ✓

    DEV->>SR: Register v3: {orderId, amount, currency, region}
    SR->>COMPAT: Can v3 read v2 data?
    Note over COMPAT: "region" has NO default!
    COMPAT-->>SR: NO! Required field without default
    SR-->>DEV: REJECTED ✗ (incompatible change)

    DEV->>SR: Register v3: {orderId, amount, currency, region="unknown"}
    SR->>COMPAT: Can v3 read v2 data?
    COMPAT-->>SR: YES (region has default "unknown")
    SR-->>DEV: Schema ID: 3 ✓
```

---

## Serialization Formats Compared

```mermaid
graph TB
    subgraph "JSON Schema"
        JSON["Human readable<br/>Self-describing<br/>Largest size<br/>Slowest serialization<br/><br/>Good for: debugging, small volume"]
    end

    subgraph "Apache Avro"
        AVRO["Binary format<br/>Schema required for read/write<br/>Compact (no field names in data)<br/>Best schema evolution<br/><br/>Good for: most Kafka use cases"]
    end

    subgraph "Protocol Buffers"
        PROTO["Binary format<br/>Schema (.proto files)<br/>Very compact<br/>Cross-language (gRPC)<br/><br/>Good for: multi-language systems"]
    end

    subgraph "Size Comparison (same order event)"
        S_JSON["JSON: 245 bytes"]
        S_AVRO["Avro: 48 bytes (80% smaller)"]
        S_PROTO["Protobuf: 52 bytes (79% smaller)"]
    end

    style JSON fill:#f39c12,stroke:#e67e22,color:#fff
    style AVRO fill:#2ecc71,stroke:#27ae60,color:#fff
    style PROTO fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Docker Setup with Schema Registry

```yaml
# Add to docker-compose.yml
schema-registry:
  image: confluentinc/cp-schema-registry:7.7.0
  hostname: schema-registry
  container_name: schema-registry
  ports:
    - "8081:8081"
  environment:
    SCHEMA_REGISTRY_HOST_NAME: schema-registry
    SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS: kafka-1:29092,kafka-2:29092,kafka-3:29092
    SCHEMA_REGISTRY_LISTENERS: http://0.0.0.0:8081
  depends_on:
    - kafka-1
    - kafka-2
    - kafka-3
  networks:
    - kafka-network
```

---

## .NET Code: JSON Schema Serialization

```csharp
using Confluent.Kafka;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;

// Schema Registry client
var schemaRegistryConfig = new SchemaRegistryConfig
{
    Url = "http://localhost:8081"
};
using var schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryConfig);

// Producer with JSON Schema serialization
var producerConfig = new ProducerConfig
{
    BootstrapServers = "localhost:9092",
    Acks = Acks.All,
    EnableIdempotence = true
};

using var producer = new ProducerBuilder<string, OrderEvent>(producerConfig)
    .SetValueSerializer(new JsonSerializer<OrderEvent>(
        schemaRegistry,
        new JsonSerializerConfig
        {
            AutoRegisterSchemas = true,
            SubjectNameStrategy = SubjectNameStrategy.Topic
        }))
    .Build();

// Produce with schema validation
await producer.ProduceAsync("orders", new Message<string, OrderEvent>
{
    Key = "order-123",
    Value = new OrderEvent
    {
        OrderId = "order-123",
        CustomerId = "customer-456",
        Amount = 99.99m,
        Currency = "USD",
        CreatedAt = DateTime.UtcNow
    }
});

// Consumer with JSON Schema deserialization
using var consumer = new ConsumerBuilder<string, OrderEvent>(consumerConfig)
    .SetValueDeserializer(new JsonDeserializer<OrderEvent>())
    .Build();

consumer.Subscribe("orders");
var result = consumer.Consume();
Console.WriteLine($"Order: {result.Message.Value.OrderId}, Amount: {result.Message.Value.Amount}");

// Schema-enforced type
public class OrderEvent
{
    public string OrderId { get; set; } = "";
    public string CustomerId { get; set; } = "";
    public decimal Amount { get; set; }
    public string Currency { get; set; } = "USD";
    public DateTime CreatedAt { get; set; }
}
```

---

## Subject Naming Strategies

```mermaid
graph TB
    subgraph "TopicName Strategy (default)"
        TNS["Subject = {topic}-value<br/>Subject = {topic}-key<br/><br/>orders-value → schema for order values<br/>orders-key → schema for order keys<br/><br/>One schema per topic"]
    end

    subgraph "RecordName Strategy"
        RNS["Subject = {fully.qualified.class.name}<br/><br/>com.example.OrderEvent → schema<br/>com.example.PaymentEvent → schema<br/><br/>One schema per type (shared across topics)"]
    end

    subgraph "TopicRecordName Strategy"
        TRNS["Subject = {topic}-{record.name}<br/><br/>orders-OrderEvent → schema<br/>payments-PaymentEvent → schema<br/><br/>Schema per type per topic"]
    end

    style TNS fill:#2ecc71,stroke:#27ae60,color:#fff
    style RNS fill:#3498db,stroke:#2980b9,color:#fff
    style TRNS fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Schema Registry REST API

```bash
# List all subjects
curl http://localhost:8081/subjects

# Get latest schema for a subject
curl http://localhost:8081/subjects/orders-value/versions/latest

# Register a new schema
curl -X POST http://localhost:8081/subjects/orders-value/versions \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema": "{\"type\":\"object\",\"properties\":{\"orderId\":{\"type\":\"string\"}}}"}'

# Check compatibility before registering
curl -X POST http://localhost:8081/compatibility/subjects/orders-value/versions/latest \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"schema": "{\"type\":\"object\",\"properties\":{\"orderId\":{\"type\":\"string\"},\"amount\":{\"type\":\"number\"}}}"}'

# Get compatibility level
curl http://localhost:8081/config/orders-value

# Set compatibility level
curl -X PUT http://localhost:8081/config/orders-value \
  -H "Content-Type: application/vnd.schemaregistry.v1+json" \
  -d '{"compatibility": "FULL"}'
```
