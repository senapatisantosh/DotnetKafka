# 15 — Kafka Connect & Change Data Capture

> Move data between Kafka and external systems without writing code.

---

## What is Kafka Connect?

```mermaid
graph LR
    subgraph "Source Connectors (Import TO Kafka)"
        DB[(PostgreSQL)]
        FILE["Log Files"]
        S3_SRC["S3 Bucket"]
        API_SRC["REST API"]
    end

    subgraph "Kafka Connect Cluster"
        KC["Kafka Connect<br/>Worker Nodes"]
    end

    subgraph "Kafka"
        TOPICS["Kafka Topics"]
    end

    subgraph "Sink Connectors (Export FROM Kafka)"
        ES[(Elasticsearch)]
        MONGO[(MongoDB)]
        S3_SINK["S3 Bucket"]
        DW[(Data Warehouse)]
    end

    DB --> KC
    FILE --> KC
    S3_SRC --> KC
    API_SRC --> KC
    KC --> TOPICS
    TOPICS --> KC
    KC --> ES
    KC --> MONGO
    KC --> S3_SINK
    KC --> DW

    style KC fill:#e74c3c,stroke:#c0392b,color:#fff
    style TOPICS fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Kafka Connect Architecture

```mermaid
graph TB
    subgraph "Kafka Connect Cluster"
        subgraph "Worker 1"
            W1_T1["Task: postgres-source-0"]
            W1_T2["Task: es-sink-0"]
        end
        subgraph "Worker 2"
            W2_T1["Task: postgres-source-1"]
            W2_T2["Task: es-sink-1"]
        end
        subgraph "Worker 3"
            W3_T1["Task: s3-sink-0"]
        end
    end

    CONFIG["Config Topic<br/>connect-configs<br/>(connector definitions)"]
    OFFSET["Offset Topic<br/>connect-offsets<br/>(source position tracking)"]
    STATUS["Status Topic<br/>connect-status<br/>(task health)"]

    CONFIG --> W1_T1
    OFFSET --> W1_T1
    STATUS --> W1_T1

    style CONFIG fill:#f39c12,stroke:#e67e22,color:#fff
    style OFFSET fill:#3498db,stroke:#2980b9,color:#fff
    style STATUS fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Source vs Sink Connectors

```mermaid
sequenceDiagram
    participant EXT as External System
    participant SRC as Source Connector
    participant K as Kafka Topic
    participant SINK as Sink Connector
    participant TARGET as Target System

    Note over EXT,SRC: Source: External → Kafka
    EXT->>SRC: Poll for changes
    SRC->>SRC: Convert to Kafka records
    SRC->>K: Produce records
    SRC->>SRC: Save source offset<br/>(e.g., DB LSN, file position)

    Note over K,TARGET: Sink: Kafka → External
    K->>SINK: Consume records
    SINK->>SINK: Convert to target format
    SINK->>TARGET: Write to target system
    SINK->>K: Commit Kafka offset
```

---

## Change Data Capture (CDC) with Debezium

```mermaid
graph TB
    subgraph "PostgreSQL"
        TBL["orders table"]
        WAL["Write-Ahead Log (WAL)<br/>Records ALL changes"]
        TBL -->|"INSERT/UPDATE/DELETE"| WAL
    end

    subgraph "Debezium Source Connector"
        DBZ["Debezium<br/>Reads WAL via replication slot"]
        WAL --> DBZ
    end

    subgraph "Kafka Topics (auto-created)"
        T1["dbserver.public.orders<br/>All order changes"]
        T2["dbserver.public.customers<br/>All customer changes"]
        T3["dbserver.public.products<br/>All product changes"]
    end

    DBZ --> T1
    DBZ --> T2
    DBZ --> T3

    subgraph "Consumers"
        SEARCH["Search Indexer<br/>→ Elasticsearch"]
        CACHE["Cache Updater<br/>→ Redis"]
        ANALYTICS["Analytics<br/>→ Snowflake"]
    end

    T1 --> SEARCH
    T1 --> CACHE
    T1 --> ANALYTICS

    style DBZ fill:#e74c3c,stroke:#c0392b,color:#fff
    style WAL fill:#f39c12,stroke:#e67e22,color:#fff
```

### CDC Event Structure

```mermaid
graph TB
    subgraph "Debezium CDC Event"
        subgraph "Key"
            KEY["{'orderId': 789}"]
        end
        subgraph "Value"
            BEFORE["before: {<br/>  'orderId': 789,<br/>  'status': 'pending',<br/>  'amount': 100.00<br/>}"]
            AFTER["after: {<br/>  'orderId': 789,<br/>  'status': 'shipped',<br/>  'amount': 100.00<br/>}"]
            SOURCE["source: {<br/>  'connector': 'postgres',<br/>  'db': 'orders_db',<br/>  'table': 'orders',<br/>  'lsn': 928374650,<br/>  'txId': 5842<br/>}"]
            OP["op: 'u'<br/>c=create, u=update,<br/>d=delete, r=snapshot"]
            TS["ts_ms: 1705312800000"]
        end
    end

    style KEY fill:#3498db,stroke:#2980b9,color:#fff
    style BEFORE fill:#f39c12,stroke:#e67e22,color:#fff
    style AFTER fill:#2ecc71,stroke:#27ae60,color:#fff
    style OP fill:#9b59b6,stroke:#8e44ad,color:#fff
```

---

## Outbox Pattern with Debezium

```mermaid
sequenceDiagram
    participant API as Order API
    participant DB as PostgreSQL
    participant DBZ as Debezium
    participant K as Kafka

    API->>DB: BEGIN TRANSACTION
    API->>DB: INSERT INTO orders (id, data)
    API->>DB: INSERT INTO outbox_events<br/>(aggregate_type='Order',<br/> event_type='OrderCreated',<br/> payload='{...}')
    API->>DB: COMMIT

    Note over DB: Both writes in SAME transaction<br/>= atomic, consistent

    DBZ->>DB: Read WAL changes
    DBZ->>DBZ: Detect outbox_events INSERT
    DBZ->>DBZ: Apply SMT (Single Message Transform)<br/>Extract payload, route to topic

    DBZ->>K: Produce to "orders.events" topic<br/>Key: orderId<br/>Value: event payload

    Note over DB,K: No dual-write problem!<br/>DB and Kafka always consistent
```

### Outbox Connector Configuration

```json
{
  "name": "outbox-connector",
  "config": {
    "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
    "database.hostname": "postgres",
    "database.port": "5432",
    "database.user": "debezium",
    "database.password": "secret",
    "database.dbname": "orders_db",
    "table.include.list": "public.outbox_events",
    "transforms": "outbox",
    "transforms.outbox.type": "io.debezium.transforms.outbox.EventRouter",
    "transforms.outbox.table.fields.additional.placement": "type:header:eventType",
    "transforms.outbox.route.by.field": "aggregate_type",
    "transforms.outbox.route.topic.regex": "(.*)Event",
    "transforms.outbox.route.topic.replacement": "$1.events"
  }
}
```

---

## Common Connectors

```mermaid
graph TB
    subgraph "Source Connectors"
        SC1["Debezium PostgreSQL<br/>CDC from Postgres WAL"]
        SC2["Debezium MySQL<br/>CDC from MySQL binlog"]
        SC3["Debezium SQL Server<br/>CDC from SQL Server CT"]
        SC4["Debezium MongoDB<br/>CDC from oplog/change streams"]
        SC5["FileStream Source<br/>Read from files"]
        SC6["JDBC Source<br/>Poll-based DB reading"]
    end

    subgraph "Sink Connectors"
        SK1["Elasticsearch Sink<br/>Index to Elasticsearch"]
        SK2["S3 Sink<br/>Archive to AWS S3"]
        SK3["JDBC Sink<br/>Write to any JDBC DB"]
        SK4["MongoDB Sink<br/>Write to MongoDB"]
        SK5["Azure Blob Sink<br/>Archive to Azure Storage"]
        SK6["Snowflake Sink<br/>Load to Snowflake DW"]
    end

    style SC1 fill:#e74c3c,stroke:#c0392b,color:#fff
    style SK1 fill:#3498db,stroke:#2980b9,color:#fff
```

---

## Docker Setup with Connect & Debezium

```yaml
# Add to docker-compose.yml
kafka-connect:
  image: debezium/connect:2.7
  container_name: kafka-connect
  ports:
    - "8083:8083"
  environment:
    BOOTSTRAP_SERVERS: kafka-1:29092,kafka-2:29092,kafka-3:29092
    GROUP_ID: connect-cluster
    CONFIG_STORAGE_TOPIC: connect-configs
    OFFSET_STORAGE_TOPIC: connect-offsets
    STATUS_STORAGE_TOPIC: connect-status
    CONFIG_STORAGE_REPLICATION_FACTOR: 3
    OFFSET_STORAGE_REPLICATION_FACTOR: 3
    STATUS_STORAGE_REPLICATION_FACTOR: 3
  depends_on:
    - kafka-1
    - kafka-2
    - kafka-3
  networks:
    - kafka-network
```

### REST API for Connector Management

```bash
# List installed connector plugins
curl http://localhost:8083/connector-plugins | jq

# Create a connector
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connector-config.json

# List running connectors
curl http://localhost:8083/connectors

# Check connector status
curl http://localhost:8083/connectors/my-connector/status | jq

# Pause / Resume / Restart
curl -X PUT http://localhost:8083/connectors/my-connector/pause
curl -X PUT http://localhost:8083/connectors/my-connector/resume
curl -X POST http://localhost:8083/connectors/my-connector/restart

# Delete a connector
curl -X DELETE http://localhost:8083/connectors/my-connector
```

---

## .NET Code: Consuming CDC Events

```csharp
using Confluent.Kafka;
using System.Text.Json;

var consumer = new ConsumerBuilder<string, string>(config).Build();
consumer.Subscribe("dbserver.public.orders");

while (!cts.Token.IsCancellationRequested)
{
    var result = consumer.Consume(TimeSpan.FromSeconds(1));
    if (result == null) continue;

    var cdcEvent = JsonSerializer.Deserialize<DebeziumEvent>(result.Message.Value);

    switch (cdcEvent?.Op)
    {
        case "c": // CREATE
            Console.WriteLine($"New order: {cdcEvent.After}");
            await IndexToElasticsearch(cdcEvent.After);
            break;
        case "u": // UPDATE
            Console.WriteLine($"Updated: {cdcEvent.Before} → {cdcEvent.After}");
            await UpdateElasticsearch(cdcEvent.After);
            break;
        case "d": // DELETE
            Console.WriteLine($"Deleted: {cdcEvent.Before}");
            await DeleteFromElasticsearch(cdcEvent.Before);
            break;
        case "r": // SNAPSHOT (initial read)
            await IndexToElasticsearch(cdcEvent.After);
            break;
    }

    consumer.Commit(result);
}

public class DebeziumEvent
{
    public JsonElement? Before { get; set; }
    public JsonElement? After { get; set; }
    public string Op { get; set; } = "";
    public long TsMs { get; set; }
    public DebeziumSource? Source { get; set; }
}

public class DebeziumSource
{
    public string Connector { get; set; } = "";
    public string Db { get; set; } = "";
    public string Table { get; set; } = "";
    public long Lsn { get; set; }
}
```
