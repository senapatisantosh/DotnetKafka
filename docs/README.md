# Docs — Apache Kafka with .NET Deep-Dive

Welcome to the detailed documentation. Each file covers one concept in depth with Mermaid diagrams, sequence flows, use cases, and .NET code examples.

## Document Index

### Beginner

| # | Document | Topics |
|---|----------|--------|
| 1 | [01-kafka-fundamentals.md](01-kafka-fundamentals.md) | Commit log, brokers, topics, partitions, offsets, replicas, log segments |
| 2 | [02-kraft-mode.md](02-kraft-mode.md) | KRaft architecture, controller quorum, Raft consensus, ZooKeeper migration |
| 11 | [11-step-by-step-setup.md](11-step-by-step-setup.md) | Prerequisites, Docker start, topic creation, first producer/consumer, CLI tools |

### Intermediate

| # | Document | Topics |
|---|----------|--------|
| 3 | [03-producers-deep-dive.md](03-producers-deep-dive.md) | Producer internals, batching, acks, idempotence, serialization, compression |
| 4 | [04-consumers-deep-dive.md](04-consumers-deep-dive.md) | Consumer groups, rebalancing, offsets, seek, assign vs subscribe, lag |
| 5 | [05-partitioning-and-ordering.md](05-partitioning-and-ordering.md) | Partition strategy, key design, hot partitions, ordering guarantees |
| 12 | [12-azure-servicebus-to-kafka.md](12-azure-servicebus-to-kafka.md) | Service Bus mapping, code comparison, migration checklist |
| 13 | [13-consumer-group-internals.md](13-consumer-group-internals.md) | JoinGroup protocol, heartbeat, generation ID, static membership, assignors |

### Advanced

| # | Document | Topics |
|---|----------|--------|
| 6 | [06-error-handling-and-dlq.md](06-error-handling-and-dlq.md) | Retry patterns, dead letter topics, poison messages, circuit breaker |
| 7 | [07-delivery-guarantees.md](07-delivery-guarantees.md) | At-most/least/exactly-once, transactions, zombie fencing |
| 8 | [08-streaming-and-realtime.md](08-streaming-and-realtime.md) | Stream processing, windowing, joins, backpressure, fraud/IoT pipelines |
| 14 | [14-schema-registry.md](14-schema-registry.md) | Schema Registry, Avro/Protobuf/JSON, compatibility modes, evolution |
| 15 | [15-kafka-connect-and-cdc.md](15-kafka-connect-and-cdc.md) | Kafka Connect, Debezium, CDC, outbox pattern, source/sink connectors |

### Mastery

| # | Document | Topics |
|---|----------|--------|
| 9 | [09-use-cases-and-patterns.md](09-use-cases-and-patterns.md) | Event sourcing, CQRS, saga, outbox, CDC, microservices |
| 10 | [10-production-operations.md](10-production-operations.md) | Monitoring, security, schema evolution, DR, capacity planning |
| 16 | [16-testing-strategies.md](16-testing-strategies.md) | Unit tests, integration tests, Testcontainers, test patterns |
| 17 | [17-dotnet-integration-patterns.md](17-dotnet-integration-patterns.md) | ASP.NET Core, hosted services, health checks, graceful shutdown |
| 18 | [18-topic-design-cookbook.md](18-topic-design-cookbook.md) | E-commerce, IoT, SaaS, event sourcing topic recipes, retention |
| 19 | [19-troubleshooting-runbook.md](19-troubleshooting-runbook.md) | Consumer lag, producer errors, rebalancing, connection issues, duplicates |

### Reference

| # | Document | Topics |
|---|----------|--------|
| 20 | [20-glossary.md](20-glossary.md) | Every Kafka term defined, Service Bus mapping, config quick reference |

## How to Read These Docs

```mermaid
graph TB
    subgraph "Beginner"
        A[01 Fundamentals] --> B[02 KRaft]
        B --> K[11 Setup Guide]
    end
    subgraph "Intermediate"
        K --> C[03 Producers]
        C --> D[04 Consumers]
        D --> E[05 Partitioning]
        E --> L[12 SB Migration]
        E --> M[13 Group Internals]
    end
    subgraph "Advanced"
        M --> F[06 Error Handling]
        F --> G[07 Guarantees]
        G --> H[08 Streaming]
        H --> N[14 Schema Registry]
        N --> O[15 Connect + CDC]
    end
    subgraph "Mastery"
        O --> I[09 Use Cases]
        I --> J[10 Production]
        J --> P[16 Testing]
        P --> Q[17 .NET Patterns]
        Q --> R[18 Topic Cookbook]
        R --> S[19 Troubleshooting]
    end
    subgraph "Reference"
        T[20 Glossary]
    end

    style A fill:#2ecc71,stroke:#27ae60,color:#fff
    style B fill:#2ecc71,stroke:#27ae60,color:#fff
    style K fill:#2ecc71,stroke:#27ae60,color:#fff
    style C fill:#3498db,stroke:#2980b9,color:#fff
    style D fill:#3498db,stroke:#2980b9,color:#fff
    style E fill:#3498db,stroke:#2980b9,color:#fff
    style L fill:#3498db,stroke:#2980b9,color:#fff
    style M fill:#3498db,stroke:#2980b9,color:#fff
    style F fill:#e74c3c,stroke:#c0392b,color:#fff
    style G fill:#e74c3c,stroke:#c0392b,color:#fff
    style H fill:#e74c3c,stroke:#c0392b,color:#fff
    style N fill:#e74c3c,stroke:#c0392b,color:#fff
    style O fill:#e74c3c,stroke:#c0392b,color:#fff
    style I fill:#9b59b6,stroke:#8e44ad,color:#fff
    style J fill:#9b59b6,stroke:#8e44ad,color:#fff
    style P fill:#9b59b6,stroke:#8e44ad,color:#fff
    style Q fill:#9b59b6,stroke:#8e44ad,color:#fff
    style R fill:#9b59b6,stroke:#8e44ad,color:#fff
    style S fill:#9b59b6,stroke:#8e44ad,color:#fff
    style T fill:#1abc9c,stroke:#16a085,color:#fff
```

## Stats

- **20 documents** covering beginner to mastery
- **150+ Mermaid diagrams** (sequence, flow, state, graph)
- **50+ .NET code examples**
- **Complete Azure Service Bus comparison** throughout

> Tip: Each document renders best on GitHub or in any Mermaid-compatible Markdown viewer (VS Code with Mermaid extension, Obsidian, etc.).
