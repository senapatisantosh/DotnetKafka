# 16 — Testing Strategies for Kafka Applications

---

## Testing Pyramid for Kafka

```mermaid
graph TB
    subgraph "Testing Pyramid"
        E2E["End-to-End Tests<br/>Real Kafka cluster<br/>Slow, few tests"]
        INT["Integration Tests<br/>Testcontainers + real Kafka<br/>Medium speed, more tests"]
        UNIT["Unit Tests<br/>Mocked producer/consumer<br/>Fast, many tests"]
    end

    E2E --> INT --> UNIT

    style E2E fill:#e74c3c,stroke:#c0392b,color:#fff
    style INT fill:#f39c12,stroke:#e67e22,color:#fff
    style UNIT fill:#2ecc71,stroke:#27ae60,color:#fff
```

---

## Unit Testing — Mock the Kafka Client

```mermaid
graph LR
    subgraph "Unit Test Strategy"
        LOGIC["Your Business Logic"]
        MOCK_P["Mock IProducer"]
        MOCK_C["Mock ConsumeResult"]

        MOCK_C -->|"Inject test data"| LOGIC
        LOGIC -->|"Verify produced messages"| MOCK_P
    end

    NOTE["Test ONLY business logic<br/>No Kafka dependency<br/>Runs in milliseconds"]

    style LOGIC fill:#2ecc71,stroke:#27ae60,color:#fff
    style NOTE fill:#3498db,stroke:#2980b9,color:#fff
```

### .NET Unit Test Example

```csharp
using Confluent.Kafka;
using Moq;
using Xunit;

public class OrderProcessorTests
{
    [Fact]
    public async Task Should_EnrichOrder_And_ProduceToOutputTopic()
    {
        // Arrange: mock producer
        var mockProducer = new Mock<IProducer<string, string>>();
        mockProducer
            .Setup(p => p.ProduceAsync(
                It.IsAny<string>(),
                It.IsAny<Message<string, string>>(),
                It.IsAny<CancellationToken>()))
            .ReturnsAsync(new DeliveryResult<string, string>
            {
                Topic = "enriched-orders",
                Partition = 0,
                Offset = 42
            });

        var processor = new OrderProcessor(mockProducer.Object);

        // Simulate a consumed message
        var input = new ConsumeResult<string, string>
        {
            Message = new Message<string, string>
            {
                Key = "order-123",
                Value = "{\"orderId\":\"order-123\",\"amount\":100}"
            },
            TopicPartitionOffset = new TopicPartitionOffset("orders", 0, 10)
        };

        // Act
        await processor.ProcessAsync(input);

        // Assert: verify producer was called correctly
        mockProducer.Verify(p => p.ProduceAsync(
            "enriched-orders",
            It.Is<Message<string, string>>(m =>
                m.Key == "order-123" &&
                m.Value.Contains("\"category\":")),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }

    [Fact]
    public async Task Should_SendToDLQ_OnInvalidMessage()
    {
        var mockProducer = new Mock<IProducer<string, string>>();
        var processor = new OrderProcessor(mockProducer.Object);

        var invalidInput = new ConsumeResult<string, string>
        {
            Message = new Message<string, string>
            {
                Key = "bad-order",
                Value = "not-valid-json"
            },
            TopicPartitionOffset = new TopicPartitionOffset("orders", 0, 5)
        };

        await processor.ProcessAsync(invalidInput);

        // Should produce to DLQ, not output topic
        mockProducer.Verify(p => p.ProduceAsync(
            "orders.dlq",
            It.IsAny<Message<string, string>>(),
            It.IsAny<CancellationToken>()),
            Times.Once);
    }
}
```

---

## Integration Testing — Testcontainers

```mermaid
sequenceDiagram
    participant TEST as Test Runner
    participant TC as Testcontainers
    participant DOCKER as Docker
    participant KAFKA as Kafka Container
    participant APP as Your App Code

    TEST->>TC: new KafkaContainerBuilder()
    TC->>DOCKER: Pull kafka image
    TC->>DOCKER: Start container (random port)
    DOCKER-->>TC: Container running on port 32789
    TC-->>TEST: Bootstrap: localhost:32789

    TEST->>KAFKA: Create topic "test-orders"
    TEST->>APP: Initialize with bootstrap=localhost:32789

    TEST->>APP: Produce test message
    APP->>KAFKA: ProduceAsync
    TEST->>APP: Consume and process
    APP->>KAFKA: Consume → Process → Produce
    TEST->>KAFKA: Read output topic
    KAFKA-->>TEST: Verify output message

    TEST->>TC: Dispose
    TC->>DOCKER: Stop and remove container
```

### .NET Integration Test with Testcontainers

```csharp
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Testcontainers.Kafka;
using Xunit;

public class KafkaIntegrationTests : IAsyncLifetime
{
    private readonly KafkaContainer _kafkaContainer = new KafkaBuilder()
        .WithImage("confluentinc/cp-kafka:7.7.0")
        .Build();

    private string BootstrapServers => _kafkaContainer.GetBootstrapAddress();

    public async Task InitializeAsync()
    {
        await _kafkaContainer.StartAsync();

        // Create test topics
        var adminConfig = new AdminClientConfig { BootstrapServers = BootstrapServers };
        using var admin = new AdminClientBuilder(adminConfig).Build();
        await admin.CreateTopicsAsync(new[]
        {
            new TopicSpecification { Name = "test-orders", NumPartitions = 3 },
            new TopicSpecification { Name = "test-enriched", NumPartitions = 3 },
            new TopicSpecification { Name = "test-dlq", NumPartitions = 1 }
        });
    }

    public async Task DisposeAsync() => await _kafkaContainer.DisposeAsync();

    [Fact]
    public async Task Producer_Should_WriteToCorrectPartition()
    {
        var config = new ProducerConfig
        {
            BootstrapServers = BootstrapServers,
            Acks = Acks.All
        };

        using var producer = new ProducerBuilder<string, string>(config).Build();

        var result = await producer.ProduceAsync("test-orders",
            new Message<string, string> { Key = "customer-1", Value = "order data" });

        Assert.Equal("test-orders", result.Topic);
        Assert.True(result.Offset >= 0);
    }

    [Fact]
    public async Task Consumer_Should_ReadProducedMessages()
    {
        // Produce
        var prodConfig = new ProducerConfig { BootstrapServers = BootstrapServers };
        using var producer = new ProducerBuilder<string, string>(prodConfig).Build();
        await producer.ProduceAsync("test-orders",
            new Message<string, string> { Key = "k1", Value = "v1" });

        // Consume
        var consConfig = new ConsumerConfig
        {
            BootstrapServers = BootstrapServers,
            GroupId = "test-group-" + Guid.NewGuid(),
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false
        };

        using var consumer = new ConsumerBuilder<string, string>(consConfig).Build();
        consumer.Subscribe("test-orders");

        var result = consumer.Consume(TimeSpan.FromSeconds(10));

        Assert.NotNull(result);
        Assert.Equal("k1", result.Message.Key);
        Assert.Equal("v1", result.Message.Value);
    }

    [Fact]
    public async Task EndToEnd_OrderProcessingPipeline()
    {
        // Setup producer + processor + consumer
        var prodConfig = new ProducerConfig { BootstrapServers = BootstrapServers };
        using var inputProducer = new ProducerBuilder<string, string>(prodConfig).Build();

        // Send order to input topic
        await inputProducer.ProduceAsync("test-orders",
            new Message<string, string>
            {
                Key = "order-1",
                Value = "{\"orderId\":\"order-1\",\"amount\":500}"
            });

        // Run processor (your app code)
        var processor = new OrderProcessor(BootstrapServers);
        await processor.ProcessOneMessage("test-orders", "test-enriched");

        // Verify output
        var consConfig = new ConsumerConfig
        {
            BootstrapServers = BootstrapServers,
            GroupId = "verify-group-" + Guid.NewGuid(),
            AutoOffsetReset = AutoOffsetReset.Earliest
        };
        using var verifier = new ConsumerBuilder<string, string>(consConfig).Build();
        verifier.Subscribe("test-enriched");

        var output = verifier.Consume(TimeSpan.FromSeconds(10));
        Assert.NotNull(output);
        Assert.Contains("order-1", output.Message.Value);
        Assert.Contains("category", output.Message.Value);
    }
}
```

---

## Test Patterns

### Pattern 1: Produce-Consume Round Trip

```mermaid
sequenceDiagram
    participant T as Test
    participant P as Producer
    participant K as Kafka
    participant C as Consumer

    T->>P: Produce known message
    P->>K: Write to topic
    T->>C: Consume with timeout
    K-->>C: Return message
    T->>T: Assert: value matches<br/>Assert: key matches<br/>Assert: headers correct<br/>Assert: partition correct
```

### Pattern 2: Error Path Testing

```mermaid
flowchart TB
    T["Test: Invalid Message"] --> SEND["Produce invalid JSON<br/>to input topic"]
    SEND --> PROCESS["Run processor"]
    PROCESS --> VERIFY_OUT["Verify: nothing on<br/>output topic"]
    PROCESS --> VERIFY_DLQ["Verify: message on<br/>DLQ topic with error headers"]

    style VERIFY_DLQ fill:#e74c3c,stroke:#c0392b,color:#fff
    style VERIFY_OUT fill:#2ecc71,stroke:#27ae60,color:#fff
```

### Pattern 3: Consumer Group Rebalance Test

```mermaid
sequenceDiagram
    participant T as Test
    participant C1 as Consumer 1
    participant C2 as Consumer 2
    participant K as Kafka

    T->>C1: Start (same group)
    T->>T: Wait for stable assignment
    T->>T: Assert: C1 has all partitions

    T->>C2: Start (same group)
    T->>T: Wait for rebalance
    T->>T: Assert: partitions split<br/>between C1 and C2

    T->>C2: Stop
    T->>T: Wait for rebalance
    T->>T: Assert: C1 has all partitions again
```

### Pattern 4: Exactly-Once Verification

```mermaid
sequenceDiagram
    participant T as Test
    participant P as Tx Producer
    participant K as Kafka
    participant C as ReadCommitted Consumer

    T->>P: BeginTransaction
    T->>P: Produce msg A
    T->>P: Produce msg B

    T->>C: Consume (should see nothing)
    Note over C: ReadCommitted: messages invisible

    T->>P: CommitTransaction

    T->>C: Consume (should see A and B)
    T->>T: Assert: both messages visible
    T->>T: Assert: correct order
```

---

## Test Configuration Tips

```mermaid
graph TB
    subgraph "Test-Specific Config"
        TC1["Short timeouts<br/>SessionTimeoutMs = 10000<br/>HeartbeatIntervalMs = 1000<br/>(faster failure detection)"]

        TC2["Unique group IDs<br/>GroupId = 'test-' + Guid.NewGuid()<br/>(prevent test interference)"]

        TC3["AutoOffsetReset = Earliest<br/>(always read from beginning<br/>in fresh test topics)"]

        TC4["Small batches<br/>LingerMs = 0<br/>BatchSize = 1<br/>(immediate send)"]

        TC5["Single partition<br/>NumPartitions = 1<br/>(deterministic ordering<br/>in tests)"]
    end

    style TC1 fill:#3498db,stroke:#2980b9,color:#fff
    style TC2 fill:#2ecc71,stroke:#27ae60,color:#fff
    style TC3 fill:#f39c12,stroke:#e67e22,color:#fff
```
