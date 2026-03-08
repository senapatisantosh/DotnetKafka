# 17 — .NET Integration Patterns

> Production-grade patterns for using Kafka in ASP.NET Core, Background Services, and microservices.

---

## Pattern 1: ASP.NET Core + Hosted Service

```mermaid
graph TB
    subgraph "ASP.NET Core Application"
        API["REST API Controllers<br/>(Inject IProducer)"]
        HS["BackgroundService<br/>(Kafka Consumer Loop)"]
        DI["DI Container<br/>IProducer singleton<br/>IConsumer per hosted service"]
    end

    subgraph "Kafka Cluster"
        T1["orders topic"]
        T2["enriched-orders topic"]
    end

    API -->|"ProduceAsync"| T1
    T1 -->|"Consume"| HS
    HS -->|"ProduceAsync"| T2

    style API fill:#3498db,stroke:#2980b9,color:#fff
    style HS fill:#2ecc71,stroke:#27ae60,color:#fff
    style DI fill:#f39c12,stroke:#e67e22,color:#fff
```

### Registration in Program.cs

```csharp
// Program.cs
var builder = WebApplication.CreateBuilder(args);

// Register Kafka Producer as singleton (thread-safe)
builder.Services.AddSingleton<IProducer<string, string>>(sp =>
{
    var config = new ProducerConfig
    {
        BootstrapServers = builder.Configuration["Kafka:BootstrapServers"],
        Acks = Acks.All,
        EnableIdempotence = true,
        LingerMs = 5,
        CompressionType = CompressionType.Snappy
    };
    return new ProducerBuilder<string, string>(config)
        .SetErrorHandler((_, e) => Console.WriteLine($"Producer error: {e.Reason}"))
        .Build();
});

// Register consumer as hosted background service
builder.Services.AddHostedService<OrderConsumerService>();

var app = builder.Build();

// Graceful shutdown: flush producer
app.Lifetime.ApplicationStopping.Register(() =>
{
    var producer = app.Services.GetRequiredService<IProducer<string, string>>();
    producer.Flush(TimeSpan.FromSeconds(10));
    producer.Dispose();
});
```

### Hosted Consumer Service

```csharp
public class OrderConsumerService : BackgroundService
{
    private readonly IConsumer<string, string> _consumer;
    private readonly ILogger<OrderConsumerService> _logger;

    public OrderConsumerService(
        IConfiguration config,
        ILogger<OrderConsumerService> logger)
    {
        _logger = logger;
        var consumerConfig = new ConsumerConfig
        {
            BootstrapServers = config["Kafka:BootstrapServers"],
            GroupId = "order-processor",
            AutoOffsetReset = AutoOffsetReset.Earliest,
            EnableAutoCommit = false,
            PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky
        };
        _consumer = new ConsumerBuilder<string, string>(consumerConfig)
            .SetPartitionsAssignedHandler((c, p) =>
                _logger.LogInformation("Assigned: {Partitions}", string.Join(",", p)))
            .SetPartitionsRevokedHandler((c, p) =>
                _logger.LogInformation("Revoked: {Partitions}", string.Join(",", p)))
            .Build();
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        _consumer.Subscribe("orders");
        _logger.LogInformation("Order consumer started");

        await Task.Yield(); // Don't block startup

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                var result = _consumer.Consume(TimeSpan.FromSeconds(1));
                if (result == null) continue;

                await ProcessOrder(result);
                _consumer.Commit(result);
            }
            catch (ConsumeException ex)
            {
                _logger.LogError(ex, "Consume error: {Reason}", ex.Error.Reason);
            }
        }

        _consumer.Close();
    }

    private Task ProcessOrder(ConsumeResult<string, string> result)
    {
        _logger.LogInformation(
            "Processing order: {Key} from P{Partition}@{Offset}",
            result.Message.Key,
            result.Partition.Value,
            result.Offset.Value);
        return Task.CompletedTask;
    }
}
```

### API Controller with Producer

```csharp
[ApiController]
[Route("api/[controller]")]
public class OrdersController : ControllerBase
{
    private readonly IProducer<string, string> _producer;

    public OrdersController(IProducer<string, string> producer)
    {
        _producer = producer;
    }

    [HttpPost]
    public async Task<IActionResult> CreateOrder([FromBody] CreateOrderRequest request)
    {
        var orderId = Guid.NewGuid().ToString();
        var orderEvent = JsonSerializer.Serialize(new
        {
            orderId,
            request.CustomerId,
            request.Items,
            request.Amount,
            createdAt = DateTime.UtcNow
        });

        var result = await _producer.ProduceAsync("orders",
            new Message<string, string>
            {
                Key = request.CustomerId,  // Partition by customer
                Value = orderEvent,
                Headers = new Headers
                {
                    { "event-type", "OrderCreated"u8.ToArray() },
                    { "source", "orders-api"u8.ToArray() }
                }
            });

        return Accepted(new
        {
            orderId,
            partition = result.Partition.Value,
            offset = result.Offset.Value,
            status = "accepted"
        });
    }
}
```

---

## Pattern 2: Worker Service (Dedicated Consumer)

```mermaid
graph TB
    subgraph "Kubernetes Deployment"
        subgraph "Worker Pod 1"
            W1["Worker Service<br/>Consumer: P0, P1"]
        end
        subgraph "Worker Pod 2"
            W2["Worker Service<br/>Consumer: P2, P3"]
        end
        subgraph "Worker Pod 3"
            W3["Worker Service<br/>Consumer: P4, P5"]
        end
    end

    subgraph "Kafka"
        T["orders topic<br/>6 partitions"]
    end

    T --> W1
    T --> W2
    T --> W3

    HPA["Horizontal Pod Autoscaler<br/>Scale up to 6 pods max<br/>(= partition count)"]

    style W1 fill:#3498db,stroke:#2980b9,color:#fff
    style W2 fill:#3498db,stroke:#2980b9,color:#fff
    style W3 fill:#3498db,stroke:#2980b9,color:#fff
    style HPA fill:#f39c12,stroke:#e67e22,color:#fff
```

---

## Pattern 3: Health Checks

```mermaid
flowchart TB
    HC["ASP.NET Health Check<br/>/health endpoint"] --> KC{"Kafka Producer<br/>can produce?"}
    KC -->|"Yes"| HEALTHY["Healthy ✓"]
    KC -->|"No (timeout)"| UNHEALTHY["Unhealthy ✗"]

    HC --> CC{"Consumer<br/>lag acceptable?"}
    CC -->|"Lag < 10000"| HEALTHY
    CC -->|"Lag > 10000"| DEGRADED["Degraded ⚠"]

    HEALTHY --> K8S["Kubernetes:<br/>Pod stays running"]
    UNHEALTHY --> K8S_RESTART["Kubernetes:<br/>Restart pod"]
    DEGRADED --> K8S_ALERT["Alert:<br/>Scale up consumers"]

    style HEALTHY fill:#2ecc71,stroke:#27ae60,color:#fff
    style UNHEALTHY fill:#e74c3c,stroke:#c0392b,color:#fff
    style DEGRADED fill:#f39c12,stroke:#e67e22,color:#fff
```

### Health Check Implementation

```csharp
public class KafkaHealthCheck : IHealthCheck
{
    private readonly IProducer<string, string> _producer;

    public KafkaHealthCheck(IProducer<string, string> producer)
    {
        _producer = producer;
    }

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken ct = default)
    {
        try
        {
            // Test produce to a health-check topic
            var result = await _producer.ProduceAsync(
                "__health-check",
                new Message<string, string>
                {
                    Key = "health",
                    Value = DateTime.UtcNow.ToString("O")
                });

            return HealthCheckResult.Healthy(
                $"Kafka OK. Produced to P{result.Partition}@{result.Offset}");
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy("Kafka unreachable", ex);
        }
    }
}

// Register in Program.cs
builder.Services.AddHealthChecks()
    .AddCheck<KafkaHealthCheck>("kafka");
```

---

## Pattern 4: Typed Message Wrapper

```mermaid
graph LR
    subgraph "Message Envelope"
        ENV["KafkaEnvelope<T><br/>─────────────<br/>EventType: string<br/>EventId: Guid<br/>Timestamp: DateTime<br/>Source: string<br/>CorrelationId: string<br/>Payload: T"]
    end

    P["Producer"] -->|"Serialize envelope"| K["Kafka"]
    K -->|"Deserialize envelope"| C["Consumer"]
    C -->|"Route by EventType"| H["Handler<T>"]

    style ENV fill:#3498db,stroke:#2980b9,color:#fff
```

```csharp
public class KafkaEnvelope<T>
{
    public string EventType { get; init; } = typeof(T).Name;
    public Guid EventId { get; init; } = Guid.NewGuid();
    public DateTime Timestamp { get; init; } = DateTime.UtcNow;
    public string Source { get; init; } = "";
    public string CorrelationId { get; init; } = "";
    public T Payload { get; init; } = default!;
}

// Produce with envelope
var envelope = new KafkaEnvelope<OrderCreated>
{
    Source = "orders-api",
    CorrelationId = HttpContext.TraceIdentifier,
    Payload = new OrderCreated(orderId, customerId, amount)
};

await producer.ProduceAsync("orders", new Message<string, string>
{
    Key = customerId,
    Value = JsonSerializer.Serialize(envelope)
});

// Consume with routing
var raw = consumer.Consume();
var envelope = JsonSerializer.Deserialize<KafkaEnvelope<JsonElement>>(raw.Message.Value);

switch (envelope.EventType)
{
    case "OrderCreated":
        var payload = envelope.Payload.Deserialize<OrderCreated>();
        await HandleOrderCreated(payload, envelope.CorrelationId);
        break;
    case "OrderShipped":
        var shipped = envelope.Payload.Deserialize<OrderShipped>();
        await HandleOrderShipped(shipped, envelope.CorrelationId);
        break;
}
```

---

## Pattern 5: Graceful Shutdown

```mermaid
sequenceDiagram
    participant K8S as Kubernetes
    participant APP as .NET App
    participant PROD as Producer
    participant CON as Consumer
    participant GC as Group Coordinator

    K8S->>APP: SIGTERM
    APP->>APP: ApplicationStopping event
    APP->>CON: Cancel consume loop
    CON->>CON: Stop consuming
    CON->>GC: Commit final offsets
    CON->>GC: LeaveGroup (clean)
    Note over GC: Immediate rebalance<br/>(no session timeout wait)
    APP->>PROD: Flush(timeout: 10s)
    PROD->>PROD: Send buffered messages
    APP->>PROD: Dispose
    APP->>CON: Close + Dispose
    APP->>K8S: Exit 0
```

```csharp
// In BackgroundService
protected override async Task ExecuteAsync(CancellationToken stoppingToken)
{
    _consumer.Subscribe("orders");

    try
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var result = _consumer.Consume(stoppingToken);
            // ... process
        }
    }
    catch (OperationCanceledException)
    {
        _logger.LogInformation("Shutting down gracefully...");
    }
    finally
    {
        _consumer.Close(); // Triggers clean LeaveGroup
        _logger.LogInformation("Consumer closed");
    }
}
```

---

## Configuration Best Practices

```mermaid
graph TB
    subgraph "appsettings.json"
        CFG["Kafka: {<br/>  BootstrapServers: 'localhost:9092'<br/>  Producer: {<br/>    Acks: 'All'<br/>    EnableIdempotence: true<br/>    LingerMs: 5<br/>  }<br/>  Consumer: {<br/>    GroupId: 'order-processor'<br/>    AutoOffsetReset: 'Earliest'<br/>    EnableAutoCommit: false<br/>  }<br/>}"]
    end

    subgraph "Environment Variables (override in production)"
        ENV["KAFKA__BOOTSTRAPSERVERS=kafka:9092<br/>KAFKA__PRODUCER__ACKS=All<br/>KAFKA__CONSUMER__GROUPID=order-processor"]
    end

    subgraph "Secrets (never in config files)"
        SEC["KAFKA__SASLUSERNAME → Key Vault<br/>KAFKA__SASLPASSWORD → Key Vault"]
    end

    style CFG fill:#3498db,stroke:#2980b9,color:#fff
    style ENV fill:#f39c12,stroke:#e67e22,color:#fff
    style SEC fill:#e74c3c,stroke:#c0392b,color:#fff
```
