// =============================================================================
// Recipe 3: Advanced Kafka Producer
// =============================================================================
// Topics covered:
//   1. Custom partitioning strategy
//   2. Transactional producer (exactly-once semantics)
//   3. Serialization with JSON
//   4. Message headers and metadata
//   5. Delivery guarantees and callbacks
//
// Azure Service Bus comparison:
//   - Custom partitioning = choosing which session gets a message
//   - Transactions = Service Bus transactions with SendMessageAsync
//   - JSON serialization = same concept in both
// =============================================================================

using System.Text.Json;
using System.Text.Json.Serialization;
using Confluent.Kafka;

const string bootstrapServers = "localhost:9092";

// =============================================================================
// PART 1: Custom Partitioner
// =============================================================================
// In Kafka, YOU can control which partition a message goes to.
// Default: hash(key) % num_partitions
// Custom: implement your own logic for business requirements.

Console.WriteLine("=== Part 1: Custom Partition Strategy ===");
Console.WriteLine();

var partitionConfig = new ProducerConfig
{
    BootstrapServers = bootstrapServers,
    Acks = Acks.All,
    EnableIdempotence = true,
    // Partitioner = Partitioner.Consistent  // Built-in consistent hashing
    // Partitioner = Partitioner.Murmur2     // Matches Java client partitioning
};

using (var producer = new ProducerBuilder<string, string>(partitionConfig).Build())
{
    // Strategy 1: Let Kafka decide (default - uses key hash)
    await producer.ProduceAsync("user-events", new Message<string, string>
    {
        Key = "user-123",  // Same user always goes to same partition
        Value = "{\"event\":\"login\"}"
    });
    Console.WriteLine("Strategy 1: Key-based (automatic) - user-123 -> consistent partition");

    // Strategy 2: Explicit partition targeting
    // Use TopicPartition to send to a specific partition
    await producer.ProduceAsync(
        new TopicPartition("user-events", new Partition(0)),  // Force partition 0
        new Message<string, string>
        {
            Key = "vip-user-456",
            Value = "{\"event\":\"purchase\",\"amount\":9999}"
        });
    Console.WriteLine("Strategy 2: Explicit partition 0 - VIP users get dedicated partition");

    // Strategy 3: Round-robin (null key = distribute evenly)
    for (int i = 0; i < 5; i++)
    {
        await producer.ProduceAsync("user-events", new Message<string, string>
        {
            Key = null!,  // Null key = round-robin across partitions
            Value = $"{{\"event\":\"heartbeat\",\"seq\":{i}}}"
        });
    }
    Console.WriteLine("Strategy 3: Round-robin (null key) - spread across all partitions");
    producer.Flush(TimeSpan.FromSeconds(5));
}

Console.WriteLine();

// =============================================================================
// PART 2: JSON Serialization
// =============================================================================
Console.WriteLine("=== Part 2: JSON Serialization ===");
Console.WriteLine();

var jsonConfig = new ProducerConfig
{
    BootstrapServers = bootstrapServers,
    Acks = Acks.All,
    EnableIdempotence = true
};

// Custom JSON serializer for Kafka
using (var producer = new ProducerBuilder<string, string>(jsonConfig).Build())
{
    var order = new OrderEvent
    {
        OrderId = "ORD-2024-001",
        CustomerId = "CUST-789",
        Items =
        [
            new OrderItem { ProductId = "PROD-A", Quantity = 2, Price = 29.99m },
            new OrderItem { ProductId = "PROD-B", Quantity = 1, Price = 49.99m }
        ],
        TotalAmount = 109.97m,
        CreatedAt = DateTime.UtcNow,
        Status = OrderStatus.Created
    };

    var jsonValue = JsonSerializer.Serialize(order, JsonContext.Default.OrderEvent);

    var result = await producer.ProduceAsync("orders-json", new Message<string, string>
    {
        Key = order.OrderId,
        Value = jsonValue,
        Headers = new Headers
        {
            { "event-type", "OrderCreated"u8.ToArray() },
            { "schema-version", "2"u8.ToArray() },
            { "correlation-id", System.Text.Encoding.UTF8.GetBytes(Guid.NewGuid().ToString()) }
        }
    });

    Console.WriteLine($"Sent JSON order: {order.OrderId}");
    Console.WriteLine($"  Partition: {result.Partition}, Offset: {result.Offset}");
    Console.WriteLine($"  Payload size: {System.Text.Encoding.UTF8.GetByteCount(jsonValue)} bytes");
    producer.Flush(TimeSpan.FromSeconds(5));
}

Console.WriteLine();

// =============================================================================
// PART 3: Transactional Producer (Exactly-Once Semantics)
// =============================================================================
// In Service Bus, you use TransactionScope or ServiceBusTransaction.
// In Kafka, you use InitTransactions + BeginTransaction + CommitTransaction.
Console.WriteLine("=== Part 3: Transactional Producer ===");
Console.WriteLine();

var txnConfig = new ProducerConfig
{
    BootstrapServers = bootstrapServers,
    Acks = Acks.All,
    EnableIdempotence = true,
    // TransactionalId must be unique per producer instance
    // Similar to a transaction scope identifier
    TransactionalId = "order-processor-txn-001",
    // Transaction timeout
    TransactionTimeoutMs = 60000
};

using (var txnProducer = new ProducerBuilder<string, string>(txnConfig).Build())
{
    // Initialize transactions (must be called once before any transaction)
    txnProducer.InitTransactions(TimeSpan.FromSeconds(30));

    try
    {
        // Begin a transaction - all messages within are atomic
        txnProducer.BeginTransaction();

        // Send multiple related messages atomically
        // Either ALL succeed or NONE are visible to consumers
        await txnProducer.ProduceAsync("orders", new Message<string, string>
        {
            Key = "txn-order-001",
            Value = "{\"action\":\"create\",\"orderId\":\"txn-order-001\"}"
        });

        await txnProducer.ProduceAsync("inventory", new Message<string, string>
        {
            Key = "PROD-A",
            Value = "{\"action\":\"reserve\",\"productId\":\"PROD-A\",\"quantity\":2}"
        });

        await txnProducer.ProduceAsync("notifications", new Message<string, string>
        {
            Key = "CUST-789",
            Value = "{\"type\":\"order-confirmation\",\"customerId\":\"CUST-789\"}"
        });

        // Commit - all 3 messages become visible atomically
        txnProducer.CommitTransaction();
        Console.WriteLine("Transaction committed: order + inventory + notification");
    }
    catch (Exception ex)
    {
        // Abort - none of the messages become visible
        txnProducer.AbortTransaction();
        Console.WriteLine($"Transaction aborted: {ex.Message}");
    }
}

Console.WriteLine();

// =============================================================================
// PART 4: Fire-and-Forget with Delivery Callbacks
// =============================================================================
Console.WriteLine("=== Part 4: Async Produce with Callbacks ===");
Console.WriteLine();

var asyncConfig = new ProducerConfig
{
    BootstrapServers = bootstrapServers,
    Acks = Acks.All,
    EnableIdempotence = true,
    LingerMs = 10,
    BatchSize = 32768,
    QueueBufferingMaxMessages = 100000
};

using (var asyncProducer = new ProducerBuilder<string, string>(asyncConfig).Build())
{
    var deliveredCount = 0;
    var failedCount = 0;

    for (int i = 0; i < 100; i++)
    {
        // Produce() is non-blocking (fire-and-forget with callback)
        // This is much faster than ProduceAsync() for high throughput
        asyncProducer.Produce("high-throughput-events",
            new Message<string, string>
            {
                Key = $"evt-{i}",
                Value = $"{{\"seq\":{i},\"ts\":\"{DateTime.UtcNow:O}\"}}"
            },
            deliveryReport =>
            {
                if (deliveryReport.Error.IsError)
                {
                    Interlocked.Increment(ref failedCount);
                    Console.WriteLine($"  FAILED: {deliveryReport.Error.Reason}");
                }
                else
                {
                    Interlocked.Increment(ref deliveredCount);
                }
            });
    }

    // Wait for all callbacks to complete
    asyncProducer.Flush(TimeSpan.FromSeconds(10));
    Console.WriteLine($"Results: {deliveredCount} delivered, {failedCount} failed");
}

Console.WriteLine();
Console.WriteLine("Key Advanced Concepts Demonstrated:");
Console.WriteLine("  1. Custom partitioning  = control message routing");
Console.WriteLine("  2. JSON serialization    = structured message payloads");
Console.WriteLine("  3. Transactions          = atomic multi-topic writes");
Console.WriteLine("  4. Async callbacks       = high-throughput fire-and-forget");
Console.WriteLine("  5. Message headers       = metadata without changing payload");

// =============================================================================
// Supporting Types
// =============================================================================
public record OrderEvent
{
    public string OrderId { get; init; } = "";
    public string CustomerId { get; init; } = "";
    public List<OrderItem> Items { get; init; } = [];
    public decimal TotalAmount { get; init; }
    public DateTime CreatedAt { get; init; }
    public OrderStatus Status { get; init; }
}

public record OrderItem
{
    public string ProductId { get; init; } = "";
    public int Quantity { get; init; }
    public decimal Price { get; init; }
}

public enum OrderStatus
{
    Created,
    Processing,
    Shipped,
    Delivered,
    Cancelled
}

[JsonSerializable(typeof(OrderEvent))]
internal partial class JsonContext : JsonSerializerContext;
