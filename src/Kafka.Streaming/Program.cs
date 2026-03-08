// =============================================================================
// Recipe 6: Real-Time Streaming Pipeline
// =============================================================================
// Topics covered:
//   1. Consume-Transform-Produce pattern (read → process → write)
//   2. Windowed aggregation (count events per time window)
//   3. Stream joining (combine data from multiple topics)
//   4. Exactly-once stream processing
//   5. Stateful processing with local state
//
// Azure Service Bus comparison:
//   - Service Bus doesn't have native streaming
//   - You'd use Azure Stream Analytics or Azure Functions for this
//   - Kafka's consume-produce pattern is like chaining Service Bus queues
//     but built into the same system
// =============================================================================

using System.Collections.Concurrent;
using System.Text.Json;
using System.Text.Json.Serialization;
using Confluent.Kafka;

const string bootstrapServers = "localhost:9092";

// =============================================================================
// PART 1: Consume-Transform-Produce (Stream Processing)
// =============================================================================
// Pattern: Read from topic A → Transform → Write to topic B
// This is the fundamental streaming pattern in Kafka
Console.WriteLine("=== Part 1: Consume-Transform-Produce ===");
Console.WriteLine();

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = "stream-processor-group",
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false,
    IsolationLevel = IsolationLevel.ReadCommitted
};

var producerConfig = new ProducerConfig
{
    BootstrapServers = bootstrapServers,
    Acks = Acks.All,
    EnableIdempotence = true,
    TransactionalId = "stream-processor-txn"
};

using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
using var producer = new ProducerBuilder<string, string>(producerConfig).Build();

// Initialize transactional producer for exactly-once
producer.InitTransactions(TimeSpan.FromSeconds(30));

consumer.Subscribe("raw-orders");
Console.WriteLine("Stream processor started: raw-orders -> enriched-orders");

var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

// Track processing stats
var processedCount = 0;
var startTime = DateTime.UtcNow;

try
{
    while (!cts.Token.IsCancellationRequested)
    {
        var result = consumer.Consume(TimeSpan.FromSeconds(1));
        if (result == null) continue;

        try
        {
            // Begin transaction for exactly-once processing
            producer.BeginTransaction();

            // TRANSFORM: Enrich the raw order
            var rawOrder = JsonSerializer.Deserialize(
                result.Message.Value, StreamJsonContext.Default.RawOrder);
            if (rawOrder == null) continue;

            var enrichedOrder = new EnrichedOrder
            {
                OrderId = rawOrder.OrderId,
                CustomerId = rawOrder.CustomerId,
                Amount = rawOrder.Amount,
                // Enrichment: add computed fields
                Category = CategorizeAmount(rawOrder.Amount),
                Region = LookupRegion(rawOrder.CustomerId),
                ProcessedAt = DateTime.UtcNow,
                SourcePartition = result.Partition.Value,
                SourceOffset = result.Offset.Value
            };

            // PRODUCE to enriched topic
            await producer.ProduceAsync("enriched-orders", new Message<string, string>
            {
                Key = enrichedOrder.OrderId,
                Value = JsonSerializer.Serialize(enrichedOrder, StreamJsonContext.Default.EnrichedOrder),
                Headers = new Headers
                {
                    { "pipeline-stage", "enriched"u8.ToArray() },
                    { "source-offset", System.Text.Encoding.UTF8.GetBytes(result.Offset.Value.ToString()) }
                }
            });

            // Also route high-value orders to a separate topic
            if (rawOrder.Amount > 1000)
            {
                await producer.ProduceAsync("high-value-orders", new Message<string, string>
                {
                    Key = enrichedOrder.OrderId,
                    Value = JsonSerializer.Serialize(enrichedOrder, StreamJsonContext.Default.EnrichedOrder)
                });
            }

            // Commit consumer offsets as part of the transaction
            producer.SendOffsetsToTransaction(
                new[] { new TopicPartitionOffset(result.TopicPartition, result.Offset + 1) },
                consumer.ConsumerGroupMetadata,
                TimeSpan.FromSeconds(30));

            producer.CommitTransaction();

            processedCount++;
            if (processedCount % 100 == 0)
            {
                var elapsed = DateTime.UtcNow - startTime;
                Console.WriteLine(
                    $"  Processed {processedCount} orders " +
                    $"({processedCount / elapsed.TotalSeconds:F1} msg/sec)");
            }
        }
        catch (Exception ex)
        {
            producer.AbortTransaction();
            Console.WriteLine($"  Stream processing error: {ex.Message}");
        }
    }
}
catch (OperationCanceledException) { }

Console.WriteLine();

// =============================================================================
// PART 2: Windowed Aggregation
// =============================================================================
Console.WriteLine("=== Part 2: Windowed Aggregation ===");
Console.WriteLine();

// Simulate tumbling window: aggregate orders per 10-second window
var windowDuration = TimeSpan.FromSeconds(10);
var windowAggregates = new ConcurrentDictionary<string, WindowAggregate>();

Console.WriteLine($"Window size: {windowDuration.TotalSeconds}s (tumbling)");
Console.WriteLine("Tracking: order count, total amount per region per window");
Console.WriteLine();

// Simulate processing some events
var sampleOrders = new[]
{
    new RawOrder { OrderId = "O1", CustomerId = "C-US-1", Amount = 100 },
    new RawOrder { OrderId = "O2", CustomerId = "C-EU-1", Amount = 250 },
    new RawOrder { OrderId = "O3", CustomerId = "C-US-2", Amount = 500 },
    new RawOrder { OrderId = "O4", CustomerId = "C-EU-2", Amount = 150 },
    new RawOrder { OrderId = "O5", CustomerId = "C-US-3", Amount = 2000 },
};

foreach (var order in sampleOrders)
{
    var windowKey = GetWindowKey(DateTime.UtcNow, windowDuration);
    var region = LookupRegion(order.CustomerId);
    var aggKey = $"{windowKey}|{region}";

    windowAggregates.AddOrUpdate(
        aggKey,
        _ => new WindowAggregate
        {
            WindowStart = windowKey,
            Region = region,
            OrderCount = 1,
            TotalAmount = order.Amount
        },
        (_, existing) =>
        {
            existing.OrderCount++;
            existing.TotalAmount += order.Amount;
            return existing;
        });
}

Console.WriteLine("Window Aggregation Results:");
foreach (var (key, agg) in windowAggregates)
{
    Console.WriteLine(
        $"  Window [{agg.WindowStart}] Region={agg.Region}: " +
        $"{agg.OrderCount} orders, ${agg.TotalAmount:N2} total");
}

Console.WriteLine();

// =============================================================================
// PART 3: Stream Join Pattern (Combine Two Topics)
// =============================================================================
Console.WriteLine("=== Part 3: Stream Join Pattern ===");
Console.WriteLine();

// Pattern: Join orders with customer data
// In practice, you'd consume both topics and maintain a local lookup table
var customerCache = new ConcurrentDictionary<string, CustomerInfo>();

// Simulate customer data topic (in real code, this runs in a background consumer)
customerCache["C-US-1"] = new CustomerInfo("C-US-1", "Alice", "US", "Gold");
customerCache["C-EU-1"] = new CustomerInfo("C-EU-1", "Bob", "EU", "Silver");
customerCache["C-US-2"] = new CustomerInfo("C-US-2", "Charlie", "US", "Bronze");

Console.WriteLine("Customer cache loaded (from customer-data topic)");

// Join: enrich order with customer info
foreach (var order in sampleOrders.Take(3))
{
    if (customerCache.TryGetValue(order.CustomerId, out var customerInfo))
    {
        Console.WriteLine(
            $"  Order {order.OrderId}: " +
            $"Customer={customerInfo.Name} ({customerInfo.Tier}), " +
            $"Amount=${order.Amount}");
    }
    else
    {
        Console.WriteLine($"  Order {order.OrderId}: Customer {order.CustomerId} NOT FOUND (late join)");
    }
}

Console.WriteLine();
Console.WriteLine("Key Streaming Concepts:");
Console.WriteLine("  1. Consume-Transform-Produce = fundamental stream pattern");
Console.WriteLine("  2. Exactly-once processing   = transactions span consume+produce");
Console.WriteLine("  3. Windowed aggregation       = time-based grouping");
Console.WriteLine("  4. Stream joins               = combine data from multiple topics");
Console.WriteLine("  5. Throughput tracking         = monitor processing rate");

consumer.Close();

// =============================================================================
// Helper Methods
// =============================================================================
static string CategorizeAmount(decimal amount) => amount switch
{
    < 100 => "Small",
    < 500 => "Medium",
    < 1000 => "Large",
    _ => "Enterprise"
};

static string LookupRegion(string customerId)
{
    if (customerId.Contains("-US-")) return "US";
    if (customerId.Contains("-EU-")) return "EU";
    if (customerId.Contains("-AP-")) return "APAC";
    return "Unknown";
}

static string GetWindowKey(DateTime timestamp, TimeSpan window)
{
    var windowStart = new DateTime(
        timestamp.Ticks - (timestamp.Ticks % window.Ticks), DateTimeKind.Utc);
    return windowStart.ToString("HH:mm:ss");
}

// =============================================================================
// Supporting Types
// =============================================================================
public record RawOrder
{
    public string OrderId { get; init; } = "";
    public string CustomerId { get; init; } = "";
    public decimal Amount { get; init; }
}

public record EnrichedOrder
{
    public string OrderId { get; init; } = "";
    public string CustomerId { get; init; } = "";
    public decimal Amount { get; init; }
    public string Category { get; init; } = "";
    public string Region { get; init; } = "";
    public DateTime ProcessedAt { get; init; }
    public int SourcePartition { get; init; }
    public long SourceOffset { get; init; }
}

public class WindowAggregate
{
    public string WindowStart { get; init; } = "";
    public string Region { get; init; } = "";
    public int OrderCount { get; set; }
    public decimal TotalAmount { get; set; }
}

public record CustomerInfo(string Id, string Name, string Region, string Tier);

[JsonSerializable(typeof(RawOrder))]
[JsonSerializable(typeof(EnrichedOrder))]
internal partial class StreamJsonContext : JsonSerializerContext;
