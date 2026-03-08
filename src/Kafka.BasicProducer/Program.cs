// =============================================================================
// Recipe 1: Basic Kafka Producer
// =============================================================================
// Azure Service Bus Equivalent: ServiceBusSender.SendMessageAsync()
// Kafka Equivalent: producer.ProduceAsync()
//
// Key difference: In Kafka, you send to a TOPIC (like a Service Bus Topic),
// but Kafka handles partitioning automatically based on the message key.
// =============================================================================

using Confluent.Kafka;

const string bootstrapServers = "localhost:9092";
const string topicName = "orders";

// -----------------------------------------------------------------------------
// Step 1: Configure the Producer
// -----------------------------------------------------------------------------
// In Azure Service Bus, you create a ServiceBusClient + ServiceBusSender.
// In Kafka, you create a ProducerConfig + ProducerBuilder.
var config = new ProducerConfig
{
    // Bootstrap servers = connection string in Service Bus terms
    BootstrapServers = bootstrapServers,

    // Acks = how many broker acknowledgments the producer requires
    //   Acks.None    (0) = Fire and forget (fastest, least safe)
    //   Acks.Leader  (1) = Leader broker acknowledges (balanced)
    //   Acks.All    (-1) = All in-sync replicas acknowledge (safest)
    Acks = Acks.All,

    // Idempotence ensures exactly-once delivery to a partition
    // Similar to Service Bus duplicate detection
    EnableIdempotence = true,

    // Retry settings (Service Bus has built-in retry; Kafka you configure)
    MessageSendMaxRetries = 3,
    RetryBackoffMs = 100,

    // Linger: batch messages for this many ms before sending
    // No equivalent in Service Bus (it sends immediately)
    LingerMs = 5,

    // Batch size in bytes - messages are batched for efficiency
    BatchSize = 16384,

    // Compression reduces network bandwidth
    CompressionType = CompressionType.Snappy
};

// -----------------------------------------------------------------------------
// Step 2: Build and Use the Producer
// -----------------------------------------------------------------------------
using var producer = new ProducerBuilder<string, string>(config)
    .SetErrorHandler((_, error) =>
    {
        Console.WriteLine($"Producer error: {error.Reason}");
    })
    .SetLogHandler((_, log) =>
    {
        Console.WriteLine($"Producer log [{log.Level}]: {log.Message}");
    })
    .Build();

Console.WriteLine("=== Kafka Basic Producer ===");
Console.WriteLine($"Sending messages to topic: {topicName}");
Console.WriteLine();

// -----------------------------------------------------------------------------
// Step 3: Send Messages
// -----------------------------------------------------------------------------
for (int i = 1; i <= 10; i++)
{
    var orderId = $"order-{i:D4}";
    var orderData = $"{{\"orderId\":\"{orderId}\",\"product\":\"Widget-{i}\",\"quantity\":{i * 10}}}";

    try
    {
        // ProduceAsync = SendMessageAsync in Service Bus
        // The KEY determines which partition the message goes to
        // Messages with the same key always go to the same partition (ordering!)
        var result = await producer.ProduceAsync(topicName, new Message<string, string>
        {
            Key = orderId,           // Partition key (like SessionId in Service Bus)
            Value = orderData,       // Message body
            Headers = new Headers    // Like ApplicationProperties in Service Bus
            {
                { "source", System.Text.Encoding.UTF8.GetBytes("basic-producer") },
                { "version", System.Text.Encoding.UTF8.GetBytes("1.0") }
            }
        });

        Console.WriteLine(
            $"Sent: {orderId} -> " +
            $"Partition: {result.Partition.Value}, " +
            $"Offset: {result.Offset.Value}, " +
            $"Timestamp: {result.Timestamp.UtcDateTime:HH:mm:ss.fff}");
    }
    catch (ProduceException<string, string> ex)
    {
        Console.WriteLine($"Failed to send {orderId}: {ex.Error.Reason}");
    }
}

// -----------------------------------------------------------------------------
// Step 4: Flush remaining messages
// -----------------------------------------------------------------------------
// Ensure all messages in the internal buffer are delivered
// Service Bus doesn't need this - each SendMessageAsync is individual
producer.Flush(TimeSpan.FromSeconds(10));

Console.WriteLine();
Console.WriteLine("All messages sent successfully!");
Console.WriteLine();
Console.WriteLine("Key Concepts Demonstrated:");
Console.WriteLine("  1. ProducerConfig = connection/behavior settings");
Console.WriteLine("  2. Message Key    = controls partition routing (ordering)");
Console.WriteLine("  3. Acks.All       = strongest delivery guarantee");
Console.WriteLine("  4. Idempotence    = prevents duplicate messages");
Console.WriteLine("  5. Flush()        = ensures buffered messages are sent");
