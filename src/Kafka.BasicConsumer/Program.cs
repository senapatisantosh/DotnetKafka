// =============================================================================
// Recipe 2: Basic Kafka Consumer
// =============================================================================
// Azure Service Bus Equivalent: ServiceBusProcessor / ServiceBusReceiver
// Kafka Equivalent: consumer.Consume() in a loop
//
// Key differences from Service Bus:
//   1. Kafka uses PULL model (you poll); Service Bus uses PUSH model (callbacks)
//   2. Kafka tracks position via "offsets"; Service Bus uses lock/complete
//   3. Kafka consumers join "consumer groups" for load balancing
//   4. Messages are NOT deleted after reading (they expire based on retention)
// =============================================================================

using Confluent.Kafka;

const string bootstrapServers = "localhost:9092";
const string topicName = "orders";
const string consumerGroupId = "order-processing-group";

// -----------------------------------------------------------------------------
// Step 1: Configure the Consumer
// -----------------------------------------------------------------------------
var config = new ConsumerConfig
{
    // Same as producer - your Kafka cluster address
    BootstrapServers = bootstrapServers,

    // Consumer Group = like a Subscription in Service Bus Topics
    // All consumers in the same group share the work (load balancing)
    // Different groups each get ALL messages (fan-out)
    GroupId = consumerGroupId,

    // Where to start reading if no previous offset is stored
    //   Earliest = from the beginning (like peeking all messages)
    //   Latest   = only new messages from now on
    AutoOffsetReset = AutoOffsetReset.Earliest,

    // Auto-commit offsets periodically (simpler but less control)
    // Set to false for manual commit (more like Service Bus Complete())
    EnableAutoCommit = false,

    // How many messages to fetch in one request
    // Higher = more throughput, more memory
    FetchMaxBytes = 1048576,  // 1 MB

    // Maximum time to wait for new messages in a single poll
    MaxPollIntervalMs = 300000,  // 5 minutes

    // Session timeout - if consumer doesn't heartbeat within this window,
    // the broker considers it dead and reassigns its partitions
    SessionTimeoutMs = 45000,

    // Heartbeat interval - consumer sends heartbeats this often
    HeartbeatIntervalMs = 3000
};

// -----------------------------------------------------------------------------
// Step 2: Build the Consumer
// -----------------------------------------------------------------------------
using var consumer = new ConsumerBuilder<string, string>(config)
    .SetErrorHandler((_, error) =>
    {
        Console.WriteLine($"Consumer error: {error.Reason}");
    })
    .SetPartitionsAssignedHandler((c, partitions) =>
    {
        // Called when this consumer is assigned partitions
        // Similar to: Service Bus session accepted
        Console.WriteLine($"Partitions assigned: [{string.Join(", ", partitions)}]");
    })
    .SetPartitionsRevokedHandler((c, partitions) =>
    {
        // Called when partitions are taken away (rebalance)
        // Similar to: Service Bus session lost
        Console.WriteLine($"Partitions revoked: [{string.Join(", ", partitions)}]");
    })
    .Build();

// -----------------------------------------------------------------------------
// Step 3: Subscribe to Topic(s)
// -----------------------------------------------------------------------------
// In Service Bus, you create a receiver for a specific subscription.
// In Kafka, you subscribe to topics and the broker assigns partitions.
consumer.Subscribe(topicName);

Console.WriteLine("=== Kafka Basic Consumer ===");
Console.WriteLine($"Listening to topic: {topicName}");
Console.WriteLine($"Consumer group: {consumerGroupId}");
Console.WriteLine("Press Ctrl+C to stop...");
Console.WriteLine();

// -----------------------------------------------------------------------------
// Step 4: Consume Messages in a Loop
// -----------------------------------------------------------------------------
var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true;
    cts.Cancel();
};

try
{
    while (!cts.Token.IsCancellationRequested)
    {
        try
        {
            // Poll for a message (PULL model - you ask for messages)
            // This is fundamentally different from Service Bus PUSH model
            var consumeResult = consumer.Consume(TimeSpan.FromMilliseconds(1000));

            if (consumeResult == null)
                continue;

            // Process the message
            Console.WriteLine(
                $"Received: Key={consumeResult.Message.Key}, " +
                $"Partition={consumeResult.Partition.Value}, " +
                $"Offset={consumeResult.Offset.Value}");
            Console.WriteLine($"  Value: {consumeResult.Message.Value}");

            // Read headers (like ApplicationProperties in Service Bus)
            if (consumeResult.Message.Headers?.Count > 0)
            {
                foreach (var header in consumeResult.Message.Headers)
                {
                    var value = System.Text.Encoding.UTF8.GetString(header.GetValueBytes());
                    Console.WriteLine($"  Header: {header.Key}={value}");
                }
            }

            // -----------------------------------------------------------------
            // Step 5: Commit Offset (Acknowledge the message)
            // -----------------------------------------------------------------
            // This is like calling CompleteMessageAsync() in Service Bus.
            // It tells Kafka "I've processed up to this offset."
            // If the consumer crashes, it will resume from the last committed offset.
            consumer.Commit(consumeResult);
            Console.WriteLine($"  -> Committed offset {consumeResult.Offset.Value}");
            Console.WriteLine();
        }
        catch (ConsumeException ex)
        {
            Console.WriteLine($"Consume error: {ex.Error.Reason}");
        }
    }
}
catch (OperationCanceledException)
{
    Console.WriteLine("Consumer shutting down...");
}
finally
{
    // Close the consumer cleanly - this triggers a final rebalance
    // so the broker can reassign this consumer's partitions immediately
    consumer.Close();
}

Console.WriteLine();
Console.WriteLine("Key Concepts Demonstrated:");
Console.WriteLine("  1. Consumer Group  = load balancing across consumers");
Console.WriteLine("  2. Pull Model      = you poll for messages (not push)");
Console.WriteLine("  3. Manual Commit   = explicit offset acknowledgment");
Console.WriteLine("  4. Partition Assignment = broker distributes partitions");
Console.WriteLine("  5. Rebalance Handlers  = react to partition changes");
