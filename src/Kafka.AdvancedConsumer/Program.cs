// =============================================================================
// Recipe 4: Advanced Kafka Consumer
// =============================================================================
// Topics covered:
//   1. Consumer groups and rebalancing
//   2. Manual partition assignment (assign vs subscribe)
//   3. Seeking to specific offsets
//   4. Batch processing
//   5. Exactly-once consumption (read-process-write pattern)
//
// Azure Service Bus comparison:
//   - Consumer group = Subscription on a Topic
//   - Rebalancing = Service Bus doesn't have this (sessions are sticky)
//   - Seeking = no equivalent (Service Bus has peek but not seek)
//   - Batch processing = ReceiveMessagesAsync(maxMessages)
// =============================================================================

using System.Text.Json;
using Confluent.Kafka;

const string bootstrapServers = "localhost:9092";

// =============================================================================
// PART 1: Consumer Group Rebalancing Deep Dive
// =============================================================================
Console.WriteLine("=== Part 1: Consumer Group with Cooperative Rebalancing ===");
Console.WriteLine();

var groupConfig = new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = "advanced-order-group",
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false,

    // Cooperative Sticky Assignor - modern rebalancing strategy
    // Unlike "range" or "roundrobin", cooperative assignor:
    //   - Doesn't stop ALL consumers during rebalance
    //   - Only migrates partitions that need to move
    //   - Much less disruptive in production
    PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,

    // Isolation level for transactional messages
    //   ReadUncommitted = see all messages (including uncommitted transactions)
    //   ReadCommitted   = only see committed transaction messages
    IsolationLevel = IsolationLevel.ReadCommitted,

    // Max records per poll - controls batch size
    MaxPollIntervalMs = 300000
};

Console.WriteLine("Consumer group config:");
Console.WriteLine($"  Group ID: {groupConfig.GroupId}");
Console.WriteLine($"  Assignment: CooperativeSticky");
Console.WriteLine($"  Isolation: ReadCommitted");

using (var consumer = new ConsumerBuilder<string, string>(groupConfig)
    .SetPartitionsAssignedHandler((c, partitions) =>
    {
        Console.WriteLine();
        Console.WriteLine("[REBALANCE] Partitions ASSIGNED:");
        foreach (var p in partitions)
            Console.WriteLine($"  + {p.Topic} [{p.Partition}]");
    })
    .SetPartitionsRevokedHandler((c, partitions) =>
    {
        Console.WriteLine();
        Console.WriteLine("[REBALANCE] Partitions REVOKED:");
        foreach (var p in partitions)
            Console.WriteLine($"  - {p.Topic} [{p.Partition}]");
    })
    .SetPartitionsLostHandler((c, partitions) =>
    {
        // This fires when partitions are lost unexpectedly
        // (e.g., consumer took too long to process)
        Console.WriteLine();
        Console.WriteLine("[REBALANCE] Partitions LOST (unexpected):");
        foreach (var p in partitions)
            Console.WriteLine($"  ! {p.Topic} [{p.Partition}]");
    })
    .Build())
{
    consumer.Subscribe("orders");

    // Consume a few messages to demonstrate
    for (int i = 0; i < 5; i++)
    {
        var result = consumer.Consume(TimeSpan.FromSeconds(2));
        if (result != null)
        {
            Console.WriteLine($"  Received: {result.Message.Key} from [{result.Partition}]@{result.Offset}");
            consumer.Commit(result);
        }
    }
    consumer.Close();
}

Console.WriteLine();

// =============================================================================
// PART 2: Manual Partition Assignment (No Consumer Group)
// =============================================================================
// In Service Bus: like directly connecting to a specific session
// In Kafka: you Assign() specific partitions instead of Subscribe()
Console.WriteLine("=== Part 2: Manual Partition Assignment ===");
Console.WriteLine();

var manualConfig = new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    // No GroupId needed for manual assignment!
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest
};

using (var manualConsumer = new ConsumerBuilder<string, string>(manualConfig).Build())
{
    // Manually assign specific partitions (no rebalancing!)
    manualConsumer.Assign(new[]
    {
        new TopicPartitionOffset("orders", 0, Offset.Beginning),
        new TopicPartitionOffset("orders", 1, Offset.Beginning)
    });
    Console.WriteLine("Manually assigned partitions 0 and 1 of 'orders' topic");

    for (int i = 0; i < 5; i++)
    {
        var result = manualConsumer.Consume(TimeSpan.FromSeconds(2));
        if (result != null)
        {
            Console.WriteLine($"  [{result.Partition}]@{result.Offset}: {result.Message.Key}");
        }
    }
    manualConsumer.Close();
}

Console.WriteLine();

// =============================================================================
// PART 3: Seeking to Specific Offsets (Time Travel!)
// =============================================================================
// This is a KILLER feature Kafka has that Service Bus doesn't.
// You can rewind and replay messages from any point in time.
Console.WriteLine("=== Part 3: Seek to Specific Offset / Timestamp ===");
Console.WriteLine();

var seekConfig = new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = "seek-demo-group",
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest
};

using (var seekConsumer = new ConsumerBuilder<string, string>(seekConfig).Build())
{
    // Option A: Seek to a specific offset
    seekConsumer.Assign(new TopicPartitionOffset("orders", 0, new Offset(5)));
    Console.WriteLine("Seeked to offset 5 on partition 0");

    var result = seekConsumer.Consume(TimeSpan.FromSeconds(2));
    if (result != null)
        Console.WriteLine($"  First message at offset {result.Offset}: {result.Message.Key}");

    // Option B: Seek to a timestamp (find messages from a specific time)
    var targetTime = DateTime.UtcNow.AddHours(-1);
    var timestampToSearch = new Timestamp(targetTime);

    var offsets = seekConsumer.OffsetsForTimes(
        new[] { new TopicPartitionTimestamp("orders", 0, timestampToSearch) },
        TimeSpan.FromSeconds(10));

    foreach (var offset in offsets)
    {
        Console.WriteLine($"  Offset at {targetTime:HH:mm:ss} UTC: {offset.Offset}");
        seekConsumer.Seek(offset);
    }

    seekConsumer.Close();
}

Console.WriteLine();

// =============================================================================
// PART 4: Batch Processing
// =============================================================================
// In Service Bus: ReceiveMessagesAsync(maxMessages: 100)
// In Kafka: consume in a loop and batch yourself
Console.WriteLine("=== Part 4: Batch Processing ===");
Console.WriteLine();

var batchConfig = new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = "batch-processing-group",
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest,
    FetchMinBytes = 1024,        // Wait for at least 1KB of data
    FetchWaitMaxMs = 500          // Or wait max 500ms
};

using (var batchConsumer = new ConsumerBuilder<string, string>(batchConfig).Build())
{
    batchConsumer.Subscribe("orders");

    const int batchSize = 50;
    var batch = new List<ConsumeResult<string, string>>(batchSize);

    // Collect a batch of messages
    var deadline = DateTime.UtcNow.AddSeconds(5);
    while (batch.Count < batchSize && DateTime.UtcNow < deadline)
    {
        var msg = batchConsumer.Consume(TimeSpan.FromMilliseconds(100));
        if (msg != null)
            batch.Add(msg);
    }

    Console.WriteLine($"Collected batch of {batch.Count} messages");

    if (batch.Count > 0)
    {
        // Process the entire batch
        foreach (var msg in batch)
        {
            // Your batch processing logic here
            Console.WriteLine($"  Processing: {msg.Message.Key}");
        }

        // Commit the highest offset in the batch (all messages up to here are done)
        var lastMessage = batch[^1];
        batchConsumer.Commit(lastMessage);
        Console.WriteLine($"  Committed batch up to offset {lastMessage.Offset}");
    }

    batchConsumer.Close();
}

Console.WriteLine();

// =============================================================================
// PART 5: Consuming from Multiple Topics
// =============================================================================
Console.WriteLine("=== Part 5: Multi-Topic Consumption ===");
Console.WriteLine();

var multiConfig = new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = "multi-topic-group",
    EnableAutoCommit = false,
    AutoOffsetReset = AutoOffsetReset.Earliest
};

using (var multiConsumer = new ConsumerBuilder<string, string>(multiConfig).Build())
{
    // Subscribe to multiple topics at once
    multiConsumer.Subscribe(new[] { "orders", "inventory", "notifications" });
    Console.WriteLine("Subscribed to: orders, inventory, notifications");

    // You can also use regex patterns:
    // multiConsumer.Subscribe("^order.*");  // All topics starting with "order"

    for (int i = 0; i < 10; i++)
    {
        var result = multiConsumer.Consume(TimeSpan.FromSeconds(1));
        if (result != null)
        {
            // Route based on topic name
            switch (result.Topic)
            {
                case "orders":
                    Console.WriteLine($"  [ORDER] {result.Message.Value}");
                    break;
                case "inventory":
                    Console.WriteLine($"  [INVENTORY] {result.Message.Value}");
                    break;
                case "notifications":
                    Console.WriteLine($"  [NOTIFICATION] {result.Message.Value}");
                    break;
            }
            multiConsumer.Commit(result);
        }
    }

    multiConsumer.Close();
}

Console.WriteLine();
Console.WriteLine("Key Advanced Consumer Concepts:");
Console.WriteLine("  1. CooperativeSticky  = non-disruptive rebalancing");
Console.WriteLine("  2. Manual Assignment  = direct partition control");
Console.WriteLine("  3. Seek/OffsetsForTimes = time-travel replay");
Console.WriteLine("  4. Batch Processing   = throughput optimization");
Console.WriteLine("  5. Multi-Topic        = single consumer, many topics");
