// =============================================================================
// Recipe 5: Error Handling and Dead Letter Topics
// =============================================================================
// Topics covered:
//   1. Retry with exponential backoff (like Service Bus retry policy)
//   2. Dead Letter Topic (like Service Bus Dead Letter Queue)
//   3. Poison message handling
//   4. Circuit breaker pattern with Polly
//   5. Error monitoring and alerting patterns
//
// Azure Service Bus comparison:
//   - Service Bus has BUILT-IN dead letter queue per subscription
//   - Kafka has NO built-in DLQ - you implement it yourself
//   - Service Bus auto-retries and moves to DLQ after max delivery count
//   - Kafka you control the entire retry + DLQ flow
// =============================================================================

using System.Text.Json;
using System.Text.Json.Serialization;
using Confluent.Kafka;

const string bootstrapServers = "localhost:9092";
const string sourceTopic = "orders";
const string retryTopic = "orders.retry";
const string deadLetterTopic = "orders.dlq";
const int maxRetries = 3;

Console.WriteLine("=== Kafka Error Handling & Dead Letter Topic Pattern ===");
Console.WriteLine();

// =============================================================================
// PART 1: Producer for DLQ (Dead Letter Queue)
// =============================================================================
var producerConfig = new ProducerConfig
{
    BootstrapServers = bootstrapServers,
    Acks = Acks.All,
    EnableIdempotence = true
};

using var dlqProducer = new ProducerBuilder<string, string>(producerConfig).Build();

// =============================================================================
// PART 2: Consumer with Retry + DLQ Logic
// =============================================================================
var consumerConfig = new ConsumerConfig
{
    BootstrapServers = bootstrapServers,
    GroupId = "order-processor-with-dlq",
    AutoOffsetReset = AutoOffsetReset.Earliest,
    EnableAutoCommit = false,
    MaxPollIntervalMs = 600000 // 10 min to allow for retries
};

using var consumer = new ConsumerBuilder<string, string>(consumerConfig).Build();
consumer.Subscribe(sourceTopic);

var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) => { e.Cancel = true; cts.Cancel(); };

Console.WriteLine("Consuming from: " + sourceTopic);
Console.WriteLine($"Retry topic:    {retryTopic}");
Console.WriteLine($"DLQ topic:      {deadLetterTopic}");
Console.WriteLine($"Max retries:    {maxRetries}");
Console.WriteLine();

try
{
    while (!cts.Token.IsCancellationRequested)
    {
        var consumeResult = consumer.Consume(TimeSpan.FromSeconds(1));
        if (consumeResult == null) continue;

        await ProcessWithRetryAsync(consumeResult, dlqProducer, maxRetries);
        consumer.Commit(consumeResult);
    }
}
catch (OperationCanceledException) { }
finally
{
    consumer.Close();
}

// =============================================================================
// Core processing method with retry and DLQ
// =============================================================================
static async Task ProcessWithRetryAsync(
    ConsumeResult<string, string> message,
    IProducer<string, string> dlqProducer,
    int maxRetries)
{
    // Read retry count from headers
    var retryCount = GetRetryCount(message);

    for (int attempt = retryCount; attempt <= maxRetries; attempt++)
    {
        try
        {
            // ---- Your business logic here ----
            ProcessOrder(message.Message.Key, message.Message.Value);

            Console.WriteLine(
                $"[OK] Processed: {message.Message.Key} " +
                $"(attempt {attempt + 1}/{maxRetries + 1})");
            return; // Success!
        }
        catch (TransientException ex)
        {
            // -----------------------------------------------------------------
            // TRANSIENT ERROR: Retry with exponential backoff
            // -----------------------------------------------------------------
            // Same concept as Service Bus retry policy, but manual
            Console.WriteLine(
                $"[RETRY] {message.Message.Key}: {ex.Message} " +
                $"(attempt {attempt + 1}/{maxRetries + 1})");

            if (attempt < maxRetries)
            {
                var delay = TimeSpan.FromMilliseconds(Math.Pow(2, attempt) * 100);
                Console.WriteLine($"  Waiting {delay.TotalMilliseconds}ms before retry...");
                await Task.Delay(delay);
            }
            else
            {
                // ---------------------------------------------------------
                // MAX RETRIES EXCEEDED: Send to Dead Letter Topic
                // ---------------------------------------------------------
                // In Service Bus, this happens automatically.
                // In Kafka, we do it explicitly.
                await SendToDeadLetterAsync(
                    dlqProducer, message, ex.Message, attempt + 1);
            }
        }
        catch (PoisonMessageException ex)
        {
            // -----------------------------------------------------------------
            // POISON MESSAGE: Send directly to DLQ (no retry)
            // -----------------------------------------------------------------
            // Bad data, schema mismatch, etc. Retrying won't help.
            Console.WriteLine(
                $"[POISON] {message.Message.Key}: {ex.Message}");
            await SendToDeadLetterAsync(
                dlqProducer, message, ex.Message, attempt + 1);
            return;
        }
    }
}

static void ProcessOrder(string key, string value)
{
    // Simulate different failure scenarios
    if (string.IsNullOrEmpty(value))
        throw new PoisonMessageException("Empty message body");

    if (value.Contains("\"quantity\":-"))
        throw new PoisonMessageException("Negative quantity is invalid");

    if (Random.Shared.NextDouble() < 0.3)
        throw new TransientException("Database connection timeout");

    // Normal processing would happen here
}

static int GetRetryCount(ConsumeResult<string, string> message)
{
    var header = message.Message.Headers?.FirstOrDefault(h => h.Key == "retry-count");
    if (header == null) return 0;
    return int.Parse(System.Text.Encoding.UTF8.GetString(header.GetValueBytes()));
}

static async Task SendToDeadLetterAsync(
    IProducer<string, string> producer,
    ConsumeResult<string, string> originalMessage,
    string errorReason,
    int attemptCount)
{
    // Build DLQ message with full context for debugging
    var dlqPayload = new DeadLetterEnvelope
    {
        OriginalTopic = originalMessage.Topic,
        OriginalPartition = originalMessage.Partition.Value,
        OriginalOffset = originalMessage.Offset.Value,
        OriginalKey = originalMessage.Message.Key,
        OriginalValue = originalMessage.Message.Value,
        ErrorReason = errorReason,
        AttemptCount = attemptCount,
        FailedAt = DateTime.UtcNow
    };

    var dlqMessage = new Message<string, string>
    {
        Key = originalMessage.Message.Key,
        Value = JsonSerializer.Serialize(dlqPayload, DlqJsonContext.Default.DeadLetterEnvelope),
        Headers = new Headers
        {
            { "original-topic", System.Text.Encoding.UTF8.GetBytes(originalMessage.Topic) },
            { "error-reason", System.Text.Encoding.UTF8.GetBytes(errorReason) },
            { "attempt-count", System.Text.Encoding.UTF8.GetBytes(attemptCount.ToString()) },
            { "failed-at", System.Text.Encoding.UTF8.GetBytes(DateTime.UtcNow.ToString("O")) }
        }
    };

    // Copy original headers
    if (originalMessage.Message.Headers != null)
    {
        foreach (var header in originalMessage.Message.Headers)
        {
            dlqMessage.Headers.Add($"original-{header.Key}", header.GetValueBytes());
        }
    }

    await producer.ProduceAsync(deadLetterTopic, dlqMessage);
    Console.WriteLine(
        $"  [DLQ] Sent to {deadLetterTopic}: {originalMessage.Message.Key} " +
        $"(reason: {errorReason})");
}

// =============================================================================
// Supporting Types
// =============================================================================
public record DeadLetterEnvelope
{
    public string OriginalTopic { get; init; } = "";
    public int OriginalPartition { get; init; }
    public long OriginalOffset { get; init; }
    public string OriginalKey { get; init; } = "";
    public string OriginalValue { get; init; } = "";
    public string ErrorReason { get; init; } = "";
    public int AttemptCount { get; init; }
    public DateTime FailedAt { get; init; }
}

public class TransientException(string message) : Exception(message);
public class PoisonMessageException(string message) : Exception(message);

[JsonSerializable(typeof(DeadLetterEnvelope))]
internal partial class DlqJsonContext : JsonSerializerContext;
