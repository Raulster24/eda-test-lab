using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using EDATestLab.Contracts;

Console.WriteLine("=== TradeOrder Consumer ===");
Console.WriteLine("Connecting to Kafka...");

var consumerConfig = new ConsumerConfig
{
    BootstrapServers = "localhost:9092",

    // Consumer Group ID — identifies this consumer as part of a group
    // Kafka tracks which messages each group has processed
    // If you restart, it picks up from where it left off
    GroupId = "trade-processor-group",

    // What to do when this consumer group has no stored offset yet:
    // Earliest = start from the very beginning of the topic
    // Latest   = only read new messages from now on
    AutoOffsetReset = AutoOffsetReset.Earliest,

    // We'll commit offsets manually — more control, safer for financial systems
    EnableAutoCommit = false,
};

var schemaRegistryConfig = new SchemaRegistryConfig
{
    Url = "http://localhost:8081"
};

var topic = "trade.orders";

// Track processed order IDs — this is our simple idempotency store
// In production this would be a database or Redis
var processedOrders = new HashSet<string>();

using var schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryConfig);

using var consumer = new ConsumerBuilder<string, TradeOrder>(consumerConfig)
    .SetValueDeserializer(new JsonDeserializer<TradeOrder>(schemaRegistry)
        .AsSyncOverAsync())
    .Build();

consumer.Subscribe(topic);

Console.WriteLine($"Subscribed to topic: {topic}");
Console.WriteLine("Waiting for messages... (press Ctrl+C to stop)");
Console.WriteLine();

// Graceful shutdown on Ctrl+C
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
        // Wait up to 1 second for a message
        var result = consumer.Consume(cts.Token);

        var order = result.Message.Value;

        Console.WriteLine($"Received: {order.OrderId} | {order.Side} {order.Quantity} {order.Symbol} @ {order.Price}");
        Console.WriteLine($"  TraceId:   {order.TraceId}");
        Console.WriteLine($"  Trader:    {order.TraderId}");
        Console.WriteLine($"  Timestamp: {order.Timestamp:u}");

        // IDEMPOTENCY CHECK
        // Have we already processed this order?
        if (processedOrders.Contains(order.OrderId))
        {
            Console.WriteLine($"  ⚠️  DUPLICATE DETECTED — {order.OrderId} already processed. Skipping.");
        }
        else
        {
            // Process the order (in real life: write to DB, trigger matching engine, etc.)
            processedOrders.Add(order.OrderId);
            Console.WriteLine($"  ✅ Processed successfully. Total processed: {processedOrders.Count}");
        }

        Console.WriteLine();

        // Manually commit the offset — tells Kafka we've successfully handled this message
        // Only commit AFTER successful processing
        // If we crash before committing, Kafka will redeliver — at-least-once guarantee
        consumer.Commit(result);
    }
}
catch (OperationCanceledException)
{
    Console.WriteLine("Consumer shutting down gracefully.");
}
finally
{
    consumer.Close();
}