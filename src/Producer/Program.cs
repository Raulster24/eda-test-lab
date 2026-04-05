using Confluent.Kafka;
using Confluent.Kafka.SyncOverAsync;
using Confluent.SchemaRegistry;
using Confluent.SchemaRegistry.Serdes;
using EDATestLab.Contracts;

Console.WriteLine("=== TradeOrder Producer ===");
Console.WriteLine("Connecting to Kafka...");

// Kafka configuration — pointing to our local Docker broker
var producerConfig = new ProducerConfig
{
    BootstrapServers = "localhost:9092",

    // IMPORTANT for reliability:
    // Wait for all in-sync replicas to acknowledge before confirming
    Acks = Acks.All,

    // Retry up to 3 times on transient failures
    MessageSendMaxRetries = 3,
};

// Schema Registry configuration
// This is where our message schemas are stored and validated
var schemaRegistryConfig = new SchemaRegistryConfig
{
    Url = "http://localhost:8081"
};

var topic = "trade.orders";

using var schemaRegistry = new CachedSchemaRegistryClient(schemaRegistryConfig);

using var producer = new ProducerBuilder<string, TradeOrder>(producerConfig)
    // Tell Kafka to serialize TradeOrder as JSON
    // AND register/validate the schema with Schema Registry automatically
    .SetValueSerializer(new JsonSerializer<TradeOrder>(schemaRegistry)
        .AsSyncOverAsync())
    .Build();

Console.WriteLine($"Publishing 5 TradeOrder events to topic: {topic}");
Console.WriteLine();

// Publish 5 trade orders
for (int i = 1; i <= 5; i++)
{
    var order = new TradeOrder
    {
        OrderId  = $"ORD-{i:D4}",          // ORD-0001, ORD-0002, etc.
        Symbol   = i % 2 == 0 ? "MSFT" : "AAPL",
        Side     = i % 3 == 0 ? OrderSide.Sell : OrderSide.Buy,
        Qty = 100 * i,
        Price    = i % 2 == 0 ? 415.50m : 182.75m,
        TraderId = "TRADER-001",
        Timestamp = DateTime.UtcNow,
        TraceId  = Guid.NewGuid().ToString()  // unique trace per event
    };

    var message = new Message<string, TradeOrder>
    {
        // The KEY is the OrderId
        // Kafka uses the key to decide which partition to send to
        // Same key = same partition = guaranteed ordering for that order
        Key   = order.OrderId,
        Value = order
    };

    var result = await producer.ProduceAsync(topic, message);

    Console.WriteLine($"Published: {order.OrderId} | {order.Side} {order.Quantity} {order.Symbol} @ {order.Price}");
    Console.WriteLine($"  TraceId: {order.TraceId}");
    Console.WriteLine($"  Partition: {result.Partition} | Offset: {result.Offset}");
    Console.WriteLine();

    await Task.Delay(500); // slight pause so you can watch in the UI
}

Console.WriteLine("All orders published. Check http://localhost:8080 to see them.");