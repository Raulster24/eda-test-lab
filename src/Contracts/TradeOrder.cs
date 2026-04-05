using System.Text.Json.Serialization;

namespace EDATestLab.Contracts;

/// <summary>
/// Represents a trade order event published to Kafka.
/// This is the CONTRACT — both producer and consumer depend on this.
/// Changing this file = changing the agreement between services.
/// </summary>
public class TradeOrder
{
    // Unique identifier for this order
    // Used for idempotency — if we see this ID twice, ignore the second
    [JsonPropertyName("orderId")]
    public string OrderId { get; set; } = string.Empty;

    // The financial instrument being traded
    // e.g. "AAPL", "MSFT", "BTC-USD"
    [JsonPropertyName("symbol")]
    public string Symbol { get; set; } = string.Empty;

    // BUY or SELL
    [JsonPropertyName("side")]
    public OrderSide Side { get; set; }

    // How many units
    [JsonPropertyName("qty")]
    public decimal Qty { get; set; }

    // Price per unit
    [JsonPropertyName("price")]
    public decimal Price { get; set; }

    // Who placed this order
    [JsonPropertyName("traderId")]
    public string TraderId { get; set; } = string.Empty;

    // When this event was created (UTC)
    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; }

    // Unique ID for distributed tracing
    // This travels with the event through every service
    [JsonPropertyName("traceId")]
    public string TraceId { get; set; } = string.Empty;
}

public enum OrderSide
{
    Buy,
    Sell
}