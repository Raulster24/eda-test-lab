using System.Text.Json.Serialization;

namespace EDATestLab.Consumer;

public class TradeOrderV1
{
    [JsonPropertyName("orderId")]
    public string OrderId { get; set; } = string.Empty;

    [JsonPropertyName("symbol")]
    public string Symbol { get; set; } = string.Empty;

    [JsonPropertyName("side")]
    public OrderSideV1 Side { get; set; }

    [JsonPropertyName("quantity")]      // <-- OLD name, producer now sends "qty"
    public decimal Quantity { get; set; }

    [JsonPropertyName("price")]
    public decimal Price { get; set; }

    [JsonPropertyName("traderId")]
    public string TraderId { get; set; } = string.Empty;

    [JsonPropertyName("timestamp")]
    public DateTime Timestamp { get; set; }

    [JsonPropertyName("traceId")]
    public string TraceId { get; set; } = string.Empty;
}

public enum OrderSideV1
{
    Buy,
    Sell
}