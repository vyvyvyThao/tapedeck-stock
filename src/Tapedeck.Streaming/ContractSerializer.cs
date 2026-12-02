using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Tapedeck.Contracts;

namespace Tapedeck.Streaming;

/// <summary>Turns contract events into Kafka message bytes and back, using the one wire format
/// defined in <see cref="ContractsJson"/>.</summary>
public static class ContractSerializer
{
    public static byte[] Serialize(TradeEvent e) => JsonSerializer.SerializeToUtf8Bytes(e, ContractsJson.Default.TradeEvent);
    public static byte[] Serialize(CandleEvent e) => JsonSerializer.SerializeToUtf8Bytes(e, ContractsJson.Default.CandleEvent);
    public static byte[] Serialize(BookEvent e) => JsonSerializer.SerializeToUtf8Bytes(e, ContractsJson.Default.BookEvent);
    public static byte[] Serialize(QuoteEvent e) => JsonSerializer.SerializeToUtf8Bytes(e, ContractsJson.Default.QuoteEvent);
    public static byte[] Serialize(DepthEvent e) => JsonSerializer.SerializeToUtf8Bytes(e, ContractsJson.Default.DepthEvent);
    public static byte[] Serialize(AlertEvent e) => JsonSerializer.SerializeToUtf8Bytes(e, ContractsJson.Default.AlertEvent);

    public static TradeEvent? DeserializeTrade(byte[]? value) => Deserialize(value, ContractsJson.Default.TradeEvent);
    public static CandleEvent? DeserializeCandle(byte[]? value) => Deserialize(value, ContractsJson.Default.CandleEvent);
    public static BookEvent? DeserializeBook(byte[]? value) => Deserialize(value, ContractsJson.Default.BookEvent);
    public static QuoteEvent? DeserializeQuote(byte[]? value) => Deserialize(value, ContractsJson.Default.QuoteEvent);
    public static DepthEvent? DeserializeDepth(byte[]? value) => Deserialize(value, ContractsJson.Default.DepthEvent);
    public static AlertEvent? DeserializeAlert(byte[]? value) => Deserialize(value, ContractsJson.Default.AlertEvent);

    /// <summary>Returns null for an empty or unreadable message instead of throwing, so one bad
    /// message (a "poison pill") cannot stop a consumer.</summary>
    static T? Deserialize<T>(byte[]? value, JsonTypeInfo<T> type) where T : class
    {
        if (value is null || value.Length == 0) return null;
        try { return JsonSerializer.Deserialize(value, type); }
        catch (JsonException) { return null; }
    }
}
