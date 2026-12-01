using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using Tapedeck.Contracts;

namespace Tapedeck.Streaming;

/// <summary>Turns contract events into Kafka message bytes and back, using the one wire format
/// defined in <see cref="ContractsJson"/>.</summary>
public static class ContractSerializer
{
    public static byte[] Serialize(TradeEvent trade) => JsonSerializer.SerializeToUtf8Bytes(trade, ContractsJson.Default.TradeEvent);
    public static byte[] Serialize(CandleEvent candle) => JsonSerializer.SerializeToUtf8Bytes(candle, ContractsJson.Default.CandleEvent);

    public static TradeEvent? DeserializeTrade(byte[]? value) => Deserialize(value, ContractsJson.Default.TradeEvent);
    public static CandleEvent? DeserializeCandle(byte[]? value) => Deserialize(value, ContractsJson.Default.CandleEvent);

    /// <summary>Returns null for an empty or unreadable message instead of throwing, so one bad
    /// message (a "poison pill") cannot stop a consumer.</summary>
    static T? Deserialize<T>(byte[]? value, JsonTypeInfo<T> type) where T : class
    {
        if (value is null || value.Length == 0) return null;
        try { return JsonSerializer.Deserialize(value, type); }
        catch (JsonException) { return null; }
    }
}
