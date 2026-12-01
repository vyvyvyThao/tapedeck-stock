using System.Text.Json.Serialization;

namespace Tapedeck.Contracts;

/// <summary>
/// One trade, in the same shape whichever exchange reported it. Published to <see cref="Topics.Trades"/>.
/// </summary>
public sealed record TradeEvent
{
    /// <summary>Lowercase exchange name, e.g. "coinbase".</summary>
    public required string Exchange { get; init; }

    /// <summary>Canonical symbol in BASE-QUOTE form, e.g. "BTC-USD", whatever the exchange calls it.</summary>
    public required string Symbol { get; init; }

    /// <summary>The exchange's own trade id. Unique per exchange and symbol.</summary>
    public required string TradeId { get; init; }

    public required decimal Price { get; init; }

    /// <summary>Quantity of the base asset (e.g. BTC) that changed hands.</summary>
    public required decimal Size { get; init; }

    /// <summary>The aggressor (taker): the side whose order arrived and matched a resting order.
    /// Buy = someone bought at the ask, pushing the price up.</summary>
    public required TradeSide Side { get; init; }

    /// <summary>When the trade happened, by the exchange's clock. Candles are built on this time.</summary>
    public required DateTimeOffset EventTime { get; init; }

    /// <summary>When our ingestor received the message, by the local clock.</summary>
    public required DateTimeOffset IngestTime { get; init; }

    /// <summary>Unique id across all exchanges. Consumers use it to drop duplicates, which
    /// at-least-once delivery and reconnect snapshots can produce.</summary>
    [JsonIgnore]
    public string EventId => $"{Exchange}:{Symbol}:{TradeId}";
}

public enum TradeSide
{
    [JsonStringEnumMemberName("unknown")] Unknown = 0,
    [JsonStringEnumMemberName("buy")] Buy = 1,
    [JsonStringEnumMemberName("sell")] Sell = 2,
}
