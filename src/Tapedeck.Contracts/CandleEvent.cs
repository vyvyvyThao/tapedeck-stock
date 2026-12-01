using System.Text.Json.Serialization;

namespace Tapedeck.Contracts;

/// <summary>
/// OHLCV summary of all trades of one symbol on one exchange inside one time window
/// [<see cref="OpenTime"/>, <see cref="CloseTime"/>). Published to <see cref="Topics.Candles"/>.
/// </summary>
/// <remarks>
/// The same candle is published several times as it changes:
/// <list type="number">
/// <item>while its window is open: <c>IsFinal = false</c>, after every change (the live candle);</item>
/// <item>once the watermark passes <see cref="CloseTime"/>: <c>IsFinal = true</c>;</item>
/// <item>if a late trade still arrives within the allowed lateness: <c>IsFinal = true</c> again,
/// with a higher <see cref="TradeCount"/> (a correction).</item>
/// </list>
/// Readers keep the version with the highest <see cref="TradeCount"/>, preferring final over live
/// when equal. That rule makes applying the same update twice harmless.
/// </remarks>
public sealed record CandleEvent
{
    public required string Exchange { get; init; }
    public required string Symbol { get; init; }

    /// <summary>Window length: "1s", "1m", "5m" or "1h". See <see cref="CandleInterval"/>.</summary>
    public required string Interval { get; init; }

    /// <summary>Window start (inclusive), by event time.</summary>
    public required DateTimeOffset OpenTime { get; init; }

    /// <summary>Window end (exclusive): OpenTime + interval.</summary>
    public required DateTimeOffset CloseTime { get; init; }

    /// <summary>Price of the earliest trade in the window (by event time).</summary>
    public required decimal Open { get; init; }
    public required decimal High { get; init; }
    public required decimal Low { get; init; }

    /// <summary>Price of the latest trade in the window (by event time).</summary>
    public required decimal Close { get; init; }

    /// <summary>Total base-asset quantity traded.</summary>
    public required decimal Volume { get; init; }

    /// <summary>Part of <see cref="Volume"/> where the buyer was the aggressor. Volume − BuyVolume = sell volume.</summary>
    public required decimal BuyVolume { get; init; }

    public required int TradeCount { get; init; }

    /// <summary>True once the window has closed (watermark passed CloseTime). Final candles only
    /// change again for late trades.</summary>
    public required bool IsFinal { get; init; }

    /// <summary>Identifies the window: one row per key in storage.</summary>
    [JsonIgnore]
    public string Key => $"{Exchange}:{Symbol}:{Interval}:{OpenTime.UtcTicks}";

    /// <summary>True if this version should replace <paramref name="other"/> (same key).</summary>
    public bool Supersedes(CandleEvent other) =>
        TradeCount > other.TradeCount || (TradeCount == other.TradeCount && IsFinal && !other.IsFinal);
}
