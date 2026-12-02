using System.Text.Json.Serialization;

namespace Tapedeck.Contracts;

public enum AlertSeverity
{
    [JsonStringEnumMemberName("info")] Info,
    [JsonStringEnumMemberName("warning")] Warning,
    [JsonStringEnumMemberName("critical")] Critical,
}

/// <summary>Something unusual the Alerts service noticed. Published to <see cref="Topics.Alerts"/>.</summary>
public sealed record AlertEvent
{
    /// <summary>Deterministic id (rule + stream + time), so the same alert re-detected after a
    /// restart has the same id and readers can drop the repeat.</summary>
    public required string AlertId { get; init; }

    /// <summary>"large_trade", "volume_spike", "price_divergence", "stale_feed" or "feed_recovered".</summary>
    public required string Rule { get; init; }

    public required AlertSeverity Severity { get; init; }

    /// <summary>Exchange concerned, or "*" when the alert compares exchanges.</summary>
    public required string Exchange { get; init; }

    /// <summary>Symbol concerned, or "*" for an exchange-wide alert.</summary>
    public required string Symbol { get; init; }

    /// <summary>One line for people, e.g. "BTC-USD 1m volume 42.1 is 6.3× the 30-minute average".</summary>
    public required string Message { get; init; }

    /// <summary>When the detected situation happened (event time where available).</summary>
    public required DateTimeOffset Time { get; init; }

    /// <summary>The numbers behind the alert, for charts and later analysis.</summary>
    public IReadOnlyDictionary<string, decimal> Values { get; init; } = new Dictionary<string, decimal>();
}
