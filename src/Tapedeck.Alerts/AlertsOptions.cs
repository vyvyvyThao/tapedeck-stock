namespace Tapedeck.Alerts;

/// <summary>The "Alerts" section of appsettings.json: one block per rule.</summary>
public sealed class AlertsOptions
{
    public LargeTradeOptions LargeTrade { get; set; } = new();
    public VolumeSpikeOptions VolumeSpike { get; set; } = new();
    public DivergenceOptions Divergence { get; set; } = new();
    public StaleFeedOptions StaleFeed { get; set; } = new();
}

public sealed class LargeTradeOptions
{
    /// <summary>A trade worth at least this much (price × size, in the quote currency) is "large".</summary>
    public decimal MinNotional { get; set; } = 100_000m;

    /// <summary>At or above this, the alert is critical instead of a warning.</summary>
    public decimal CriticalNotional { get; set; } = 1_000_000m;
}

public sealed class VolumeSpikeOptions
{
    /// <summary>Final 1-minute candles to compare against (a rolling window).</summary>
    public int Lookback { get; set; } = 30;

    /// <summary>No alerts until this many candles of history exist.</summary>
    public int MinHistory { get; set; } = 10;

    /// <summary>Volume must be at least this many times the average…</summary>
    public decimal MinRatio { get; set; } = 3m;

    /// <summary>…and at least this many standard deviations above it (z-score).</summary>
    public double MinZScore { get; set; } = 4;
}

public sealed class DivergenceOptions
{
    /// <summary>Mid prices of the same symbol on two exchanges differ by at least this (1 bp = 0.01%).</summary>
    public decimal ThresholdBps { get; set; } = 20m;

    /// <summary>…continuously for at least this long (by event time), to ignore momentary blips.</summary>
    public double SustainSeconds { get; set; } = 3;

    /// <summary>Quotes further apart in time than this are not compared.</summary>
    public double MaxQuoteAgeSeconds { get; set; } = 5;

    /// <summary>After an alert, stay quiet about the same pair for this long.</summary>
    public double CooldownSeconds { get; set; } = 300;
}

public sealed class StaleFeedOptions
{
    /// <summary>An exchange that sent data before and has been silent this long is "stale".</summary>
    public double AfterSeconds { get; set; } = 30;
}
