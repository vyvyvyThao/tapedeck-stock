namespace Tapedeck.Candles;

/// <summary>The "Candles" section of appsettings.json.</summary>
public sealed class CandlesOptions
{
    /// <summary>See AggregatorSettings.OutOfOrderness.</summary>
    public double OutOfOrdernessSeconds { get; set; } = 2;

    /// <summary>See AggregatorSettings.AllowedLateness.</summary>
    public double AllowedLatenessSeconds { get; set; } = 30;

    /// <summary>
    /// Live mode: once a partition is caught up, also move watermarks forward with the wall clock
    /// (now − <see cref="IdleWatermarkLagSeconds"/>), so quiet symbols still get final candles.
    /// Turn off for replay, where only event time may drive results.
    /// </summary>
    public bool UseWallClockForIdleSymbols { get; set; } = true;

    /// <summary>Must exceed the exchange-to-us delay plus clock skew, or live trades look late.</summary>
    public double IdleWatermarkLagSeconds { get; set; } = 5;

    /// <summary>How often changed candles are published. Lower = fresher dashboard, more messages.</summary>
    public int PublishIntervalMs { get; set; } = 100;
}
