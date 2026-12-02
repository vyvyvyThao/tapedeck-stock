using System.Globalization;
using Tapedeck.Contracts;

namespace Tapedeck.Alerts.Rules;

/// <summary>
/// Flags a 1-minute candle whose volume is far above normal for that exchange and symbol.
/// "Normal" is the mean of the previous <see cref="VolumeSpikeOptions.Lookback"/> final 1-minute
/// candles; a spike must be both a large multiple of the mean and a high z-score (number of
/// standard deviations above the mean), so naturally jumpy markets don't alert constantly.
/// </summary>
/// <remarks>Only the first final version of each candle counts. Live updates are not finished yet,
/// and later corrections would count the same minute twice.</remarks>
public sealed class VolumeSpikeRule(VolumeSpikeOptions options)
{
    const double MaxZ = 99;
    readonly Dictionary<string, History> _streams = new(StringComparer.Ordinal);

    public AlertEvent? Check(CandleEvent candle)
    {
        if (candle.Interval != "1m" || !candle.IsFinal) return null;

        var key = $"{candle.Exchange}:{candle.Symbol}";
        if (!_streams.TryGetValue(key, out var history)) _streams[key] = history = new History();
        if (history.LastOpenTime is { } last && candle.OpenTime <= last) return null; // seen already
        history.LastOpenTime = candle.OpenTime;

        AlertEvent? alert = null;
        if (history.Volumes.Count >= options.MinHistory)
        {
            var mean = history.Volumes.Average();
            var std = (decimal)Math.Sqrt(history.Volumes.Sum(v => (double)((v - mean) * (v - mean))) / history.Volumes.Count);
            var ratio = mean > 0 ? candle.Volume / mean : 0;
            // A perfectly flat history has no spread (std = 0); any rise above it is then an extreme
            // outlier, so cap z at a large finite value instead of dividing by zero.
            var z = std > 0 ? Math.Min((double)((candle.Volume - mean) / std), MaxZ)
                : candle.Volume > mean ? MaxZ : 0;

            if (ratio >= options.MinRatio && z >= options.MinZScore)
            {
                alert = new AlertEvent
                {
                    AlertId = $"volume_spike:{key}:{candle.OpenTime.UtcTicks}",
                    Rule = "volume_spike",
                    Severity = ratio >= options.MinRatio * 2 ? AlertSeverity.Critical : AlertSeverity.Warning,
                    Exchange = candle.Exchange,
                    Symbol = candle.Symbol,
                    Message = string.Create(CultureInfo.InvariantCulture,
                        $"{candle.Symbol} on {candle.Exchange}: 1m volume {candle.Volume:0.####} is {ratio:0.0}× the {history.Volumes.Count}-minute average (z = {z:0.0})"),
                    Time = candle.CloseTime,
                    Values = new Dictionary<string, decimal>
                    {
                        ["volume"] = candle.Volume, ["mean"] = Math.Round(mean, 8), ["ratio"] = Math.Round(ratio, 2), ["z"] = Math.Round((decimal)z, 2),
                    },
                };
            }
        }

        history.Volumes.Enqueue(candle.Volume);
        if (history.Volumes.Count > options.Lookback) history.Volumes.Dequeue();
        return alert;
    }

    sealed class History
    {
        public Queue<decimal> Volumes { get; } = new();
        public DateTimeOffset? LastOpenTime { get; set; }
    }
}
