using System.Collections.Concurrent;

namespace Tapedeck.Alerts;

public sealed class AlertsStats
{
    long _messages, _unreadable, _publishFailed;
    readonly ConcurrentDictionary<string, long> _byRule = new(StringComparer.Ordinal);

    public void OnMessage() => Interlocked.Increment(ref _messages);
    public void OnUnreadable() => Interlocked.Increment(ref _unreadable);
    public void OnPublishFailed() => Interlocked.Increment(ref _publishFailed);
    public void OnAlert(string rule) => _byRule.AddOrUpdate(rule, 1, (_, n) => n + 1);

    public long Messages => Interlocked.Read(ref _messages);
    public long PublishFailed => Interlocked.Read(ref _publishFailed);
    public string AlertCounts => _byRule.IsEmpty ? "none" : string.Join(", ", _byRule.OrderBy(kv => kv.Key).Select(kv => $"{kv.Key} {kv.Value}"));
}

public sealed class AlertsStatsReporter(AlertsStats stats, ILogger<AlertsStatsReporter> logger) : BackgroundService
{
    static readonly TimeSpan Interval = TimeSpan.FromSeconds(10);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(Interval);
        var previous = stats.Messages;
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                var now = stats.Messages;
                logger.LogInformation("inputs/s {Rate,6:0.0} | alerts so far: {Alerts} | publish failed {Failed}",
                    (now - previous) / Interval.TotalSeconds, stats.AlertCounts, stats.PublishFailed);
                previous = now;
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }
}
