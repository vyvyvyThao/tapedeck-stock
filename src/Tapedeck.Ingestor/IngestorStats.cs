namespace Tapedeck.Ingestor;

/// <summary>Running counters, safe to update from the WebSocket loop and the Kafka delivery thread.</summary>
/// <remarks>Milestone 7 replaces the log line with OpenTelemetry metrics; the counters stay.</remarks>
public sealed class IngestorStats
{
    long _connections, _messages, _trades, _duplicates, _rejected, _published, _deliveryFailed, _gaps, _missing;

    public void OnConnected() => Interlocked.Increment(ref _connections);
    public void OnMessage() => Interlocked.Increment(ref _messages);
    public void OnTrade() => Interlocked.Increment(ref _trades);
    public void OnDuplicate() => Interlocked.Increment(ref _duplicates);
    public void OnRejected(int count) => Interlocked.Add(ref _rejected, count);
    public void OnPublished() => Interlocked.Increment(ref _published);
    public void OnDeliveryFailed() => Interlocked.Increment(ref _deliveryFailed);

    public void OnGap(long missing)
    {
        Interlocked.Increment(ref _gaps);
        if (missing > 0) Interlocked.Add(ref _missing, missing);
    }

    public Snapshot Read() => new(
        Interlocked.Read(ref _connections), Interlocked.Read(ref _messages), Interlocked.Read(ref _trades),
        Interlocked.Read(ref _duplicates), Interlocked.Read(ref _rejected), Interlocked.Read(ref _published),
        Interlocked.Read(ref _deliveryFailed), Interlocked.Read(ref _gaps), Interlocked.Read(ref _missing));

    public readonly record struct Snapshot(
        long Connections, long Messages, long Trades, long Duplicates, long Rejected,
        long Published, long DeliveryFailed, long Gaps, long MissingMessages);
}

/// <summary>Logs one status line every 10 seconds.</summary>
public sealed class StatsReporter(IngestorStats stats, ILogger<StatsReporter> logger) : BackgroundService
{
    static readonly TimeSpan Interval = TimeSpan.FromSeconds(10);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(Interval);
        var previous = stats.Read();
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                var now = stats.Read();
                var seconds = Interval.TotalSeconds;
                logger.LogInformation(
                    "msgs/s {MsgRate,6:0.0} | trades/s {TradeRate,6:0.0} | published {Published} (failed {Failed}) | " +
                    "duplicates {Duplicates} | rejected {Rejected} | gaps {Gaps} ({Missing} msgs lost) | connections {Connections}",
                    (now.Messages - previous.Messages) / seconds, (now.Trades - previous.Trades) / seconds,
                    now.Published, now.DeliveryFailed, now.Duplicates, now.Rejected, now.Gaps, now.MissingMessages,
                    now.Connections);
                previous = now;
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }
}
