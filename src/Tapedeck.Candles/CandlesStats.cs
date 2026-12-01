namespace Tapedeck.Candles;

/// <summary>Counters for both pipelines in this service, logged every 10 seconds.</summary>
public sealed class CandlesStats
{
    long _trades, _duplicates, _unreadable, _live, _corrected, _dropped, _published, _publishFailed, _rowsWritten, _storeBatches;

    public void OnTrade(Aggregation.TradeResult r)
    {
        Interlocked.Increment(ref _trades);
        if (r.Duplicate) Interlocked.Increment(ref _duplicates);
        Interlocked.Add(ref _live, r.Live);
        Interlocked.Add(ref _corrected, r.Corrected);
        Interlocked.Add(ref _dropped, r.Dropped);
    }

    public void OnUnreadable() => Interlocked.Increment(ref _unreadable);
    public void OnPublished() => Interlocked.Increment(ref _published);
    public void OnPublishFailed() => Interlocked.Increment(ref _publishFailed);

    public void OnStored(int rows)
    {
        Interlocked.Add(ref _rowsWritten, rows);
        Interlocked.Increment(ref _storeBatches);
    }

    public Snapshot Read() => new(
        Interlocked.Read(ref _trades), Interlocked.Read(ref _duplicates), Interlocked.Read(ref _unreadable),
        Interlocked.Read(ref _live), Interlocked.Read(ref _corrected), Interlocked.Read(ref _dropped),
        Interlocked.Read(ref _published), Interlocked.Read(ref _publishFailed),
        Interlocked.Read(ref _rowsWritten), Interlocked.Read(ref _storeBatches));

    public readonly record struct Snapshot(
        long Trades, long Duplicates, long Unreadable, long Live, long Corrected, long Dropped,
        long Published, long PublishFailed, long RowsWritten, long StoreBatches);
}

public sealed class CandlesStatsReporter(CandlesStats stats, ILogger<CandlesStatsReporter> logger) : BackgroundService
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
                logger.LogInformation(
                    "trades/s {TradeRate,6:0.0} | candle updates/s {CandleRate,6:0.0} | corrections {Corrected} | too late {Dropped} | " +
                    "duplicates {Duplicates} | publish failed {Failed} | rows stored {Rows}",
                    (now.Trades - previous.Trades) / Interval.TotalSeconds,
                    (now.Published - previous.Published) / Interval.TotalSeconds,
                    now.Corrected, now.Dropped, now.Duplicates, now.PublishFailed, now.RowsWritten);
                previous = now;
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }
}
