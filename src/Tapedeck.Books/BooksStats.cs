namespace Tapedeck.Books;

public sealed class BooksStats
{
    long _events, _snapshots, _applied, _gaps, _checksumMismatches, _waiting, _quotes, _unreadable, _publishFailed;

    public void On(BookApplyResult result)
    {
        Interlocked.Increment(ref _events);
        switch (result)
        {
            case BookApplyResult.Snapshot: Interlocked.Increment(ref _snapshots); break;
            case BookApplyResult.Applied: Interlocked.Increment(ref _applied); break;
            case BookApplyResult.Gap: Interlocked.Increment(ref _gaps); break;
            case BookApplyResult.ChecksumMismatch: Interlocked.Increment(ref _checksumMismatches); break;
            case BookApplyResult.WaitingForSnapshot: Interlocked.Increment(ref _waiting); break;
        }
    }

    public void OnQuote() => Interlocked.Increment(ref _quotes);
    public void OnUnreadable() => Interlocked.Increment(ref _unreadable);
    public void OnPublishFailed() => Interlocked.Increment(ref _publishFailed);

    public Snapshot Read() => new(
        Interlocked.Read(ref _events), Interlocked.Read(ref _snapshots), Interlocked.Read(ref _applied),
        Interlocked.Read(ref _gaps), Interlocked.Read(ref _checksumMismatches), Interlocked.Read(ref _waiting),
        Interlocked.Read(ref _quotes), Interlocked.Read(ref _unreadable), Interlocked.Read(ref _publishFailed));

    public readonly record struct Snapshot(long Events, long Snapshots, long Applied, long Gaps, long ChecksumMismatches,
        long Waiting, long Quotes, long Unreadable, long PublishFailed);
}

public sealed class BooksStatsReporter(BooksStats stats, ILogger<BooksStatsReporter> logger) : BackgroundService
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
                    "book events/s {Rate,6:0.0} | quotes/s {QuoteRate,5:0.0} | snapshots {Snapshots} | gaps {Gaps} | checksum mismatches {Mismatches} | " +
                    "skipped while out of sync {Waiting} | publish failed {Failed}",
                    (now.Events - previous.Events) / Interval.TotalSeconds, (now.Quotes - previous.Quotes) / Interval.TotalSeconds,
                    now.Snapshots, now.Gaps, now.ChecksumMismatches, now.Waiting, now.PublishFailed);
                previous = now;
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }
}
