using System.Collections.Concurrent;

namespace Tapedeck.Ingestor;

/// <summary>Running counters for one exchange, safe to update from the WebSocket loop and the
/// Kafka delivery thread.</summary>
public sealed class IngestorStats(string exchange)
{
    long _connections, _messages, _trades, _duplicates, _rejected, _published, _deliveryFailed, _gaps, _missing;
    long _bookEvents, _checksumFailures, _resyncs;

    public string Exchange => exchange;

    public void OnConnected() => Interlocked.Increment(ref _connections);
    public void OnMessage() => Interlocked.Increment(ref _messages);
    public void OnTrade() => Interlocked.Increment(ref _trades);
    public void OnDuplicate() => Interlocked.Increment(ref _duplicates);
    public void OnRejected(int count) => Interlocked.Add(ref _rejected, count);
    public void OnPublished() => Interlocked.Increment(ref _published);
    public void OnDeliveryFailed() => Interlocked.Increment(ref _deliveryFailed);
    public void OnBookEvent() => Interlocked.Increment(ref _bookEvents);
    public void OnChecksumFailure() => Interlocked.Increment(ref _checksumFailures);
    public void OnResync() => Interlocked.Increment(ref _resyncs);

    public void OnGap(long missing)
    {
        Interlocked.Increment(ref _gaps);
        if (missing > 0) Interlocked.Add(ref _missing, missing);
    }

    public Snapshot Read() => new(
        Interlocked.Read(ref _connections), Interlocked.Read(ref _messages), Interlocked.Read(ref _trades),
        Interlocked.Read(ref _duplicates), Interlocked.Read(ref _rejected), Interlocked.Read(ref _published),
        Interlocked.Read(ref _deliveryFailed), Interlocked.Read(ref _gaps), Interlocked.Read(ref _missing),
        Interlocked.Read(ref _bookEvents), Interlocked.Read(ref _checksumFailures), Interlocked.Read(ref _resyncs));

    public readonly record struct Snapshot(
        long Connections, long Messages, long Trades, long Duplicates, long Rejected,
        long Published, long DeliveryFailed, long Gaps, long MissingMessages,
        long BookEvents, long ChecksumFailures, long Resyncs);
}

/// <summary>One <see cref="IngestorStats"/> per exchange.</summary>
public sealed class IngestorStatsRegistry
{
    readonly ConcurrentDictionary<string, IngestorStats> _byExchange = new(StringComparer.Ordinal);

    public IngestorStats For(string exchange) => _byExchange.GetOrAdd(exchange, e => new IngestorStats(e));
    public IEnumerable<IngestorStats> All => _byExchange.Values.OrderBy(s => s.Exchange, StringComparer.Ordinal);
}

/// <summary>Logs one status line per exchange every 10 seconds.</summary>
public sealed class StatsReporter(IngestorStatsRegistry registry, ILogger<StatsReporter> logger) : BackgroundService
{
    static readonly TimeSpan Interval = TimeSpan.FromSeconds(10);

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(Interval);
        var previous = new Dictionary<string, IngestorStats.Snapshot>();
        try
        {
            while (await timer.WaitForNextTickAsync(stoppingToken))
            {
                foreach (var stats in registry.All)
                {
                    var now = stats.Read();
                    var before = previous.GetValueOrDefault(stats.Exchange);
                    var seconds = Interval.TotalSeconds;
                    logger.LogInformation(
                        "{Exchange,-8} msgs/s {MsgRate,6:0.0} | trades/s {TradeRate,5:0.0} | book events/s {BookRate,6:0.0} | " +
                        "published {Published} (failed {Failed}) | dupes {Duplicates} | gaps {Gaps} | checksum fails {Checksum} | resyncs {Resyncs} | connections {Connections}",
                        stats.Exchange, (now.Messages - before.Messages) / seconds, (now.Trades - before.Trades) / seconds,
                        (now.BookEvents - before.BookEvents) / seconds, now.Published, now.DeliveryFailed, now.Duplicates,
                        now.Gaps, now.ChecksumFailures, now.Resyncs, now.Connections);
                    previous[stats.Exchange] = now;
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }
}
