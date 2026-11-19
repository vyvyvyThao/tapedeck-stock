using System.Collections.Concurrent;

namespace FeedProbe;

/// <summary>Counts messages, items and bytes; samples per-second rates; prints a status line
/// every few seconds; and builds the end-of-run summary.</summary>
sealed class Stats
{
    const int PrintEverySeconds = 5;

    long _messages, _items, _snapshotItems, _bytes, _reconnects;
    readonly ConcurrentDictionary<string, long> _byLabel = new(StringComparer.Ordinal);
    readonly List<(long Messages, long Items)> _perSecond = [];

    /// <summary>Snapshot items (e.g. the full initial order book) are counted separately so a
    /// one-off snapshot does not distort the steady-state items/sec numbers.</summary>
    public void OnMessage(int bytes, int items, string label, bool isSnapshot)
    {
        Interlocked.Increment(ref _messages);
        Interlocked.Add(ref isSnapshot ? ref _snapshotItems : ref _items, items);
        Interlocked.Add(ref _bytes, bytes);
        _byLabel.AddOrUpdate(label, 1, (_, n) => n + 1);
    }

    public void OnReconnect() => Interlocked.Increment(ref _reconnects);

    public async Task ReportLoopAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        long lastMessages = 0, lastItems = 0, lastBytes = 0;
        long windowMessages = 0, windowItems = 0, windowBytes = 0, windowPeakItems = 0;
        var seconds = 0;

        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                long messages = Interlocked.Read(ref _messages), items = Interlocked.Read(ref _items), bytes = Interlocked.Read(ref _bytes);
                long dMessages = messages - lastMessages, dItems = items - lastItems, dBytes = bytes - lastBytes;
                (lastMessages, lastItems, lastBytes) = (messages, items, bytes);

                lock (_perSecond) _perSecond.Add((dMessages, dItems));
                windowMessages += dMessages; windowItems += dItems; windowBytes += dBytes;
                windowPeakItems = Math.Max(windowPeakItems, dItems);

                if (++seconds % PrintEverySeconds != 0) continue;

                Console.WriteLine(
                    $"[{TimeSpan.FromSeconds(seconds):hh\\:mm\\:ss}] " +
                    $"msgs/s {windowMessages / (double)PrintEverySeconds,8:0.0} | " +
                    $"items/s {windowItems / (double)PrintEverySeconds,8:0.0} (peak {windowPeakItems,6}) | " +
                    $"KB/s {windowBytes / 1024.0 / PrintEverySeconds,7:0.0} | " +
                    $"total msgs {messages,9} | reconnects {Interlocked.Read(ref _reconnects)}");
                windowMessages = windowItems = windowBytes = windowPeakItems = 0;
            }
        }
        catch (OperationCanceledException)
        {
            // Normal shutdown.
        }
    }

    public Summary BuildSummary(Options options, string exchange, DateTimeOffset started, DateTimeOffset ended,
        string? recordingFile, long? recordingBytes)
    {
        List<(long Messages, long Items)> samples;
        lock (_perSecond) samples = [.. _perSecond];

        var duration = (ended - started).TotalSeconds;
        long messages = Interlocked.Read(ref _messages), items = Interlocked.Read(ref _items);

        return new Summary(
            Exchange: exchange,
            Channel: options.Channel,
            Symbols: options.Symbols,
            StartedUtc: started,
            EndedUtc: ended,
            DurationSeconds: Math.Round(duration, 1),
            Messages: messages,
            Items: items,
            SnapshotItems: Interlocked.Read(ref _snapshotItems),
            Bytes: Interlocked.Read(ref _bytes),
            Reconnects: Interlocked.Read(ref _reconnects),
            MessagesPerSecond: Rates.From(samples.Select(s => s.Messages).ToList(), messages, duration),
            ItemsPerSecond: Rates.From(samples.Select(s => s.Items).ToList(), items, duration),
            MessagesByType: _byLabel.OrderByDescending(kv => kv.Value).ToDictionary(kv => kv.Key, kv => kv.Value),
            RecordingFile: recordingFile,
            RecordingBytes: recordingBytes);
    }
}

sealed record Rates(double Average, double Median, double P95, long Peak)
{
    public static Rates From(List<long> perSecond, long total, double durationSeconds)
    {
        if (perSecond.Count == 0) return new Rates(0, 0, 0, 0);
        perSecond.Sort();
        double Percentile(double p) => perSecond[(int)Math.Min(perSecond.Count - 1, Math.Ceiling(p * perSecond.Count) - 1)];
        return new Rates(
            Average: Math.Round(durationSeconds > 0 ? total / durationSeconds : 0, 1),
            Median: Percentile(0.50),
            P95: Percentile(0.95),
            Peak: perSecond[^1]);
    }
}

sealed record Summary(
    string Exchange,
    string Channel,
    IReadOnlyList<string> Symbols,
    DateTimeOffset StartedUtc,
    DateTimeOffset EndedUtc,
    double DurationSeconds,
    long Messages,
    long Items,
    long SnapshotItems,
    long Bytes,
    long Reconnects,
    Rates MessagesPerSecond,
    Rates ItemsPerSecond,
    IReadOnlyDictionary<string, long> MessagesByType,
    string? RecordingFile,
    long? RecordingBytes);
