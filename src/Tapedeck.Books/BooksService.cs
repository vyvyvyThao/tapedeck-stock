using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Books;

/// <summary>The "Books" section of appsettings.json.</summary>
public sealed class BooksOptions
{
    /// <summary>How far back to start reading on startup. Must exceed the Ingestor's keyframe
    /// interval, so a snapshot of every book is guaranteed to be in range.</summary>
    public int StartBackSeconds { get; set; } = 20;

    public int QuoteIntervalMs { get; set; } = 100;
    public int DepthIntervalMs { get; set; } = 250;

    /// <summary>Levels per side in md.depth.v1.</summary>
    public int DepthLevels { get; set; } = 20;
}

/// <summary>
/// The order-book builder: reads <see cref="Topics.Book"/>, rebuilds and validates every book, and
/// publishes best bid/ask to <see cref="Topics.Quotes"/> and the top levels to <see cref="Topics.Depth"/>.
/// </summary>
/// <remarks>
/// <para>Like the candle aggregator, it keeps state in memory and rebuilds it from Kafka: on
/// startup it reads from a few seconds back, waits for each book's next snapshot (keyframe), and
/// from then on applies deltas. No offsets are needed to resume.</para>
/// <para>Quotes and depth are <b>conflated</b>: instead of one message per book change (hundreds
/// per second), the latest state is published at a fixed rate, and only if it changed.</para>
/// </remarks>
public sealed class BooksService(
    IOptions<KafkaOptions> kafka,
    IOptions<BooksOptions> options,
    BooksStats stats,
    ILogger<BooksService> logger) : BackgroundService
{
    readonly Dictionary<string, BookReplica> _books = new(StringComparer.Ordinal);
    readonly Dictionary<string, int> _partitionOf = new(StringComparer.Ordinal);
    readonly Dictionary<string, QuoteEvent> _lastQuote = new(StringComparer.Ordinal);
    readonly HashSet<string> _depthChanged = new(StringComparer.Ordinal);
    IProducer<string, byte[]>? _producer;

    public IReadOnlyCollection<BookReplica> Books => _books.Values;

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Factory.StartNew(() => Run(stoppingToken), stoppingToken, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    void Run(CancellationToken ct)
    {
        using var producer = KafkaClients.Producer(kafka.Value, "tapedeck-books", r => logger.LogWarning("kafka: {Reason}", r));
        _producer = producer;

        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = kafka.Value.BootstrapServers,
            GroupId = "tapedeck-books",
            ClientId = "tapedeck-books",
            EnableAutoCommit = true, // for lag monitoring only; start positions are chosen below
            AutoOffsetReset = AutoOffsetReset.Latest,
        })
            .SetPartitionsAssignedHandler(OnAssigned)
            .SetPartitionsRevokedHandler((_, revoked) => OnRevoked(revoked.Select(p => p.Partition.Value)))
            .SetPartitionsLostHandler((_, lost) => OnRevoked(lost.Select(p => p.Partition.Value)))
            .SetErrorHandler((_, e) => logger.LogWarning("kafka: {Reason}", e.Reason))
            .Build();

        consumer.Subscribe(Topics.Book);
        logger.LogInformation("rebuilding books from {Input}; publishing {Quotes} and {Depth}", Topics.Book, Topics.Quotes, Topics.Depth);

        var nextQuotes = DateTime.UtcNow;
        var nextDepth = DateTime.UtcNow;
        try
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    if (consumer.Consume(TimeSpan.FromMilliseconds(20)) is { } result) Handle(result);
                }
                catch (ConsumeException ex)
                {
                    logger.LogWarning("kafka: consume failed: {Reason}", ex.Error.Reason);
                }

                var now = DateTime.UtcNow;
                if (now >= nextQuotes) { PublishQuotes(); nextQuotes = now.AddMilliseconds(options.Value.QuoteIntervalMs); }
                if (now >= nextDepth) { PublishDepth(); nextDepth = now.AddMilliseconds(options.Value.DepthIntervalMs); }
            }
        }
        finally
        {
            consumer.Close();
            producer.Flush(TimeSpan.FromSeconds(10));
        }
    }

    void Handle(ConsumeResult<string, byte[]> result)
    {
        if (ContractSerializer.DeserializeBook(result.Message.Value) is not { } ev)
        {
            stats.OnUnreadable();
            return;
        }

        var key = $"{ev.Exchange}:{ev.Symbol}";
        if (!_books.TryGetValue(key, out var book))
        {
            _books[key] = book = new BookReplica(ev.Exchange, ev.Symbol);
            _partitionOf[key] = result.Partition.Value;
        }

        var wasInSync = book.InSync;
        var outcome = book.Apply(ev);
        stats.On(outcome);

        switch (outcome)
        {
            case BookApplyResult.Gap:
                logger.LogWarning("{Book}: sequence gap at {Sequence}; waiting for the next snapshot", key, ev.Sequence);
                break;
            case BookApplyResult.ChecksumMismatch:
                logger.LogWarning("{Book}: checksum mismatch at {Sequence}; waiting for the next snapshot", key, ev.Sequence);
                break;
            case BookApplyResult.Snapshot when !wasInSync:
                logger.LogInformation("{Book}: in sync from snapshot {Sequence}", key, ev.Sequence);
                break;
        }

        if (outcome != BookApplyResult.WaitingForSnapshot || wasInSync) _depthChanged.Add(key);
    }

    void PublishQuotes()
    {
        foreach (var (key, book) in _books)
        {
            if (book.Quote() is not { } quote) continue;
            if (_lastQuote.TryGetValue(key, out var last) && SameTop(last, quote)) continue;
            _lastQuote[key] = quote;
            Send(Topics.Quotes, quote.Symbol, ContractSerializer.Serialize(quote), quote.EventTime);
            stats.OnQuote();
        }
    }

    void PublishDepth()
    {
        foreach (var key in _depthChanged)
        {
            var depth = _books[key].Depth(options.Value.DepthLevels);
            Send(Topics.Depth, key, ContractSerializer.Serialize(depth), depth.EventTime); // key "exchange:symbol" → compaction keeps the latest
        }
        _depthChanged.Clear();
    }

    static bool SameTop(QuoteEvent a, QuoteEvent b) =>
        a.BidPrice == b.BidPrice && a.BidSize == b.BidSize && a.AskPrice == b.AskPrice && a.AskSize == b.AskSize;

    void Send(string topic, string key, byte[] value, DateTimeOffset time)
    {
        try
        {
            _producer!.Produce(topic, new Message<string, byte[]> { Key = key, Value = value, Timestamp = new Timestamp(time) },
                report => { if (report.Error.IsError) stats.OnPublishFailed(); });
        }
        catch (ProduceException<string, byte[]> ex)
        {
            stats.OnPublishFailed();
            logger.LogError("kafka: could not publish to {Topic}: {Reason}", topic, ex.Error.Reason);
        }
    }

    IEnumerable<TopicPartitionOffset> OnAssigned(IConsumer<string, byte[]> consumer, List<TopicPartition> assigned)
    {
        var from = DateTimeOffset.UtcNow.AddSeconds(-options.Value.StartBackSeconds);
        logger.LogInformation("assigned partitions {Partitions}; reading from {From:u}", string.Join(",", assigned.Select(p => p.Partition.Value)), from);
        try
        {
            return KafkaClients.OffsetsFrom(consumer, assigned, from).ToList();
        }
        catch (KafkaException ex)
        {
            // Starting at the end only delays sync until the next keyframe.
            logger.LogWarning("kafka: offset lookup failed ({Reason}); starting from the end", ex.Error.Reason);
            return assigned.Select(p => new TopicPartitionOffset(p, Offset.End));
        }
    }

    void OnRevoked(IEnumerable<int> partitions)
    {
        var gone = partitions.ToHashSet();
        foreach (var key in _partitionOf.Where(kv => gone.Contains(kv.Value)).Select(kv => kv.Key).ToList())
        {
            _books.Remove(key);
            _partitionOf.Remove(key);
            _lastQuote.Remove(key);
            _depthChanged.Remove(key);
        }
    }
}
