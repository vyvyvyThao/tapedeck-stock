using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Tapedeck.Candles.Aggregation;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Candles;

/// <summary>
/// Reads <see cref="Topics.Trades"/>, builds candles, and publishes every change to
/// <see cref="Topics.Candles"/>.
/// </summary>
/// <remarks>
/// <para><b>State lives in memory and is rebuilt from Kafka.</b> When this service is given a
/// partition, it does not resume from a saved offset. It seeks back by time to the oldest moment
/// that can still affect an open candle (<see cref="AggregatorSettings.RebuildFrom"/>, at most about
/// an hour) and replays from there. Kafka keeps 7 days of trades, so the input is always there.
/// Re-published candles are identical to the stored ones, and the store ignores them.</para>
/// <para><b>One aggregator per partition.</b> A symbol always lives in one partition, so if Kafka
/// moves a partition to another instance, its state can simply be dropped here and rebuilt there.</para>
/// <para>Offsets are still committed (automatically), but only so Kafka can report consumer lag.</para>
/// </remarks>
public sealed class CandleAggregatorService(
    IOptions<KafkaOptions> kafka,
    IOptions<CandlesOptions> options,
    CandlesStats stats,
    ILogger<CandleAggregatorService> logger) : BackgroundService
{
    readonly Dictionary<int, PartitionState> _partitions = [];
    readonly AggregatorSettings _settings = new()
    {
        OutOfOrderness = TimeSpan.FromSeconds(options.Value.OutOfOrdernessSeconds),
        AllowedLateness = TimeSpan.FromSeconds(options.Value.AllowedLatenessSeconds),
    };

    IProducer<string, byte[]>? _producer;

    // Consume() blocks, so the loop gets its own thread instead of tying up a thread-pool thread.
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Factory.StartNew(() => Run(stoppingToken), stoppingToken, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    void Run(CancellationToken ct)
    {
        using var producer = new ProducerBuilder<string, byte[]>(new ProducerConfig
        {
            BootstrapServers = kafka.Value.BootstrapServers,
            ClientId = "tapedeck-candles",
            Acks = Acks.All,
            EnableIdempotence = true,
            LingerMs = 5,
            CompressionType = CompressionType.Lz4,
        }).Build();
        _producer = producer;

        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = kafka.Value.BootstrapServers,
            GroupId = "tapedeck-candles",
            ClientId = "tapedeck-candles",
            EnableAutoCommit = true,      // for lag monitoring only; start positions are chosen below
            EnablePartitionEof = true,    // tells us when a partition is caught up (= live)
            AutoOffsetReset = AutoOffsetReset.Latest,
        })
            .SetPartitionsAssignedHandler(OnAssigned)
            .SetPartitionsRevokedHandler((_, revoked) => OnRevoked(revoked.Select(p => p.TopicPartition)))
            .SetPartitionsLostHandler((_, lost) => OnRevoked(lost.Select(p => p.TopicPartition)))
            .SetErrorHandler((_, e) => logger.LogWarning("kafka: {Reason}", e.Reason))
            .Build();

        consumer.Subscribe(Topics.Trades);
        logger.LogInformation("reading {Input}, publishing {Output}; intervals {Intervals}", Topics.Trades, Topics.Candles,
            string.Join(", ", _settings.Intervals.Select(i => i.Name)));

        var publishEvery = TimeSpan.FromMilliseconds(options.Value.PublishIntervalMs);
        var nextPublish = DateTimeOffset.UtcNow + publishEvery;

        try
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    var result = consumer.Consume(TimeSpan.FromMilliseconds(20));
                    if (result is not null) Handle(result);
                }
                catch (ConsumeException ex)
                {
                    logger.LogWarning("kafka: consume failed: {Reason}", ex.Error.Reason);
                }

                if (DateTimeOffset.UtcNow >= nextPublish)
                {
                    PublishChanges(_partitions.Values);
                    nextPublish = DateTimeOffset.UtcNow + publishEvery;
                }
            }
        }
        finally
        {
            PublishChanges(_partitions.Values);
            consumer.Close(); // leave the group cleanly so partitions move to other instances at once
            producer.Flush(TimeSpan.FromSeconds(10));
        }
    }

    void Handle(ConsumeResult<string, byte[]> result)
    {
        if (!_partitions.TryGetValue(result.Partition.Value, out var partition)) return;

        if (result.IsPartitionEOF)
        {
            if (!partition.Live) logger.LogInformation("partition {Partition}: caught up, now live", result.Partition.Value);
            partition.Live = true;
            return;
        }

        if (ContractSerializer.DeserializeTrade(result.Message.Value) is not { } trade)
        {
            stats.OnUnreadable();
            logger.LogWarning("skipped unreadable message at {Offset}", result.TopicPartitionOffset);
            return;
        }

        stats.OnTrade(partition.Aggregator.Add(trade));
    }

    /// <summary>Publishes every candle that changed since the last call. In live mode, first moves
    /// quiet symbols' watermarks forward with the wall clock so their candles can become final.</summary>
    void PublishChanges(IEnumerable<PartitionState> partitions)
    {
        var idleWatermark = DateTimeOffset.UtcNow - TimeSpan.FromSeconds(options.Value.IdleWatermarkLagSeconds);

        foreach (var partition in partitions)
        {
            if (partition.Live && options.Value.UseWallClockForIdleSymbols)
                partition.Aggregator.AdvanceAll(idleWatermark);

            foreach (var candle in partition.Aggregator.DrainChanges())
            {
                var message = new Message<string, byte[]>
                {
                    Key = candle.Symbol,
                    Value = ContractSerializer.Serialize(candle),
                    Timestamp = new Timestamp(candle.OpenTime),
                };
                try
                {
                    _producer!.Produce(Topics.Candles, message, report =>
                    {
                        if (report.Error.IsError) stats.OnPublishFailed();
                        else stats.OnPublished();
                    });
                }
                catch (ProduceException<string, byte[]> ex)
                {
                    stats.OnPublishFailed();
                    logger.LogError("kafka: could not publish candle {Key}: {Reason}", candle.Key, ex.Error.Reason);
                }
            }
        }
    }

    /// <summary>Kafka gave us partitions: start each with empty state, positioned far enough back
    /// to rebuild every candle that can still change.</summary>
    IEnumerable<TopicPartitionOffset> OnAssigned(IConsumer<string, byte[]> consumer, List<TopicPartition> assigned)
    {
        var from = _settings.RebuildFrom(DateTimeOffset.UtcNow);

        foreach (var p in assigned)
            _partitions[p.Partition.Value] = new PartitionState(new CandleAggregator(_settings));

        try
        {
            // An offset of "End" means no trades since `from`: just wait for new ones.
            var offsets = KafkaClients.OffsetsFrom(consumer, assigned, from).ToList();
            logger.LogInformation("assigned partitions {Partitions}; rebuilding from {From:u}",
                string.Join(",", assigned.Select(p => p.Partition.Value)), from);
            return offsets;
        }
        catch (KafkaException ex)
        {
            // Without the time lookup we cannot rebuild; start live rather than stop the service.
            logger.LogError("kafka: could not look up rebuild offsets ({Reason}); starting from the newest trades, " +
                "so open candles may be incomplete until their windows roll over", ex.Error.Reason);
            return assigned.Select(p => new TopicPartitionOffset(p, Offset.End));
        }
    }

    void OnRevoked(IEnumerable<TopicPartition> revoked)
    {
        var gone = revoked.Select(p => p.Partition.Value).Where(_partitions.ContainsKey).ToList();
        PublishChanges(gone.Select(p => _partitions[p]));
        foreach (var p in gone) _partitions.Remove(p);
        logger.LogInformation("released partitions {Partitions}", string.Join(",", gone));
    }

    sealed class PartitionState(CandleAggregator aggregator)
    {
        public CandleAggregator Aggregator { get; } = aggregator;

        /// <summary>True once we have read up to the end of the partition: from then on, data is live.</summary>
        public bool Live { get; set; }
    }
}
