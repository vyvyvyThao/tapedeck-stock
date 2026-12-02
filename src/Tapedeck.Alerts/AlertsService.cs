using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Tapedeck.Alerts.Rules;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Alerts;

/// <summary>
/// The anomaly detector: reads trades, candles and quotes, runs every rule, and publishes what
/// they find to <see cref="Topics.Alerts"/>.
/// </summary>
/// <remarks>
/// <para><b>Warm-up without false alarms.</b> The volume rule needs ~30 minutes of history. On
/// startup the candles partitions are read from 35 minutes back, which fills the history, but alerts
/// are only published once a partition has caught up ("live"). Replayed history never re-alerts.</para>
/// <para>Trades and quotes start at the newest message: their rules need no history.</para>
/// </remarks>
public sealed class AlertsService(
    IOptions<KafkaOptions> kafka,
    IOptions<AlertsOptions> options,
    AlertsStats stats,
    ILogger<AlertsService> logger) : BackgroundService
{
    static readonly string[] InputTopics = [Topics.Trades, Topics.Candles, Topics.Quotes];
    static readonly TimeSpan StaleCheckInterval = TimeSpan.FromSeconds(5);

    readonly LargeTradeRule _largeTrades = new(options.Value.LargeTrade);
    readonly VolumeSpikeRule _volumeSpikes = new(options.Value.VolumeSpike);
    readonly DivergenceRule _divergence = new(options.Value.Divergence);
    readonly StaleFeedRule _staleFeeds = new(options.Value.StaleFeed);
    readonly HashSet<TopicPartition> _live = [];
    IProducer<string, byte[]>? _producer;

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Factory.StartNew(() => Run(stoppingToken), stoppingToken, TaskCreationOptions.LongRunning, TaskScheduler.Default);

    void Run(CancellationToken ct)
    {
        using var producer = KafkaClients.Producer(kafka.Value, "tapedeck-alerts", r => logger.LogWarning("kafka: {Reason}", r));
        _producer = producer;

        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = kafka.Value.BootstrapServers,
            GroupId = "tapedeck-alerts",
            ClientId = "tapedeck-alerts",
            EnableAutoCommit = true,     // for lag monitoring only
            EnablePartitionEof = true,   // marks when each partition is caught up
            AutoOffsetReset = AutoOffsetReset.Latest,
        })
            .SetPartitionsAssignedHandler(OnAssigned)
            .SetPartitionsRevokedHandler((_, revoked) => { foreach (var p in revoked) _live.Remove(p.TopicPartition); })
            .SetErrorHandler((_, e) => logger.LogWarning("kafka: {Reason}", e.Reason))
            .Build();

        consumer.Subscribe(InputTopics);
        logger.LogInformation("watching {Topics}; publishing {Output}", string.Join(", ", InputTopics), Topics.Alerts);

        var nextStaleCheck = DateTimeOffset.UtcNow + StaleCheckInterval;
        try
        {
            while (!ct.IsCancellationRequested)
            {
                try
                {
                    if (consumer.Consume(TimeSpan.FromMilliseconds(50)) is { } result) Handle(result);
                }
                catch (ConsumeException ex)
                {
                    logger.LogWarning("kafka: consume failed: {Reason}", ex.Error.Reason);
                }

                var now = DateTimeOffset.UtcNow;
                if (now >= nextStaleCheck)
                {
                    foreach (var alert in _staleFeeds.Check(now)) Publish(alert);
                    nextStaleCheck = now + StaleCheckInterval;
                }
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
        if (result.IsPartitionEOF)
        {
            if (_live.Add(result.TopicPartition))
                logger.LogDebug("{Partition}: caught up, alerts enabled", result.TopicPartition);
            return;
        }

        var live = _live.Contains(result.TopicPartition);
        stats.OnMessage();

        switch (result.Topic)
        {
            case Topics.Trades when ContractSerializer.DeserializeTrade(result.Message.Value) is { } trade:
                if (live) Publish(_staleFeeds.Observe(trade.Exchange, DateTimeOffset.UtcNow));
                if (live) Publish(_largeTrades.Check(trade));
                break;

            case Topics.Candles when ContractSerializer.DeserializeCandle(result.Message.Value) is { } candle:
                var spike = _volumeSpikes.Check(candle); // always learn, only alert when live
                if (live) Publish(spike);
                break;

            case Topics.Quotes when ContractSerializer.DeserializeQuote(result.Message.Value) is { } quote:
                if (!live) break;
                Publish(_staleFeeds.Observe(quote.Exchange, DateTimeOffset.UtcNow));
                foreach (var alert in _divergence.Check(quote)) Publish(alert);
                break;

            default:
                stats.OnUnreadable();
                break;
        }
    }

    void Publish(AlertEvent? alert)
    {
        if (alert is null) return;
        stats.OnAlert(alert.Rule);

        var level = alert.Severity switch
        {
            AlertSeverity.Critical => LogLevel.Error,
            AlertSeverity.Warning => LogLevel.Warning,
            _ => LogLevel.Information,
        };
        logger.Log(level, "ALERT [{Rule}] {Message}", alert.Rule, alert.Message);

        try
        {
            _producer!.Produce(Topics.Alerts, new Message<string, byte[]>
            {
                Key = alert.Symbol,
                Value = ContractSerializer.Serialize(alert),
                Timestamp = new Timestamp(alert.Time),
            }, report => { if (report.Error.IsError) stats.OnPublishFailed(); });
        }
        catch (ProduceException<string, byte[]> ex)
        {
            stats.OnPublishFailed();
            logger.LogError("kafka: could not publish alert: {Reason}", ex.Error.Reason);
        }
    }

    IEnumerable<TopicPartitionOffset> OnAssigned(IConsumer<string, byte[]> consumer, List<TopicPartition> assigned)
    {
        var candles = assigned.Where(p => p.Topic == Topics.Candles).ToList();
        var warmUpFrom = DateTimeOffset.UtcNow.AddMinutes(-(options.Value.VolumeSpike.Lookback + 5));

        List<TopicPartitionOffset> candleOffsets;
        try
        {
            candleOffsets = KafkaClients.OffsetsFrom(consumer, candles, warmUpFrom).ToList();
        }
        catch (KafkaException ex)
        {
            logger.LogWarning("kafka: offset lookup failed ({Reason}); volume history starts empty", ex.Error.Reason);
            candleOffsets = candles.Select(p => new TopicPartitionOffset(p, Offset.End)).ToList();
        }

        logger.LogInformation("assigned {Count} partitions; candle history from {From:u}", assigned.Count, warmUpFrom);
        return candleOffsets.Concat(assigned.Where(p => p.Topic != Topics.Candles).Select(p => new TopicPartitionOffset(p, Offset.End)));
    }
}
