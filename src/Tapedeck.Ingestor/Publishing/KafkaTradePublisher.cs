using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Ingestor.Publishing;

public interface ITradePublisher
{
    /// <summary>Hands a trade to Kafka. Returns immediately; delivery is confirmed asynchronously.</summary>
    void Publish(TradeEvent trade);
}

/// <summary>
/// Publishes trades to <see cref="Topics.Trades"/>. Key = symbol, so each symbol's trades go to one
/// partition and stay in order. The Kafka message timestamp is the trade's event time, which lets
/// replay seek by "when it happened" later.
/// </summary>
public sealed class KafkaTradePublisher : ITradePublisher, IDisposable
{
    readonly IProducer<string, byte[]> _producer;
    readonly IngestorStats _stats;
    readonly ILogger<KafkaTradePublisher> _logger;
    readonly Action<DeliveryReport<string, byte[]>> _onDelivered;

    public KafkaTradePublisher(IOptions<KafkaOptions> options, IngestorStats stats, ILogger<KafkaTradePublisher> logger)
    {
        _stats = stats;
        _logger = logger;
        _onDelivered = OnDelivered;

        var config = new ProducerConfig
        {
            BootstrapServers = options.Value.BootstrapServers,
            ClientId = "tapedeck-ingestor",
            // Wait until the broker has stored the message, and let the producer retry without
            // ever writing a message twice or out of order.
            Acks = Acks.All,
            EnableIdempotence = true,
            // Batch messages for up to 5 ms: much higher throughput for a tiny latency cost.
            LingerMs = 5,
            CompressionType = CompressionType.Lz4,
        };

        _producer = new ProducerBuilder<string, byte[]>(config)
            .SetErrorHandler((_, e) => _logger.LogWarning("kafka: {Reason} (fatal: {Fatal})", e.Reason, e.IsFatal))
            .SetLogHandler((_, m) => { if (m.Level <= SyslogLevel.Warning) _logger.LogWarning("kafka: {Message}", m.Message); })
            .Build();
    }

    public void Publish(TradeEvent trade)
    {
        var message = new Message<string, byte[]>
        {
            Key = trade.Symbol,
            Value = ContractSerializer.Serialize(trade),
            Timestamp = new Timestamp(trade.EventTime),
            Headers = new Headers
            {
                { "exchange", Encoding.UTF8.GetBytes(trade.Exchange) },
                { "event-id", Encoding.UTF8.GetBytes(trade.EventId) },
            },
        };

        try
        {
            _producer.Produce(Topics.Trades, message, _onDelivered);
        }
        catch (ProduceException<string, byte[]> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
        {
            // The local send buffer is full (Kafka down or far too slow). Drop and count it, rather
            // than blocking the WebSocket reader, which would make the exchange disconnect us.
            _stats.OnDeliveryFailed();
            _logger.LogError("kafka: send buffer full, dropped trade {EventId}", trade.EventId);
        }
    }

    /// <summary>Runs on the Kafka client's background thread once the broker answers.</summary>
    void OnDelivered(DeliveryReport<string, byte[]> report)
    {
        if (!report.Error.IsError)
        {
            _stats.OnPublished();
            return;
        }

        _stats.OnDeliveryFailed();
        _logger.LogError("kafka: delivery failed for {Key}: {Reason}", report.Message.Key, report.Error.Reason);
    }

    public void Dispose()
    {
        // Send whatever is still buffered before exiting.
        var remaining = _producer.Flush(TimeSpan.FromSeconds(10));
        if (remaining > 0) _logger.LogWarning("kafka: {Count} trades not delivered at shutdown", remaining);
        _producer.Dispose();
    }
}
