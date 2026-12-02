using System.Text;
using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Ingestor.Publishing;

public interface IMarketDataPublisher
{
    /// <summary>Hands a trade to Kafka. Returns immediately; delivery is confirmed asynchronously.</summary>
    void Publish(TradeEvent trade);

    /// <summary>Hands a book event to Kafka. Returns immediately.</summary>
    void Publish(BookEvent book);
}

/// <summary>
/// Publishes to <see cref="Topics.Trades"/> and <see cref="Topics.Book"/>. Key = symbol, so each
/// symbol's events go to one partition and stay in order. The Kafka message timestamp is the event
/// time, which lets consumers seek by "when it happened".
/// </summary>
public sealed class KafkaPublisher : IMarketDataPublisher, IDisposable
{
    readonly IProducer<string, byte[]> _producer;
    readonly IngestorStatsRegistry _stats;
    readonly ILogger<KafkaPublisher> _logger;

    public KafkaPublisher(IOptions<KafkaOptions> options, IngestorStatsRegistry stats, ILogger<KafkaPublisher> logger)
    {
        _stats = stats;
        _logger = logger;
        _producer = KafkaClients.Producer(options.Value, "tapedeck-ingestor", reason => _logger.LogWarning("kafka: {Reason}", reason));
    }

    public void Publish(TradeEvent trade) => Send(Topics.Trades, trade.Exchange, new Message<string, byte[]>
    {
        Key = trade.Symbol,
        Value = ContractSerializer.Serialize(trade),
        Timestamp = new Timestamp(trade.EventTime),
        Headers = new Headers
        {
            { "exchange", Encoding.UTF8.GetBytes(trade.Exchange) },
            { "event-id", Encoding.UTF8.GetBytes(trade.EventId) },
        },
    });

    public void Publish(BookEvent book) => Send(Topics.Book, book.Exchange, new Message<string, byte[]>
    {
        Key = book.Symbol,
        Value = ContractSerializer.Serialize(book),
        Timestamp = new Timestamp(book.EventTime),
        Headers = new Headers { { "exchange", Encoding.UTF8.GetBytes(book.Exchange) } },
    });

    void Send(string topic, string exchange, Message<string, byte[]> message)
    {
        var stats = _stats.For(exchange);
        try
        {
            _producer.Produce(topic, message, report =>
            {
                // Runs on the Kafka client's background thread once the broker answers.
                if (!report.Error.IsError) { stats.OnPublished(); return; }
                stats.OnDeliveryFailed();
                _logger.LogError("kafka: delivery to {Topic} failed for {Key}: {Reason}", topic, report.Message.Key, report.Error.Reason);
            });
        }
        catch (ProduceException<string, byte[]> ex) when (ex.Error.Code == ErrorCode.Local_QueueFull)
        {
            // The local send buffer is full (Kafka down or far too slow). Drop and count it, rather
            // than blocking the WebSocket reader, which would make the exchange disconnect us.
            stats.OnDeliveryFailed();
            _logger.LogError("kafka: send buffer full, dropped a {Topic} message", topic);
        }
    }

    public void Dispose()
    {
        // Send whatever is still buffered before exiting.
        var remaining = _producer.Flush(TimeSpan.FromSeconds(10));
        if (remaining > 0) _logger.LogWarning("kafka: {Count} messages not delivered at shutdown", remaining);
        _producer.Dispose();
    }
}
