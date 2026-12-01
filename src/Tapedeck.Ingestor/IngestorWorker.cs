using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;
using Tapedeck.Contracts;
using Tapedeck.Ingestor.Connection;
using Tapedeck.Ingestor.Exchanges;
using Tapedeck.Ingestor.Pipeline;
using Tapedeck.Streaming;
using Tapedeck.Ingestor.Publishing;

namespace Tapedeck.Ingestor;

/// <summary>
/// The ingest pipeline for one exchange:
/// <code>
/// WebSocket message → parse (adapter) → check sequence → drop duplicate trades → publish to Kafka
/// </code>
/// </summary>
public sealed class IngestorWorker(
    IExchangeAdapter adapter,
    ITradePublisher publisher,
    IOptions<IngestorOptions> options,
    IngestorStats stats,
    ILogger<IngestorWorker> logger) : BackgroundService
{
    readonly SequenceGapDetector _gaps = new();
    readonly RecentTradeFilter _seen = new();
    readonly List<TradeEvent> _trades = []; // reused for every message to avoid allocations

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var symbols = options.Value.Symbols;
        logger.LogInformation("{Exchange}: ingesting trades for {Symbols} into {Topic}",
            adapter.Exchange, string.Join(", ", symbols), Topics.Trades);

        var connection = new ExchangeConnection(adapter.Exchange, adapter.Endpoint, () => adapter.SubscribeMessages(symbols), logger);
        return connection.RunAsync(OnConnected, OnMessage, stoppingToken);
    }

    void OnConnected()
    {
        stats.OnConnected();
        _gaps.Reset();
    }

    void OnMessage(ReadOnlyMemory<byte> raw, DateTimeOffset receivedAt)
    {
        stats.OnMessage();

        FeedMessage message;
        _trades.Clear();
        try
        {
            using var doc = JsonDocument.Parse(raw);
            message = adapter.Parse(doc.RootElement, receivedAt, _trades);
        }
        catch (JsonException)
        {
            logger.LogWarning("{Exchange}: message is not valid JSON: {Text}", adapter.Exchange, Truncate(raw));
            return;
        }

        if (message.Sequence is { } sequence && _gaps.Observe(sequence) is { } gap)
        {
            stats.OnGap(gap.Missing);
            logger.LogWarning("{Exchange}: sequence gap, expected {Expected} but got {Received} ({Missing} messages lost)",
                adapter.Exchange, gap.Expected, gap.Received, gap.Missing);
        }

        switch (message.Kind)
        {
            case FeedMessageKind.Error:
                logger.LogError("{Exchange}: exchange error: {Detail}", adapter.Exchange, message.Detail);
                return;
            case FeedMessageKind.SubscriptionAck:
                logger.LogInformation("{Exchange}: subscribed: {Detail}", adapter.Exchange, message.Detail);
                return;
            case FeedMessageKind.Other:
                logger.LogDebug("{Exchange}: unhandled message: {Detail}", adapter.Exchange, message.Detail);
                return;
        }

        if (message.Rejected > 0)
        {
            stats.OnRejected(message.Rejected);
            logger.LogWarning("{Exchange}: skipped {Count} malformed trades: {Text}", adapter.Exchange, message.Rejected, Truncate(raw));
        }

        // Snapshots list trades newest first; publish oldest first so each symbol's topic stays in time order.
        if (message.Kind == FeedMessageKind.TradeSnapshot) _trades.Reverse();

        foreach (var trade in _trades)
        {
            if (!_seen.IsNew(trade.Exchange, trade.Symbol, trade.TradeId))
            {
                stats.OnDuplicate();
                continue;
            }

            stats.OnTrade();
            publisher.Publish(trade);
        }
    }

    static string Truncate(ReadOnlyMemory<byte> raw)
    {
        var text = Encoding.UTF8.GetString(raw.Span);
        return text.Length <= 300 ? text : text[..300] + "…";
    }
}
