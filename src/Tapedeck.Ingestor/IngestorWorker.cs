using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;
using Tapedeck.Contracts;
using Tapedeck.Ingestor.Connection;
using Tapedeck.Ingestor.Exchanges;
using Tapedeck.Ingestor.Pipeline;
using Tapedeck.Ingestor.Publishing;
using Tapedeck.Streaming;

namespace Tapedeck.Ingestor;

/// <summary>
/// The ingest pipeline for one exchange (one instance per exchange in this process):
/// <code>
/// WebSocket message → parse (adapter) → check sequence
///    trades: drop duplicates → md.trades.v1
///    books:  apply to full book → verify exchange checksum → publish changed top levels → md.book.v1
/// </code>
/// Any integrity problem (sequence gap, checksum mismatch) invalidates the books and reconnects,
/// which makes the exchange send fresh snapshots.
/// </summary>
public sealed class IngestorWorker(
    IExchangeAdapter adapter,
    IMarketDataPublisher publisher,
    IOptions<IngestorOptions> options,
    IngestorStatsRegistry statsRegistry,
    ILogger<IngestorWorker> logger) : BackgroundService
{
    readonly SequenceGapDetector _gaps = new();
    readonly RecentTradeFilter _seen = new();
    readonly Dictionary<string, BookTracker> _books = new(StringComparer.Ordinal);
    readonly List<TradeEvent> _trades = [];             // reused for every message
    readonly List<ExchangeBookUpdate> _bookUpdates = [];
    readonly IngestorStats _stats = statsRegistry.For(adapter.Exchange);
    ExchangeConnection? _connection;

    BookOptions BookOptions => options.Value.Book;

    protected override Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var symbols = options.Value.Symbols;
        logger.LogInformation("{Exchange}: ingesting {Symbols}: trades → {Trades}{Books}", adapter.Exchange, string.Join(", ", symbols),
            Topics.Trades, BookOptions.Enabled ? $", books (top {BookOptions.Depth}) → {Topics.Book}" : "");

        _connection = new ExchangeConnection(adapter.Exchange, adapter.Endpoint,
            () => adapter.SubscribeMessages(symbols, BookOptions.Enabled), logger);
        return _connection.RunAsync(OnConnected, OnMessage, stoppingToken);
    }

    void OnConnected()
    {
        _stats.OnConnected();
        _gaps.Reset();
        foreach (var book in _books.Values) book.Invalidate(); // wait for the new connection's snapshots
    }

    void OnMessage(ReadOnlyMemory<byte> raw, DateTimeOffset receivedAt)
    {
        _stats.OnMessage();

        FeedMessage message;
        _trades.Clear();
        _bookUpdates.Clear();
        try
        {
            using var doc = JsonDocument.Parse(raw);
            message = adapter.Parse(doc.RootElement, receivedAt, _trades, _bookUpdates);
        }
        catch (JsonException)
        {
            logger.LogWarning("{Exchange}: message is not valid JSON: {Text}", adapter.Exchange, Truncate(raw));
            return;
        }

        if (message.Sequence is { } sequence && _gaps.Observe(sequence) is { } gap)
        {
            _stats.OnGap(gap.Missing);
            logger.LogWarning("{Exchange}: sequence gap, expected {Expected} but got {Received} ({Missing} messages lost)",
                adapter.Exchange, gap.Expected, gap.Received, gap.Missing);
            if (BookOptions.Enabled)
            {
                // A lost book update cannot be repaired: start over with fresh snapshots.
                Resync($"sequence gap at {gap.Expected}");
                return;
            }
        }

        if (message.Rejected > 0)
        {
            _stats.OnRejected(message.Rejected);
            logger.LogWarning("{Exchange}: skipped {Count} malformed items: {Text}", adapter.Exchange, message.Rejected, Truncate(raw));
        }

        switch (message.Kind)
        {
            case FeedMessageKind.Error:
                logger.LogError("{Exchange}: exchange error: {Detail}", adapter.Exchange, message.Detail);
                break;
            case FeedMessageKind.SubscriptionAck:
                logger.LogInformation("{Exchange}: subscribed: {Detail}", adapter.Exchange, message.Detail);
                break;
            case FeedMessageKind.Status:
                logger.LogInformation("{Exchange}: status: {Detail}", adapter.Exchange, Truncate(message.Detail));
                break;
            case FeedMessageKind.Other:
                logger.LogDebug("{Exchange}: unhandled message: {Detail}", adapter.Exchange, message.Detail);
                break;
            case FeedMessageKind.Trades or FeedMessageKind.TradeSnapshot:
                PublishTrades(message.Kind == FeedMessageKind.TradeSnapshot);
                break;
            case FeedMessageKind.Book:
                if (!ApplyBookUpdates()) return;
                break;
        }

        PublishKeyframes(receivedAt);
    }

    void PublishTrades(bool snapshot)
    {
        // Snapshots list trades newest first; publish oldest first so each symbol's topic stays in time order.
        if (snapshot) _trades.Sort((a, b) => a.EventTime.CompareTo(b.EventTime));

        foreach (var trade in _trades)
        {
            if (!_seen.IsNew(trade.Exchange, trade.Symbol, trade.TradeId))
            {
                _stats.OnDuplicate();
                continue;
            }

            _stats.OnTrade();
            publisher.Publish(trade);
        }
    }

    /// <returns>False if a checksum failed and the connection is being reset.</returns>
    bool ApplyBookUpdates()
    {
        foreach (var update in _bookUpdates)
        {
            if (!_books.TryGetValue(update.Symbol, out var book))
                _books[update.Symbol] = book = new BookTracker(adapter.Exchange, update.Symbol, BookOptions.Depth);

            if (update.IsSnapshot) book.ResetFrom(update, adapter.ExchangeBookDepth);
            else if (!book.ApplyUpdate(update, adapter.ExchangeBookDepth)) continue; // not synced yet

            if (update.Checksum is { } checksum && !adapter.VerifyChecksum(book.Book, checksum))
            {
                _stats.OnChecksumFailure();
                logger.LogWarning("{Exchange}: {Symbol} book checksum mismatch (exchange {Expected}); resyncing",
                    adapter.Exchange, update.Symbol, checksum);
                Resync($"{update.Symbol} checksum mismatch");
                return false;
            }

            var ingestTime = DateTimeOffset.UtcNow;
            var ev = update.IsSnapshot
                ? book.PublishSnapshot(update.EventTime, ingestTime)
                : book.PublishChanges(update.EventTime, ingestTime);
            if (ev is null) continue;

            _stats.OnBookEvent();
            publisher.Publish(ev);
        }
        return true;
    }

    /// <summary>Re-sends each book's full view every few seconds, so readers that start late or
    /// fall out of sync can recover without waiting for a problem on our side.</summary>
    void PublishKeyframes(DateTimeOffset now)
    {
        var interval = TimeSpan.FromSeconds(BookOptions.KeyframeSeconds);
        foreach (var book in _books.Values)
        {
            if (!book.Synced || now - book.LastSnapshotPublished < interval) continue;
            if (book.PublishSnapshot(now, now) is { } ev)
            {
                _stats.OnBookEvent();
                publisher.Publish(ev);
            }
        }
    }

    void Resync(string reason)
    {
        _stats.OnResync();
        foreach (var book in _books.Values) book.Invalidate();
        _connection?.RequestReconnect(reason);
    }

    static string Truncate(ReadOnlyMemory<byte> raw) => Truncate(Encoding.UTF8.GetString(raw.Span));

    static string Truncate(string? text) =>
        text is null ? "" : text.Length <= 300 ? text : text[..300] + "…";
}
