using Tapedeck.Contracts;
using Tapedeck.Ingestor.Exchanges;
using Tapedeck.Streaming;

namespace Tapedeck.Ingestor.Pipeline;

/// <summary>
/// One exchange order book for one symbol, as the Ingestor sees it: the exchange's full book
/// (<see cref="Book"/>) plus the depth-limited view last published to Kafka.
/// </summary>
/// <remarks>
/// <para>Publishing only the top <c>viewDepth</c> levels keeps messages small (Coinbase's full book is
/// ~70,000 levels) while still being exactly reproducible: consumers apply our snapshots and deltas
/// and arrive at the same view, which <see cref="BookEvent.Checksum"/> confirms.</para>
/// <para>States: not synced (no snapshot yet, or after a detected problem; changes are ignored)
/// → synced after an exchange snapshot.</para>
/// </remarks>
public sealed class BookTracker(string exchange, string symbol, int viewDepth)
{
    BookLevel[] _publishedBids = [], _publishedAsks = [];
    long _sequence;

    public OrderBook Book { get; } = new();
    public bool Synced { get; private set; }
    public DateTimeOffset LastSnapshotPublished { get; private set; }

    /// <summary>The exchange sent a full book: replace ours. Call <see cref="PublishSnapshot"/> next
    /// (after any checksum check).</summary>
    public void ResetFrom(ExchangeBookUpdate snapshot, int? exchangeDepth)
    {
        Book.Clear();
        Book.Apply(snapshot.Bids, snapshot.Asks);
        if (exchangeDepth is { } depth) Book.Truncate(depth);
        Synced = true;
    }

    /// <summary>Applies an exchange update to the full book. Ignored while not synced.</summary>
    public bool ApplyUpdate(ExchangeBookUpdate update, int? exchangeDepth)
    {
        if (!Synced) return false;
        Book.Apply(update.Bids, update.Asks);
        if (exchangeDepth is { } depth) Book.Truncate(depth);
        return true;
    }

    /// <summary>Something went wrong (gap or checksum): stop publishing until the next exchange snapshot.</summary>
    public void Invalidate() => Synced = false;

    /// <summary>The full view, for new or out-of-sync consumers. Also sent periodically as a "keyframe".</summary>
    public BookEvent? PublishSnapshot(DateTimeOffset eventTime, DateTimeOffset ingestTime)
    {
        if (!Synced) return null;
        _publishedBids = Book.TopBids(viewDepth);
        _publishedAsks = Book.TopAsks(viewDepth);
        LastSnapshotPublished = ingestTime;
        return Event(BookEventKind.Snapshot, _publishedBids, _publishedAsks, eventTime, ingestTime);
    }

    /// <summary>The levels of the view that changed since the last published event, or null if
    /// the update only touched levels deeper than the view.</summary>
    public BookEvent? PublishChanges(DateTimeOffset eventTime, DateTimeOffset ingestTime)
    {
        if (!Synced) return null;
        var bids = Book.TopBids(viewDepth);
        var asks = Book.TopAsks(viewDepth);
        var changedBids = OrderBook.Diff(_publishedBids, bids);
        var changedAsks = OrderBook.Diff(_publishedAsks, asks);
        if (changedBids.Count == 0 && changedAsks.Count == 0) return null;

        _publishedBids = bids;
        _publishedAsks = asks;
        return Event(BookEventKind.Delta, changedBids, changedAsks, eventTime, ingestTime);
    }

    BookEvent Event(BookEventKind kind, IReadOnlyList<BookLevel> bids, IReadOnlyList<BookLevel> asks, DateTimeOffset eventTime, DateTimeOffset ingestTime) => new()
    {
        Exchange = exchange,
        Symbol = symbol,
        Kind = kind,
        Sequence = ++_sequence,
        Depth = viewDepth,
        Bids = bids,
        Asks = asks,
        EventTime = eventTime,
        IngestTime = ingestTime,
        Checksum = BookChecksum.Compute(_publishedAsks, _publishedBids),
    };
}
