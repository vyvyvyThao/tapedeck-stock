using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Books;

public enum BookApplyResult
{
    /// <summary>A snapshot replaced the book; it is in sync.</summary>
    Snapshot,
    /// <summary>A delta was applied and the checksum matched.</summary>
    Applied,
    /// <summary>The delta's sequence was not previous + 1: an event was lost. Now out of sync.</summary>
    Gap,
    /// <summary>After applying, our top 10 levels differ from the producer's. Now out of sync.</summary>
    ChecksumMismatch,
    /// <summary>Out of sync (or never synced): deltas are ignored until the next snapshot.</summary>
    WaitingForSnapshot,
}

/// <summary>
/// Rebuilds one book from <see cref="BookEvent"/>s and checks every step: sequence numbers catch
/// lost events, checksums catch anything else that makes our book differ from the Ingestor's.
/// On any problem it stops trusting the book until the next snapshot (sent every few seconds).
/// Pure logic, no I/O, so it is easy to test with injected faults.
/// </summary>
public sealed class BookReplica(string exchange, string symbol)
{
    long _lastSequence;

    public string Exchange => exchange;
    public string Symbol => symbol;
    public OrderBook Book { get; } = new();
    public bool InSync { get; private set; }
    public DateTimeOffset LastEventTime { get; private set; }

    public BookApplyResult Apply(BookEvent ev)
    {
        if (ev.Kind == BookEventKind.Snapshot)
        {
            Book.Clear();
            Book.Apply(ev.Bids, ev.Asks);
            return Accept(ev, BookApplyResult.Snapshot);
        }

        if (!InSync) return BookApplyResult.WaitingForSnapshot;

        if (ev.Sequence != _lastSequence + 1)
        {
            InSync = false;
            return BookApplyResult.Gap;
        }

        Book.Apply(ev.Bids, ev.Asks);
        return Accept(ev, BookApplyResult.Applied);
    }

    BookApplyResult Accept(BookEvent ev, BookApplyResult result)
    {
        _lastSequence = ev.Sequence;
        LastEventTime = ev.EventTime;

        if (Book.Checksum() != ev.Checksum)
        {
            InSync = false;
            return BookApplyResult.ChecksumMismatch;
        }

        InSync = true;
        return result;
    }

    /// <summary>Best bid and ask, or null while out of sync or one side is empty.</summary>
    public QuoteEvent? Quote()
    {
        if (!InSync || Book.BestBid is not { } bid || Book.BestAsk is not { } ask) return null;
        return new QuoteEvent
        {
            Exchange = exchange,
            Symbol = symbol,
            BidPrice = bid.Price,
            BidSize = bid.Size,
            AskPrice = ask.Price,
            AskSize = ask.Size,
            EventTime = LastEventTime,
        };
    }

    public DepthEvent Depth(int levels) => new()
    {
        Exchange = exchange,
        Symbol = symbol,
        InSync = InSync,
        Bids = InSync ? Book.TopBids(levels) : [],
        Asks = InSync ? Book.TopAsks(levels) : [],
        EventTime = LastEventTime,
    };
}
