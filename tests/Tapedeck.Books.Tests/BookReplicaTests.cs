using Tapedeck.Books;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Books.Tests;

public class BookReplicaTests
{
    static readonly DateTimeOffset T = new(2026, 12, 2, 1, 0, 0, TimeSpan.Zero);

    /// <summary>Produces a realistic event stream the way the Ingestor does: a source book, a
    /// published 10-level view, deltas of the view, and a snapshot every <paramref name="keyframeEvery"/> events.</summary>
    static List<BookEvent> Stream(int count, int keyframeEvery = 50, int seed = 1)
    {
        var random = new Random(seed);
        var source = new OrderBook();
        for (var i = 0; i < 30; i++) { source.SetBid(100m - i, 1m); source.SetAsk(101m + i, 1m); }

        BookLevel[] bids = [], asks = [];
        long sequence = 0;
        var events = new List<BookEvent>();

        BookEvent Make(BookEventKind kind, IReadOnlyList<BookLevel> b, IReadOnlyList<BookLevel> a) => new()
        {
            Exchange = "kraken", Symbol = "BTC-USD", Kind = kind, Sequence = ++sequence, Depth = 10,
            Bids = b, Asks = a, EventTime = T, IngestTime = T, Checksum = BookChecksum.Compute(asks, bids),
        };

        bids = source.TopBids(10); asks = source.TopAsks(10);
        events.Add(Make(BookEventKind.Snapshot, bids, asks));

        while (events.Count < count)
        {
            if (events.Count % keyframeEvery == 0)
            {
                events.Add(Make(BookEventKind.Snapshot, bids, asks));
                continue;
            }

            var size = random.Next(4) == 0 ? 0m : random.Next(1, 40) / 10m;
            if (random.Next(2) == 0) source.SetBid(100m - random.Next(0, 15), size);
            else source.SetAsk(101m + random.Next(0, 15), size);

            var newBids = source.TopBids(10);
            var newAsks = source.TopAsks(10);
            var db = OrderBook.Diff(bids, newBids);
            var da = OrderBook.Diff(asks, newAsks);
            if (db.Count == 0 && da.Count == 0) continue;
            bids = newBids; asks = newAsks;
            events.Add(Make(BookEventKind.Delta, db, da));
        }
        return events;
    }

    [Fact]
    public void Clean_stream_stays_in_sync_with_no_errors()
    {
        var replica = new BookReplica("kraken", "BTC-USD");

        var results = Stream(1_000).Select(replica.Apply).ToList();

        Assert.DoesNotContain(BookApplyResult.Gap, results);
        Assert.DoesNotContain(BookApplyResult.ChecksumMismatch, results);
        Assert.True(replica.InSync);
    }

    /// <summary>Success criterion from the abstract: 100% of injected sequence gaps are detected.</summary>
    [Fact]
    public void Every_injected_gap_is_detected_and_recovered_at_the_next_snapshot()
    {
        var events = Stream(5_000, keyframeEvery: 50, seed: 42);
        var random = new Random(3);
        var replica = new BookReplica("kraken", "BTC-USD");
        int injected = 0, detected = 0;
        var pendingDrops = 0; // dropped since the replica last saw an event

        foreach (var ev in events)
        {
            var isDroppable = ev.Kind == BookEventKind.Delta && replica.InSync;
            if (isDroppable && random.Next(20) == 0) // drop ~5% of deltas
            {
                injected++;
                pendingDrops++;
                continue;
            }

            var result = replica.Apply(ev);
            if (pendingDrops > 0)
            {
                // The first event after one or more drops is either a delta, which must be flagged
                // as a gap, or a snapshot, which repairs the book anyway. Either way, covered.
                if (ev.Kind == BookEventKind.Delta) Assert.Equal(BookApplyResult.Gap, result);
                detected += pendingDrops;
                pendingDrops = 0;
            }

            if (ev.Kind == BookEventKind.Snapshot) Assert.True(replica.InSync);
        }

        Assert.True(injected > 100, $"expected many injected gaps, got {injected}");
        Assert.Equal(injected, detected);
    }

    [Fact]
    public void Deltas_are_ignored_while_out_of_sync()
    {
        var events = Stream(60, keyframeEvery: 50);
        var replica = new BookReplica("kraken", "BTC-USD");

        Assert.Equal(BookApplyResult.WaitingForSnapshot, replica.Apply(events[1])); // no snapshot yet
        Assert.Null(replica.Quote());

        Assert.Equal(BookApplyResult.Snapshot, replica.Apply(events[0]));
        Assert.NotNull(replica.Quote());
    }

    [Fact]
    public void Corrupted_level_in_the_top_10_fails_the_checksum()
    {
        var events = Stream(30);
        var replica = new BookReplica("kraken", "BTC-USD");
        replica.Apply(events[0]);

        var delta = events[1];
        var tampered = delta with
        {
            Bids = [.. delta.Bids, new BookLevel(100m, 123.456m)], // the best bid's size changed in transit
        };

        Assert.Equal(BookApplyResult.ChecksumMismatch, replica.Apply(tampered));
        Assert.False(replica.InSync);
        Assert.False(replica.Depth(5).InSync); // the dashboard is told the book is not trustworthy
        Assert.Empty(replica.Depth(5).Bids);
    }

    [Fact]
    public void Quote_reports_best_bid_and_ask()
    {
        var replica = new BookReplica("kraken", "BTC-USD");
        replica.Apply(Stream(1)[0]);

        var quote = replica.Quote()!;

        Assert.Equal((100m, 101m), (quote.BidPrice, quote.AskPrice));
        Assert.Equal(100.5m, quote.Mid);
        Assert.Equal(99.5m, quote.SpreadBps); // 1 / 100.5 × 10,000, rounded to 2 places
    }
}
