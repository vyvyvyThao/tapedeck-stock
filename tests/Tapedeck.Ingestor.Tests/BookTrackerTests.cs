using Tapedeck.Contracts;
using Tapedeck.Ingestor.Exchanges;
using Tapedeck.Ingestor.Pipeline;
using Tapedeck.Streaming;

namespace Tapedeck.Ingestor.Tests;

public class BookTrackerTests
{
    static readonly DateTimeOffset T = new(2026, 12, 2, 1, 0, 0, TimeSpan.Zero);

    static ExchangeBookUpdate Update(bool snapshot, (decimal P, decimal S)[] bids, (decimal P, decimal S)[] asks) =>
        new("BTC-USD", snapshot, bids.Select(b => new BookLevel(b.P, b.S)).ToList(), asks.Select(a => new BookLevel(a.P, a.S)).ToList(), T, null);

    static ExchangeBookUpdate Snapshot(int levels) => Update(true,
        Enumerable.Range(0, levels).Select(i => (100m - i, 1m)).ToArray(),
        Enumerable.Range(0, levels).Select(i => (101m + i, 1m)).ToArray());

    [Fact]
    public void Snapshot_publishes_only_the_top_levels()
    {
        var tracker = new BookTracker("coinbase", "BTC-USD", viewDepth: 5);
        tracker.ResetFrom(Snapshot(levels: 20), exchangeDepth: null);

        var ev = tracker.PublishSnapshot(T, T)!;

        Assert.Equal(BookEventKind.Snapshot, ev.Kind);
        Assert.Equal(5, ev.Bids.Count);
        Assert.Equal(100m, ev.Bids[0].Price); // best bid first
        Assert.Equal(101m, ev.Asks[0].Price); // best ask first
        Assert.Equal(1, ev.Sequence);
    }

    [Fact]
    public void Changes_below_the_view_publish_nothing()
    {
        var tracker = new BookTracker("coinbase", "BTC-USD", viewDepth: 5);
        tracker.ResetFrom(Snapshot(20), null);
        tracker.PublishSnapshot(T, T);

        tracker.ApplyUpdate(Update(false, [(85m, 3m)], []), null); // 16th bid level

        Assert.Null(tracker.PublishChanges(T, T));
    }

    [Fact]
    public void Removing_a_top_level_pulls_the_next_level_into_the_view()
    {
        var tracker = new BookTracker("coinbase", "BTC-USD", viewDepth: 5);
        tracker.ResetFrom(Snapshot(20), null);
        tracker.PublishSnapshot(T, T);

        tracker.ApplyUpdate(Update(false, [(100m, 0m)], []), null);
        var ev = tracker.PublishChanges(T, T)!;

        Assert.Equal(BookEventKind.Delta, ev.Kind);
        Assert.Equal(2, ev.Sequence);
        Assert.Contains(new BookLevel(100m, 0m), ev.Bids); // removed
        Assert.Contains(new BookLevel(95m, 1m), ev.Bids);  // now 5th best, newly visible
    }

    [Fact]
    public void A_consumer_applying_the_events_gets_the_same_view_and_checksum()
    {
        var tracker = new BookTracker("coinbase", "BTC-USD", viewDepth: 10);
        tracker.ResetFrom(Snapshot(30), null);
        var events = new List<BookEvent> { tracker.PublishSnapshot(T, T)! };

        var random = new Random(7);
        for (var i = 0; i < 2_000; i++)
        {
            var price = 100m - random.Next(0, 30) + (random.Next(2) == 0 ? 0 : 31); // bid side or ask side
            var size = random.Next(4) == 0 ? 0m : random.Next(1, 50) / 10m;
            var update = price <= 100m ? Update(false, [(price, size)], []) : Update(false, [], [(price, size)]);
            tracker.ApplyUpdate(update, null);
            if (tracker.PublishChanges(T, T) is { } ev) events.Add(ev);
        }

        var replica = new OrderBook();
        foreach (var ev in events)
        {
            if (ev.Kind == BookEventKind.Snapshot) replica.Clear();
            replica.Apply(ev.Bids, ev.Asks);
            Assert.Equal(ev.Checksum, replica.Checksum());
        }
        Assert.Equal(tracker.Book.TopBids(10), replica.TopBids(10));
        Assert.Equal(tracker.Book.TopAsks(10), replica.TopAsks(10));
    }

    [Fact]
    public void Invalidated_tracker_ignores_updates_until_the_next_snapshot()
    {
        var tracker = new BookTracker("coinbase", "BTC-USD", viewDepth: 5);
        tracker.ResetFrom(Snapshot(10), null);
        tracker.Invalidate();

        Assert.False(tracker.ApplyUpdate(Update(false, [(100m, 9m)], []), null));
        Assert.Null(tracker.PublishSnapshot(T, T));

        tracker.ResetFrom(Snapshot(10), null);
        Assert.NotNull(tracker.PublishSnapshot(T, T));
    }

    [Fact]
    public void Exchange_depth_is_enforced()
    {
        var tracker = new BookTracker("kraken", "BTC-USD", viewDepth: 5);
        tracker.ResetFrom(Snapshot(20), exchangeDepth: 10);

        Assert.Equal(10, tracker.Book.BidCount);
        Assert.Equal(10, tracker.Book.AskCount);
    }
}
