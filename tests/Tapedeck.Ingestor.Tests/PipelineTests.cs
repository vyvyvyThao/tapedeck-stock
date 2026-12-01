using Tapedeck.Ingestor.Pipeline;
using Tapedeck.Streaming;

namespace Tapedeck.Ingestor.Tests;

public class SequenceGapDetectorTests
{
    [Fact]
    public void Consecutive_numbers_have_no_gap()
    {
        var detector = new SequenceGapDetector();

        Assert.Null(detector.Observe(0));
        Assert.Null(detector.Observe(1));
        Assert.Null(detector.Observe(2));
    }

    [Fact]
    public void Skipped_numbers_are_reported()
    {
        var detector = new SequenceGapDetector();
        detector.Observe(10);

        var gap = detector.Observe(14);

        Assert.Equal(new SequenceGap(Expected: 11, Received: 14), gap);
        Assert.Equal(3, gap!.Value.Missing);
        Assert.Null(detector.Observe(15)); // back on track
    }

    [Fact]
    public void Repeated_message_is_reported_without_rewinding()
    {
        var detector = new SequenceGapDetector();
        detector.Observe(5);
        detector.Observe(6);

        var repeat = detector.Observe(6);

        Assert.True(repeat!.Value.Missing <= 0);
        Assert.Null(detector.Observe(7));
    }

    [Fact]
    public void Reset_starts_a_new_connection()
    {
        var detector = new SequenceGapDetector();
        detector.Observe(500);

        detector.Reset();

        Assert.Null(detector.Observe(0)); // counters restart at 0 on a new connection
    }
}

public class RecentTradeFilterTests
{
    [Fact]
    public void Repeats_are_rejected()
    {
        var filter = new RecentTradeFilter();

        Assert.True(filter.IsNew("coinbase", "BTC-USD", "1"));
        Assert.False(filter.IsNew("coinbase", "BTC-USD", "1"));
    }

    [Fact]
    public void Same_id_on_another_symbol_or_exchange_is_new()
    {
        var filter = new RecentTradeFilter();
        filter.IsNew("coinbase", "BTC-USD", "1");

        Assert.True(filter.IsNew("coinbase", "ETH-USD", "1"));
        Assert.True(filter.IsNew("kraken", "BTC-USD", "1"));
    }

    [Fact]
    public void Oldest_ids_are_forgotten_beyond_capacity()
    {
        var filter = new RecentTradeFilter(capacityPerSymbol: 2);
        filter.IsNew("coinbase", "BTC-USD", "1");
        filter.IsNew("coinbase", "BTC-USD", "2");
        filter.IsNew("coinbase", "BTC-USD", "3"); // pushes "1" out

        Assert.True(filter.IsNew("coinbase", "BTC-USD", "1"));
        Assert.False(filter.IsNew("coinbase", "BTC-USD", "3"));
    }
}
