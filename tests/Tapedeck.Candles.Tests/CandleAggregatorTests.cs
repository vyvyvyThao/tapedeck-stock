using Tapedeck.Candles.Aggregation;
using Tapedeck.Contracts;

namespace Tapedeck.Candles.Tests;

public class CandleAggregatorTests
{
    static readonly DateTimeOffset T0 = new(2026, 12, 1, 14, 3, 0, TimeSpan.Zero); // a whole minute

    // Only 1s and 1m keep the tests readable; the logic is the same for every interval.
    static readonly AggregatorSettings Settings = new()
    {
        OutOfOrderness = TimeSpan.FromSeconds(2),
        AllowedLateness = TimeSpan.FromSeconds(10),
        Intervals = [("1s", TimeSpan.FromSeconds(1)), ("1m", TimeSpan.FromMinutes(1))],
    };

    static int _nextId;

    static TradeEvent Trade(double secondsAfterT0, decimal price, decimal size = 1, TradeSide side = TradeSide.Buy, string symbol = "BTC-USD") => new()
    {
        Exchange = "coinbase",
        Symbol = symbol,
        TradeId = Interlocked.Increment(ref _nextId).ToString(),
        Price = price,
        Size = size,
        Side = side,
        EventTime = T0.AddSeconds(secondsAfterT0),
        IngestTime = T0.AddSeconds(secondsAfterT0),
    };

    static CandleEvent Latest(IEnumerable<CandleEvent> changes, string interval, double openSecondsAfterT0) =>
        changes.Last(c => c.Interval == interval && c.OpenTime == T0.AddSeconds(openSecondsAfterT0));

    [Fact]
    public void Builds_ohlcv_from_trades_in_one_window()
    {
        var agg = new CandleAggregator(Settings);
        agg.Add(Trade(0.1, 100m, size: 1, side: TradeSide.Buy));
        agg.Add(Trade(0.4, 105m, size: 2, side: TradeSide.Sell));
        agg.Add(Trade(0.6, 98m, size: 3, side: TradeSide.Buy));
        agg.Add(Trade(0.9, 101m, size: 4, side: TradeSide.Sell));

        var candle = Latest(agg.DrainChanges(), "1s", 0);

        Assert.Equal((100m, 105m, 98m, 101m), (candle.Open, candle.High, candle.Low, candle.Close));
        Assert.Equal(10m, candle.Volume);
        Assert.Equal(4m, candle.BuyVolume);
        Assert.Equal(4, candle.TradeCount);
        Assert.Equal(T0.AddSeconds(1), candle.CloseTime);
        Assert.False(candle.IsFinal);
    }

    [Fact]
    public void Trades_go_to_the_window_of_their_event_time_not_arrival()
    {
        var agg = new CandleAggregator(Settings);
        agg.Add(Trade(1.5, 200m)); // window 14:03:01
        agg.Add(Trade(0.5, 100m)); // arrives later, but happened in window 14:03:00

        var changes = agg.DrainChanges();

        Assert.Equal(100m, Latest(changes, "1s", 0).Close);
        Assert.Equal(200m, Latest(changes, "1s", 1).Close);
    }

    [Fact]
    public void Out_of_order_trade_becomes_open_when_it_happened_first()
    {
        var agg = new CandleAggregator(Settings);
        agg.Add(Trade(0.5, 100m));
        agg.Add(Trade(0.2, 90m)); // arrived second, happened first

        var candle = Latest(agg.DrainChanges(), "1s", 0);

        Assert.Equal(90m, candle.Open);
        Assert.Equal(100m, candle.Close);
    }

    [Fact]
    public void Window_becomes_final_when_watermark_passes_its_end()
    {
        var agg = new CandleAggregator(Settings);
        agg.Add(Trade(0.5, 100m));
        agg.DrainChanges();

        agg.Add(Trade(2.9, 101m)); // watermark = 0.9s: window [0,1) not yet closed
        Assert.DoesNotContain(agg.DrainChanges(), c => c.Interval == "1s" && c.OpenTime == T0 && c.IsFinal);

        agg.Add(Trade(3.0, 102m)); // watermark = 1.0s: window [0,1) closes
        var final = Latest(agg.DrainChanges(), "1s", 0);

        Assert.True(final.IsFinal);
        Assert.Equal(1, final.TradeCount);
    }

    [Fact]
    public void Late_trade_within_allowed_lateness_corrects_the_final_candle()
    {
        var agg = new CandleAggregator(Settings);
        agg.Add(Trade(0.5, 100m));
        agg.Add(Trade(5.0, 101m)); // watermark 3s: window [0,1) is final
        agg.DrainChanges();

        var result = agg.Add(Trade(0.8, 120m)); // 4.2s late for the 1s window, allowed is 10s

        Assert.Equal(1, result.Corrected); // 1s window, already final
        Assert.Equal(1, result.Live);      // 1m window, still open
        var corrected = Latest(agg.DrainChanges(), "1s", 0);
        Assert.True(corrected.IsFinal);
        Assert.Equal(2, corrected.TradeCount);
        Assert.Equal(120m, corrected.High);
    }

    [Fact]
    public void Trade_later_than_allowed_lateness_is_dropped()
    {
        var agg = new CandleAggregator(Settings);
        agg.Add(Trade(0.5, 100m));
        agg.Add(Trade(20.0, 101m)); // watermark 18s: window [0,1) closed at 1s and expired at 11s
        agg.DrainChanges();

        var result = agg.Add(Trade(0.7, 999m));

        Assert.Equal(1, result.Dropped);   // 1s window is gone
        Assert.Equal(1, result.Live);      // 1m window still open
        Assert.DoesNotContain(agg.DrainChanges(), c => c.Interval == "1s" && c.OpenTime == T0);
    }

    [Fact]
    public void Duplicate_trade_is_counted_once()
    {
        var agg = new CandleAggregator(Settings);
        var trade = Trade(0.5, 100m);

        agg.Add(trade);
        var second = agg.Add(trade);

        Assert.True(second.Duplicate);
        Assert.Equal(1, Latest(agg.DrainChanges(), "1s", 0).TradeCount);
    }

    [Fact]
    public void Watermark_never_moves_backwards()
    {
        var agg = new CandleAggregator(Settings);
        agg.Add(Trade(10.0, 100m));
        agg.Add(Trade(1.0, 100m));

        Assert.Equal(T0.AddSeconds(8), agg.WatermarkOf("coinbase", "BTC-USD"));
    }

    [Fact]
    public void Symbols_have_independent_watermarks()
    {
        var agg = new CandleAggregator(Settings);
        agg.Add(Trade(0.5, 100m, symbol: "SOL-USD"));
        agg.Add(Trade(30.0, 100m, symbol: "BTC-USD")); // BTC racing ahead must not close SOL's window
        agg.DrainChanges();

        agg.Add(Trade(0.9, 101m, symbol: "SOL-USD"));

        Assert.False(Latest(agg.DrainChanges(), "1s", 0).IsFinal);
    }

    [Fact]
    public void AdvanceAll_finalizes_quiet_symbols()
    {
        var agg = new CandleAggregator(Settings);
        agg.Add(Trade(0.5, 100m, symbol: "SOL-USD"));
        agg.DrainChanges();

        agg.AdvanceAll(T0.AddSeconds(5));

        Assert.True(Latest(agg.DrainChanges(), "1s", 0).IsFinal);
    }

    [Fact]
    public void Expired_windows_are_removed_from_memory()
    {
        var agg = new CandleAggregator(Settings);
        for (var s = 0; s < 120; s++) agg.Add(Trade(s, 100m));

        // 1s windows within 2s out-of-orderness + 10s lateness, plus the open and just-closed 1m windows.
        Assert.InRange(agg.OpenCandles, 10, 16);
    }

    [Fact]
    public void Same_trades_in_same_order_give_identical_candles()
    {
        var trades = Enumerable.Range(0, 500)
            .Select(i => Trade(i * 0.37 % 90, 100m + i % 13, size: 0.1m * (i % 7 + 1), side: i % 3 == 0 ? TradeSide.Sell : TradeSide.Buy))
            .ToList();

        static List<CandleEvent> Run(List<TradeEvent> input)
        {
            var agg = new CandleAggregator(Settings);
            var all = new List<CandleEvent>();
            foreach (var t in input) { agg.Add(t); all.AddRange(agg.DrainChanges()); }
            return all;
        }

        Assert.Equal(Run(trades), Run(trades));
    }

    [Fact]
    public void RebuildFrom_covers_every_window_that_can_still_change()
    {
        var settings = new AggregatorSettings(); // real intervals, 1h is the longest
        var now = new DateTimeOffset(2026, 12, 1, 14, 30, 0, TimeSpan.Zero);

        Assert.Equal(new DateTimeOffset(2026, 12, 1, 14, 0, 0, TimeSpan.Zero), settings.RebuildFrom(now));
        Assert.Equal(new DateTimeOffset(2026, 12, 1, 13, 0, 0, TimeSpan.Zero), settings.RebuildFrom(now.AddMinutes(-29).AddSeconds(-50)));
    }

    [Fact]
    public void Supersedes_prefers_more_trades_then_final()
    {
        var live = Latest(Build(), "1s", 0);
        var final = live with { IsFinal = true };
        var corrected = final with { TradeCount = final.TradeCount + 1 };

        Assert.True(final.Supersedes(live));
        Assert.False(live.Supersedes(final));
        Assert.True(corrected.Supersedes(final));
        Assert.False(final.Supersedes(final)); // applying the same version twice changes nothing

        static List<CandleEvent> Build()
        {
            var agg = new CandleAggregator(Settings);
            agg.Add(Trade(0.5, 100m));
            return agg.DrainChanges().ToList();
        }
    }
}
