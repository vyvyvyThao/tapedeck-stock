using Tapedeck.Alerts;
using Tapedeck.Alerts.Rules;
using Tapedeck.Contracts;

namespace Tapedeck.Alerts.Tests;

public class LargeTradeRuleTests
{
    static TradeEvent Trade(decimal price, decimal size) => new()
    {
        Exchange = "coinbase", Symbol = "BTC-USD", TradeId = "1", Price = price, Size = size, Side = TradeSide.Buy,
        EventTime = DateTimeOffset.UnixEpoch, IngestTime = DateTimeOffset.UnixEpoch,
    };

    readonly LargeTradeRule _rule = new(new LargeTradeOptions { MinNotional = 100_000m, CriticalNotional = 1_000_000m });

    [Fact]
    public void Small_trade_is_ignored() => Assert.Null(_rule.Check(Trade(60_000m, 1m)));

    [Fact]
    public void Trade_over_the_threshold_is_a_warning()
    {
        var alert = _rule.Check(Trade(60_000m, 2m))!;

        Assert.Equal(AlertSeverity.Warning, alert.Severity);
        Assert.Equal(120_000m, alert.Values["notional"]);
        Assert.Equal("large_trade:coinbase:BTC-USD:1", alert.AlertId);
        Assert.Contains("Large buy on coinbase: 2 BTC at 60,000 = USD 120,000", alert.Message);
    }

    [Fact]
    public void Very_large_trade_is_critical() => Assert.Equal(AlertSeverity.Critical, _rule.Check(Trade(60_000m, 20m))!.Severity);
}

public class VolumeSpikeRuleTests
{
    static readonly DateTimeOffset T0 = new(2026, 12, 2, 1, 0, 0, TimeSpan.Zero);
    readonly VolumeSpikeRule _rule = new(new VolumeSpikeOptions { Lookback = 30, MinHistory = 10, MinRatio = 3, MinZScore = 4 });

    static CandleEvent Candle(int minute, decimal volume, bool final = true, string interval = "1m") => new()
    {
        Exchange = "kraken", Symbol = "ETH-USD", Interval = interval,
        OpenTime = T0.AddMinutes(minute), CloseTime = T0.AddMinutes(minute + 1),
        Open = 1, High = 1, Low = 1, Close = 1, Volume = volume, BuyVolume = 0, TradeCount = 1, IsFinal = final,
    };

    void Feed(int minutes, Func<int, decimal> volume)
    {
        for (var m = 0; m < minutes; m++) Assert.Null(_rule.Check(Candle(m, volume(m))));
    }

    [Fact]
    public void Spike_after_steady_history_alerts()
    {
        Feed(20, m => 10m + m % 3); // 10, 11, 12, 10, …

        var alert = _rule.Check(Candle(20, 80m));

        Assert.NotNull(alert);
        Assert.Equal("volume_spike", alert.Rule);
        Assert.True(alert.Values["ratio"] > 7);
    }

    [Fact]
    public void No_alert_without_enough_history()
    {
        Feed(5, _ => 10m);
        Assert.Null(_rule.Check(Candle(5, 1_000m)));
    }

    [Fact]
    public void Jumpy_market_needs_a_high_z_score_not_just_a_high_ratio()
    {
        Feed(20, m => m % 2 == 0 ? 1m : 40m); // mean ≈ 20, very high standard deviation

        Assert.Null(_rule.Check(Candle(20, 65m))); // 3.2× the mean, but only ~2.3 standard deviations above it
    }

    [Fact]
    public void Live_candles_other_intervals_and_repeats_are_ignored()
    {
        Feed(20, _ => 10m);

        Assert.Null(_rule.Check(Candle(20, 500m, final: false)));
        Assert.Null(_rule.Check(Candle(20, 500m, interval: "5m")));
        Assert.Null(_rule.Check(Candle(19, 500m))); // an older minute: already seen
        Assert.NotNull(_rule.Check(Candle(20, 500m)));
        Assert.Null(_rule.Check(Candle(20, 600m))); // a correction of the same minute
    }
}

public class DivergenceRuleTests
{
    static readonly DateTimeOffset T0 = new(2026, 12, 2, 1, 0, 0, TimeSpan.Zero);
    readonly DivergenceRule _rule = new(new DivergenceOptions { ThresholdBps = 20, SustainSeconds = 3, MaxQuoteAgeSeconds = 5, CooldownSeconds = 300 });

    static QuoteEvent Quote(string exchange, decimal mid, double seconds) => new()
    {
        Exchange = exchange, Symbol = "BTC-USD", BidPrice = mid - 0.5m, AskPrice = mid + 0.5m, BidSize = 1, AskSize = 1,
        EventTime = T0.AddSeconds(seconds),
    };

    [Fact]
    public void Normal_spread_between_exchanges_is_quiet()
    {
        Assert.Empty(_rule.Check(Quote("coinbase", 60_000m, 0)));
        Assert.Empty(_rule.Check(Quote("kraken", 60_010m, 0.1))); // ~1.7 bps
        Assert.Empty(_rule.Check(Quote("kraken", 60_010m, 10)));
    }

    [Fact]
    public void Divergence_must_last_before_it_alerts_then_cools_down()
    {
        _rule.Check(Quote("coinbase", 60_000m, 0));
        Assert.Empty(_rule.Check(Quote("kraken", 60_300m, 0.5)));   // 50 bps, just started
        Assert.Empty(_rule.Check(Quote("kraken", 60_300m, 2.0)));   // 1.5 s
        _rule.Check(Quote("coinbase", 60_000m, 3.0));
        var alerts = _rule.Check(Quote("kraken", 60_300m, 3.6));    // 3.1 s: alert

        var alert = Assert.Single(alerts);
        Assert.Equal("*", alert.Exchange);
        Assert.Contains("higher on kraken", alert.Message);
        Assert.Empty(_rule.Check(Quote("kraken", 60_300m, 10)));    // cooling down
    }

    [Fact]
    public void Returning_to_normal_resets_the_timer()
    {
        _rule.Check(Quote("coinbase", 60_000m, 0));
        _rule.Check(Quote("kraken", 60_300m, 0.5));
        _rule.Check(Quote("kraken", 60_005m, 2.0));                 // back to normal
        Assert.Empty(_rule.Check(Quote("kraken", 60_300m, 3.6)));   // diverging again, but only just now
    }

    [Fact]
    public void Old_quotes_are_not_compared()
    {
        _rule.Check(Quote("coinbase", 60_000m, 0));
        Assert.Empty(_rule.Check(Quote("kraken", 60_300m, 30)));
        Assert.Empty(_rule.Check(Quote("kraken", 60_300m, 40)));
    }
}

public class StaleFeedRuleTests
{
    static readonly DateTimeOffset T0 = new(2026, 12, 2, 1, 0, 0, TimeSpan.Zero);
    readonly StaleFeedRule _rule = new(new StaleFeedOptions { AfterSeconds = 30 });

    [Fact]
    public void Silence_alerts_once_and_recovery_is_reported()
    {
        _rule.Observe("kraken", T0);
        Assert.Empty(_rule.Check(T0.AddSeconds(20)));

        var stale = Assert.Single(_rule.Check(T0.AddSeconds(31)));
        Assert.Equal(AlertSeverity.Critical, stale.Severity);
        Assert.Empty(_rule.Check(T0.AddSeconds(60))); // not repeated

        var recovered = _rule.Observe("kraken", T0.AddSeconds(70));
        Assert.Equal("feed_recovered", recovered!.Rule);
        Assert.Null(_rule.Observe("kraken", T0.AddSeconds(71)));
    }

    [Fact]
    public void Exchanges_never_seen_are_not_reported() => Assert.Empty(_rule.Check(T0.AddHours(1)));
}
