using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Candles.Aggregation;

/// <summary>Tuning for event-time windowing.</summary>
public sealed record AggregatorSettings
{
    /// <summary>How far out of order trades may arrive before a window is considered complete.
    /// The watermark trails the newest trade time by this much.</summary>
    public TimeSpan OutOfOrderness { get; init; } = TimeSpan.FromSeconds(2);

    /// <summary>How long a closed window is kept after the watermark passes its end, so a late
    /// trade can still correct it. Later trades are dropped and counted.</summary>
    public TimeSpan AllowedLateness { get; init; } = TimeSpan.FromSeconds(30);

    public IReadOnlyList<(string Name, TimeSpan Length)> Intervals { get; init; } = CandleInterval.All;

    /// <summary>The oldest moment whose trades can still change a candle, given the newest event
    /// time. To rebuild state after a restart, read trades from here on.</summary>
    public DateTimeOffset RebuildFrom(DateTimeOffset now) =>
        Intervals.Min(i => CandleInterval.WindowStart(now - OutOfOrderness - AllowedLateness, i.Length));
}

/// <summary>What happened to one trade.</summary>
/// <param name="Duplicate">Seen before; ignored.</param>
/// <param name="Live">Number of intervals where it updated a still-open candle.</param>
/// <param name="Corrected">Number of intervals where it corrected an already-final candle (late, but within allowed lateness).</param>
/// <param name="Dropped">Number of intervals where it arrived too late to count.</param>
public readonly record struct TradeResult(bool Duplicate, int Live, int Corrected, int Dropped);

/// <summary>
/// Turns a stream of trades into OHLCV candles by <b>event time</b> (when trades happened, not when
/// they arrived), for every configured interval at once.
/// </summary>
/// <remarks>
/// <para><b>Watermark</b>: per exchange+symbol, "we believe every trade up to this time has arrived".
/// It is the newest trade time minus <see cref="AggregatorSettings.OutOfOrderness"/>, and it never
/// moves backwards. A window becomes final when the watermark passes its end.</para>
/// <para><b>Late trades</b>: a trade for a final window still counts while the window is within
/// <see cref="AggregatorSettings.AllowedLateness"/>; the candle is re-emitted as a correction.
/// After that the window is forgotten and such trades are dropped.</para>
/// <para>Pure and single-threaded: no clocks, no I/O. Given the same trades in the same order it
/// produces the same candles, which is what makes replay deterministic.</para>
/// </remarks>
public sealed class CandleAggregator(AggregatorSettings settings)
{
    readonly Dictionary<string, SymbolStream> _streams = new(StringComparer.Ordinal);
    readonly RecentTradeFilter _seen = new();
    readonly Dictionary<string, CandleEvent> _changed = new(StringComparer.Ordinal);

    public AggregatorSettings Settings => settings;

    /// <summary>Candles currently held in memory (open, or final but still correctable).</summary>
    public int OpenCandles => _streams.Values.Sum(s => s.Candles.Count);

    public DateTimeOffset? WatermarkOf(string exchange, string symbol) =>
        _streams.TryGetValue(StreamKey(exchange, symbol), out var s) ? s.Watermark : null;

    public TradeResult Add(TradeEvent trade)
    {
        if (!_seen.IsNew(trade.Exchange, trade.Symbol, trade.TradeId))
            return new TradeResult(Duplicate: true, 0, 0, 0);

        var key = StreamKey(trade.Exchange, trade.Symbol);
        if (!_streams.TryGetValue(key, out var stream))
            _streams[key] = stream = new SymbolStream(trade.Exchange, trade.Symbol);

        int live = 0, corrected = 0, dropped = 0;
        foreach (var (name, length) in settings.Intervals)
        {
            var openTime = CandleInterval.WindowStart(trade.EventTime, length);
            var closeTime = openTime + length;

            if (stream.Watermark is { } watermark && closeTime + settings.AllowedLateness <= watermark)
            {
                dropped++; // the window was already forgotten
                continue;
            }

            if (!stream.Candles.TryGetValue((name, openTime), out var candle))
            {
                candle = new CandleState(stream.Exchange, stream.Symbol, name, openTime, closeTime);
                // A late trade can open a window that had no trades before; it is final right away.
                candle.IsFinal = stream.Watermark is { } w && closeTime <= w;
                stream.Candles[(name, openTime)] = candle;
            }

            if (candle.IsFinal) corrected++;
            else live++;

            candle.Apply(trade);
            MarkChanged(candle);
        }

        if (stream.MaxEventTime is not { } max || trade.EventTime > max)
            stream.MaxEventTime = trade.EventTime;
        Advance(stream, stream.MaxEventTime.Value - settings.OutOfOrderness);

        return new TradeResult(Duplicate: false, live, corrected, dropped);
    }

    /// <summary>
    /// Moves every symbol's watermark up to at least <paramref name="watermark"/>. Used for quiet
    /// symbols: without new trades their watermark would never move and their last candle would
    /// never become final. The caller decides when this is safe (live data only, not replay).
    /// </summary>
    public void AdvanceAll(DateTimeOffset watermark)
    {
        foreach (var stream in _streams.Values) Advance(stream, watermark);
    }

    /// <summary>Returns every candle that changed since the last call (latest version only),
    /// in a fixed order, and clears the list.</summary>
    public IReadOnlyList<CandleEvent> DrainChanges()
    {
        if (_changed.Count == 0) return [];
        var result = _changed.Values
            .OrderBy(c => c.Exchange, StringComparer.Ordinal)
            .ThenBy(c => c.Symbol, StringComparer.Ordinal)
            .ThenBy(c => c.CloseTime - c.OpenTime)
            .ThenBy(c => c.OpenTime)
            .ToList();
        _changed.Clear();
        return result;
    }

    void Advance(SymbolStream stream, DateTimeOffset candidate)
    {
        if (stream.Watermark is { } current && candidate <= current) return; // never backwards
        stream.Watermark = candidate;

        List<(string, DateTimeOffset)>? expired = null;
        foreach (var (key, candle) in stream.Candles)
        {
            if (!candle.IsFinal && candle.CloseTime <= candidate)
            {
                candle.IsFinal = true;
                MarkChanged(candle);
            }

            if (candle.CloseTime + settings.AllowedLateness <= candidate)
                (expired ??= []).Add(key);
        }

        if (expired is null) return;
        foreach (var key in expired) stream.Candles.Remove(key);
    }

    void MarkChanged(CandleState candle)
    {
        var snapshot = candle.ToEvent();
        _changed[snapshot.Key] = snapshot;
    }

    static string StreamKey(string exchange, string symbol) => $"{exchange}:{symbol}";

    sealed class SymbolStream(string exchange, string symbol)
    {
        public string Exchange { get; } = exchange;
        public string Symbol { get; } = symbol;
        public DateTimeOffset? MaxEventTime { get; set; }
        public DateTimeOffset? Watermark { get; set; }
        public Dictionary<(string Interval, DateTimeOffset OpenTime), CandleState> Candles { get; } = [];
    }
}
