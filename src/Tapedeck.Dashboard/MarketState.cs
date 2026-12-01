using Tapedeck.Contracts;

namespace Tapedeck.Dashboard;

/// <summary>
/// The dashboard's in-memory view of live trades: recent trades per symbol (so the trade tape is
/// not empty when a page opens) and the latest price per symbol (for the ticker row).
/// Written by <see cref="MarketStreamService"/>, read by HTTP requests, so every access is locked.
/// </summary>
public sealed class MarketState
{
    const int TradesKept = 200;
    static readonly TimeSpan RateWindow = TimeSpan.FromMinutes(1);

    readonly Lock _lock = new();
    readonly Dictionary<string, Stream> _streams = new(StringComparer.Ordinal);

    public static string StreamKey(string exchange, string symbol) => $"{exchange}:{symbol}";

    public void AddTrade(TradeEvent trade)
    {
        lock (_lock)
        {
            var key = StreamKey(trade.Exchange, trade.Symbol);
            if (!_streams.TryGetValue(key, out var s))
                _streams[key] = s = new Stream(trade.Exchange, trade.Symbol);

            s.Recent.Enqueue(trade);
            if (s.Recent.Count > TradesKept) s.Recent.Dequeue();

            s.Arrivals.Enqueue(trade.IngestTime);
            while (s.Arrivals.Count > 0 && s.Arrivals.Peek() < trade.IngestTime - RateWindow) s.Arrivals.Dequeue();

            s.Last = trade;
        }
    }

    /// <summary>Newest first.</summary>
    public IReadOnlyList<TradeEvent> RecentTrades(string exchange, string symbol, int limit)
    {
        lock (_lock)
        {
            return _streams.TryGetValue(StreamKey(exchange, symbol), out var s)
                ? s.Recent.Reverse().Take(limit).ToList()
                : [];
        }
    }

    public IReadOnlyList<Ticker> Tickers()
    {
        lock (_lock)
        {
            return _streams.Values
                .Where(s => s.Last is not null)
                .OrderBy(s => s.Exchange, StringComparer.Ordinal).ThenBy(s => s.Symbol, StringComparer.Ordinal)
                .Select(s => new Ticker(s.Exchange, s.Symbol, s.Last!.Price, s.Last.Side, s.Last.EventTime, s.Arrivals.Count))
                .ToList();
        }
    }

    sealed class Stream(string exchange, string symbol)
    {
        public string Exchange { get; } = exchange;
        public string Symbol { get; } = symbol;
        public Queue<TradeEvent> Recent { get; } = new();
        public Queue<DateTimeOffset> Arrivals { get; } = new();
        public TradeEvent? Last { get; set; }
    }
}

/// <summary>One entry of the ticker row.</summary>
public sealed record Ticker(string Exchange, string Symbol, decimal Price, TradeSide Side, DateTimeOffset Time, int TradesPerMinute);
