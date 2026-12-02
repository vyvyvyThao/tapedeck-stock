using Tapedeck.Contracts;

namespace Tapedeck.Dashboard;

/// <summary>
/// The dashboard's in-memory view of the live market: recent trades, last price, best bid/ask and
/// latest depth per exchange+symbol, and recent alerts. Lets a freshly opened page show something
/// at once instead of waiting for the next update. Written by <see cref="MarketStreamService"/>,
/// read by HTTP requests, so every access is locked.
/// </summary>
public sealed class MarketState
{
    const int TradesKept = 200;
    const int AlertsKept = 100;
    static readonly TimeSpan RateWindow = TimeSpan.FromMinutes(1);

    readonly Lock _lock = new();
    readonly Dictionary<string, Stream> _streams = new(StringComparer.Ordinal);
    readonly LinkedList<AlertEvent> _alerts = new();
    readonly HashSet<string> _alertIds = new(StringComparer.Ordinal);

    public static string StreamKey(string exchange, string symbol) => $"{exchange}:{symbol}";

    public void AddTrade(TradeEvent trade)
    {
        lock (_lock)
        {
            var s = GetStream(trade.Exchange, trade.Symbol);
            s.Recent.Enqueue(trade);
            if (s.Recent.Count > TradesKept) s.Recent.Dequeue();

            s.Arrivals.Enqueue(trade.IngestTime);
            while (s.Arrivals.Count > 0 && s.Arrivals.Peek() < trade.IngestTime - RateWindow) s.Arrivals.Dequeue();

            s.LastTrade = trade;
        }
    }

    public void SetQuote(QuoteEvent quote)
    {
        lock (_lock) GetStream(quote.Exchange, quote.Symbol).Quote = quote;
    }

    public void SetDepth(DepthEvent depth)
    {
        lock (_lock) GetStream(depth.Exchange, depth.Symbol).Depth = depth;
    }

    /// <returns>False if this alert was already seen (alert ids are deterministic).</returns>
    public bool AddAlert(AlertEvent alert)
    {
        lock (_lock)
        {
            if (!_alertIds.Add(alert.AlertId)) return false;
            _alerts.AddFirst(alert);
            if (_alerts.Count > AlertsKept)
            {
                _alertIds.Remove(_alerts.Last!.Value.AlertId);
                _alerts.RemoveLast();
            }
            return true;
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

    public DepthEvent? Depth(string exchange, string symbol)
    {
        lock (_lock) return _streams.TryGetValue(StreamKey(exchange, symbol), out var s) ? s.Depth : null;
    }

    /// <summary>Newest first.</summary>
    public IReadOnlyList<AlertEvent> RecentAlerts(int limit)
    {
        lock (_lock) return _alerts.Take(limit).ToList();
    }

    public IReadOnlyList<Ticker> Tickers()
    {
        lock (_lock)
        {
            return _streams.Values
                .Where(s => s.LastTrade is not null || s.Quote is not null)
                .OrderBy(s => s.Symbol, StringComparer.Ordinal).ThenBy(s => s.Exchange, StringComparer.Ordinal)
                .Select(s => new Ticker(
                    s.Exchange, s.Symbol,
                    s.LastTrade?.Price ?? s.Quote!.Mid,
                    s.LastTrade?.Side ?? TradeSide.Unknown,
                    s.LastTrade?.EventTime ?? s.Quote!.EventTime,
                    s.Arrivals.Count,
                    s.Quote?.BidPrice, s.Quote?.AskPrice, s.Quote?.Mid, s.Quote?.SpreadBps))
                .ToList();
        }
    }

    Stream GetStream(string exchange, string symbol)
    {
        var key = StreamKey(exchange, symbol);
        if (!_streams.TryGetValue(key, out var s)) _streams[key] = s = new Stream(exchange, symbol);
        return s;
    }

    sealed class Stream(string exchange, string symbol)
    {
        public string Exchange { get; } = exchange;
        public string Symbol { get; } = symbol;
        public Queue<TradeEvent> Recent { get; } = new();
        public Queue<DateTimeOffset> Arrivals { get; } = new();
        public TradeEvent? LastTrade { get; set; }
        public QuoteEvent? Quote { get; set; }
        public DepthEvent? Depth { get; set; }
    }
}

/// <summary>One entry of the ticker row. Quote fields are null until the Books service has a
/// valid book for this stream.</summary>
public sealed record Ticker(
    string Exchange, string Symbol, decimal Price, TradeSide Side, DateTimeOffset Time, int TradesPerMinute,
    decimal? BidPrice, decimal? AskPrice, decimal? Mid, decimal? SpreadBps);
