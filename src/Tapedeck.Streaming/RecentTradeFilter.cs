namespace Tapedeck.Streaming;

/// <summary>
/// Remembers the last N trade ids per exchange+symbol and rejects repeats. After a reconnect,
/// Coinbase resends recent trades as a snapshot. Trades we already published are dropped here;
/// trades that happened while we were disconnected get through and fill part of the hole.
/// </summary>
/// <remarks>This only covers duplicates the ingestor itself can see. Consumers still deduplicate
/// by <c>TradeEvent.EventId</c>, because Kafka delivery is at-least-once.</remarks>
public sealed class RecentTradeFilter(int capacityPerSymbol = 2_000)
{
    readonly Dictionary<string, Window> _windows = new(StringComparer.Ordinal);

    /// <summary>True the first time a trade is seen; false for a repeat.</summary>
    public bool IsNew(string exchange, string symbol, string tradeId)
    {
        var key = $"{exchange}:{symbol}";
        if (!_windows.TryGetValue(key, out var window))
            _windows[key] = window = new Window();

        if (!window.Ids.Add(tradeId)) return false;

        window.Order.Enqueue(tradeId);
        if (window.Order.Count > capacityPerSymbol)
            window.Ids.Remove(window.Order.Dequeue());
        return true;
    }

    sealed class Window
    {
        public readonly HashSet<string> Ids = new(StringComparer.Ordinal);
        public readonly Queue<string> Order = new();
    }
}
