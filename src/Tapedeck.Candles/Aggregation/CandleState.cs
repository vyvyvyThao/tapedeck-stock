using Tapedeck.Contracts;

namespace Tapedeck.Candles.Aggregation;

/// <summary>One candle being built. Mutable on purpose: it changes with every trade.
/// <see cref="ToEvent"/> takes an immutable snapshot to publish.</summary>
sealed class CandleState(string exchange, string symbol, string interval, DateTimeOffset openTime, DateTimeOffset closeTime)
{
    decimal _open, _high, _low, _close, _volume, _buyVolume;
    int _count;
    DateTimeOffset _firstTime, _lastTime;

    public DateTimeOffset OpenTime => openTime;
    public DateTimeOffset CloseTime => closeTime;
    public bool IsFinal { get; set; }

    public void Apply(TradeEvent trade)
    {
        if (_count == 0)
        {
            _open = _high = _low = _close = trade.Price;
            _firstTime = _lastTime = trade.EventTime;
        }
        else
        {
            // Open and close follow event time, not arrival order: an out-of-order trade that
            // happened earlier than the current first trade becomes the new open.
            if (trade.EventTime < _firstTime) { _open = trade.Price; _firstTime = trade.EventTime; }
            if (trade.EventTime >= _lastTime) { _close = trade.Price; _lastTime = trade.EventTime; }
            if (trade.Price > _high) _high = trade.Price;
            if (trade.Price < _low) _low = trade.Price;
        }

        _volume += trade.Size;
        if (trade.Side == TradeSide.Buy) _buyVolume += trade.Size;
        _count++;
    }

    public CandleEvent ToEvent() => new()
    {
        Exchange = exchange,
        Symbol = symbol,
        Interval = interval,
        OpenTime = openTime,
        CloseTime = closeTime,
        Open = _open,
        High = _high,
        Low = _low,
        Close = _close,
        Volume = _volume,
        BuyVolume = _buyVolume,
        TradeCount = _count,
        IsFinal = IsFinal,
    };
}
