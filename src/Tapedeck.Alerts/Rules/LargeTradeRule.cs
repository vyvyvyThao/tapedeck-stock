using System.Globalization;
using Tapedeck.Contracts;

namespace Tapedeck.Alerts.Rules;

/// <summary>Flags single trades with a large notional value (price × size), e.g. a "whale" buying
/// $2M of BTC at once. Notional in the quote currency (USD) makes one threshold work for every symbol.</summary>
public sealed class LargeTradeRule(LargeTradeOptions options)
{
    public AlertEvent? Check(TradeEvent trade)
    {
        var notional = trade.Price * trade.Size;
        if (notional < options.MinNotional) return null;

        var side = trade.Side == TradeSide.Sell ? "sell" : trade.Side == TradeSide.Buy ? "buy" : "trade";
        return new AlertEvent
        {
            AlertId = $"large_trade:{trade.EventId}",
            Rule = "large_trade",
            Severity = notional >= options.CriticalNotional ? AlertSeverity.Critical : AlertSeverity.Warning,
            Exchange = trade.Exchange,
            Symbol = trade.Symbol,
            Message = string.Create(CultureInfo.InvariantCulture,
                $"Large {side} on {trade.Exchange}: {trade.Size:0.########} {Base(trade.Symbol)} at {trade.Price:#,0.########} = {Quote(trade.Symbol)} {notional:#,0}"),
            Time = trade.EventTime,
            Values = new Dictionary<string, decimal> { ["price"] = trade.Price, ["size"] = trade.Size, ["notional"] = Math.Round(notional, 2) },
        };
    }

    static string Base(string symbol) => symbol.Split('-')[0];
    static string Quote(string symbol) => symbol.Split('-')[^1];
}
