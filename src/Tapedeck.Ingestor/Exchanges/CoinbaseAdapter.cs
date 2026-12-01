using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Tapedeck.Contracts;

namespace Tapedeck.Ingestor.Exchanges;

/// <summary>
/// Coinbase Advanced Trade public WebSocket, <c>market_trades</c> channel. No authentication needed.
/// Docs: https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels
/// </summary>
/// <remarks>
/// Facts verified against a recording (2026-12-01), not only the docs:
/// <list type="bullet">
/// <item><c>sequence_num</c> starts at 0 on every connection and counts every message on it,
/// across all channels (trades, heartbeats, subscriptions). A missing number = a lost message.</item>
/// <item><c>side</c> is the side of the resting (maker) order. When it flips BUY→SELL the price
/// goes up, which only fits a maker side. The aggressor side is therefore the opposite.</item>
/// <item>The first <c>market_trades</c> message is a <c>snapshot</c> of recent trades, newest first.</item>
/// </list>
/// </remarks>
public sealed class CoinbaseAdapter : IExchangeAdapter
{
    public string Exchange => "coinbase";
    public Uri Endpoint { get; } = new("wss://advanced-trade-ws.coinbase.com");

    public IEnumerable<string> SubscribeMessages(IReadOnlyList<string> symbols)
    {
        // Coinbase already uses the canonical BASE-QUOTE form, so symbols pass through unchanged.
        var productIds = new JsonArray(symbols.Select(s => (JsonNode)JsonValue.Create(s)).ToArray());
        yield return new JsonObject
        {
            ["type"] = "subscribe",
            ["product_ids"] = productIds,
            ["channel"] = "market_trades",
        }.ToJsonString();

        // Coinbase may close connections whose channels are quiet; heartbeats keep it open.
        yield return new JsonObject { ["type"] = "subscribe", ["channel"] = "heartbeats" }.ToJsonString();
    }

    public FeedMessage Parse(JsonElement message, DateTimeOffset receivedAt, List<TradeEvent> trades)
    {
        if (GetString(message, "type") == "error")
            return new FeedMessage(FeedMessageKind.Error, Detail: message.GetRawText());

        long? sequence = message.TryGetProperty("sequence_num", out var seq) && seq.TryGetInt64(out var n) ? n : null;

        switch (GetString(message, "channel"))
        {
            case "heartbeats":
                return new FeedMessage(FeedMessageKind.Heartbeat, sequence);
            case "subscriptions":
                return new FeedMessage(FeedMessageKind.SubscriptionAck, sequence, Detail: Events(message).ToString());
            case "market_trades":
                break;
            default:
                return new FeedMessage(FeedMessageKind.Other, sequence, Detail: message.GetRawText());
        }

        var kind = FeedMessageKind.Trades;
        var rejected = 0;
        foreach (var ev in Events(message).EnumerateArray())
        {
            if (GetString(ev, "type") == "snapshot") kind = FeedMessageKind.TradeSnapshot;
            if (!ev.TryGetProperty("trades", out var list) || list.ValueKind != JsonValueKind.Array) continue;

            foreach (var t in list.EnumerateArray())
            {
                if (TryParseTrade(t, receivedAt) is { } trade) trades.Add(trade);
                else rejected++;
            }
        }

        return new FeedMessage(kind, sequence, rejected);
    }

    TradeEvent? TryParseTrade(JsonElement t, DateTimeOffset receivedAt)
    {
        // Prices and sizes arrive as strings ("59248.46") so no precision is lost; parse them as decimal.
        if (GetString(t, "product_id") is not { Length: > 0 } symbol
            || GetString(t, "trade_id") is not { Length: > 0 } tradeId
            || !decimal.TryParse(GetString(t, "price"), NumberStyles.Number, CultureInfo.InvariantCulture, out var price)
            || !decimal.TryParse(GetString(t, "size"), NumberStyles.Number, CultureInfo.InvariantCulture, out var size)
            || !DateTimeOffset.TryParse(GetString(t, "time"), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out var time)
            || price <= 0 || size <= 0)
            return null;

        return new TradeEvent
        {
            Exchange = Exchange,
            Symbol = symbol,
            TradeId = tradeId,
            Price = price,
            Size = size,
            Side = AggressorSide(GetString(t, "side")),
            EventTime = time,
            IngestTime = receivedAt,
        };
    }

    /// <summary>Coinbase reports the maker side; the aggressor is the other side.</summary>
    static TradeSide AggressorSide(string? makerSide) => makerSide switch
    {
        "BUY" => TradeSide.Sell,
        "SELL" => TradeSide.Buy,
        _ => TradeSide.Unknown,
    };

    static JsonElement Events(JsonElement message) =>
        message.TryGetProperty("events", out var e) && e.ValueKind == JsonValueKind.Array ? e : EmptyArray;

    static readonly JsonElement EmptyArray = JsonDocument.Parse("[]").RootElement;

    static string? GetString(JsonElement e, string property) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(property, out var v) && v.ValueKind == JsonValueKind.String
            ? v.GetString()
            : null;
}
