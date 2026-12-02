using System.Text.Json;
using System.Text.Json.Nodes;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Ingestor.Exchanges;

/// <summary>
/// Coinbase Advanced Trade public WebSocket: <c>market_trades</c> and <c>level2</c> channels.
/// No authentication needed.
/// Docs: https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels
/// </summary>
/// <remarks>
/// Facts verified against recordings (2026-12-01/02), not only the docs:
/// <list type="bullet">
/// <item><c>sequence_num</c> starts at 0 on every connection and counts every message on it, across
/// all channels. A missing number = a lost message; for the book that means resubscribing.</item>
/// <item>Trade <c>side</c> is the side of the resting (maker) order; the aggressor is the opposite.</item>
/// <item><c>level2</c> data arrives on channel <c>l2_data</c>: one full-depth snapshot per product
/// (about 1.5 MB for SOL-USD), then updates where <c>new_quantity</c> is the new total (0 = removed).
/// Coinbase has no book checksum; the sequence number is the integrity check.</item>
/// </list>
/// </remarks>
public sealed class CoinbaseAdapter : IExchangeAdapter
{
    public string Exchange => "coinbase";
    public Uri Endpoint { get; } = new("wss://advanced-trade-ws.coinbase.com");
    public int? ExchangeBookDepth => null; // full book

    public IEnumerable<string> SubscribeMessages(IReadOnlyList<string> symbols, bool includeBook)
    {
        // Coinbase already uses the canonical BASE-QUOTE form, so symbols pass through unchanged.
        yield return Subscribe("market_trades", symbols);
        if (includeBook) yield return Subscribe("level2", symbols);

        // Coinbase may close connections whose channels are quiet; heartbeats keep it open.
        yield return new JsonObject { ["type"] = "subscribe", ["channel"] = "heartbeats" }.ToJsonString();
    }

    static string Subscribe(string channel, IReadOnlyList<string> symbols) => new JsonObject
    {
        ["type"] = "subscribe",
        ["product_ids"] = new JsonArray(symbols.Select(s => (JsonNode)JsonValue.Create(s)).ToArray()),
        ["channel"] = channel,
    }.ToJsonString();

    public FeedMessage Parse(JsonElement message, DateTimeOffset receivedAt, List<TradeEvent> trades, List<ExchangeBookUpdate> books)
    {
        if (Json.GetString(message, "type") == "error")
            return new FeedMessage(FeedMessageKind.Error, Detail: message.GetRawText());

        long? sequence = message.TryGetProperty("sequence_num", out var seq) && seq.TryGetInt64(out var n) ? n : null;

        return Json.GetString(message, "channel") switch
        {
            "heartbeats" => new FeedMessage(FeedMessageKind.Heartbeat, sequence),
            "subscriptions" => new FeedMessage(FeedMessageKind.SubscriptionAck, sequence, Detail: Json.Array(message, "events").ToString()),
            "market_trades" => ParseTrades(message, sequence, receivedAt, trades),
            "l2_data" => ParseBook(message, sequence, receivedAt, books),
            _ => new FeedMessage(FeedMessageKind.Other, sequence, Detail: message.GetRawText()),
        };
    }

    FeedMessage ParseTrades(JsonElement message, long? sequence, DateTimeOffset receivedAt, List<TradeEvent> trades)
    {
        var kind = FeedMessageKind.Trades;
        var rejected = 0;
        foreach (var ev in Json.Array(message, "events").EnumerateArray())
        {
            if (Json.GetString(ev, "type") == "snapshot") kind = FeedMessageKind.TradeSnapshot;
            foreach (var t in Json.Array(ev, "trades").EnumerateArray())
            {
                if (TryParseTrade(t, receivedAt) is { } trade) trades.Add(trade);
                else rejected++;
            }
        }
        return new FeedMessage(kind, sequence, rejected);
    }

    TradeEvent? TryParseTrade(JsonElement t, DateTimeOffset receivedAt)
    {
        if (Json.GetString(t, "product_id") is not { Length: > 0 } symbol
            || Json.GetString(t, "trade_id") is not { Length: > 0 } tradeId
            || !Json.TryGetDecimal(t, "price", out var price) || price <= 0
            || !Json.TryGetDecimal(t, "size", out var size) || size <= 0
            || !Json.TryGetTime(t, "time", out var time))
            return null;

        return new TradeEvent
        {
            Exchange = Exchange,
            Symbol = symbol,
            TradeId = tradeId,
            Price = price,
            Size = size,
            Side = Json.GetString(t, "side") switch // maker side → aggressor side
            {
                "BUY" => TradeSide.Sell,
                "SELL" => TradeSide.Buy,
                _ => TradeSide.Unknown,
            },
            EventTime = time,
            IngestTime = receivedAt,
        };
    }

    static FeedMessage ParseBook(JsonElement message, long? sequence, DateTimeOffset receivedAt, List<ExchangeBookUpdate> books)
    {
        var rejected = 0;
        foreach (var ev in Json.Array(message, "events").EnumerateArray())
        {
            if (Json.GetString(ev, "product_id") is not { Length: > 0 } symbol) { rejected++; continue; }

            var update = new ExchangeBookUpdate(symbol, Json.GetString(ev, "type") == "snapshot", [], [], receivedAt, Checksum: null);
            var latest = DateTimeOffset.MinValue;
            foreach (var u in Json.Array(ev, "updates").EnumerateArray())
            {
                if (!Json.TryGetDecimal(u, "price_level", out var price) || !Json.TryGetDecimal(u, "new_quantity", out var qty))
                {
                    rejected++;
                    continue;
                }

                var level = new BookLevel(price, qty);
                switch (Json.GetString(u, "side"))
                {
                    case "bid": update.Bids.Add(level); break;
                    case "offer": update.Asks.Add(level); break;
                    default: rejected++; continue;
                }

                if (Json.TryGetTime(u, "event_time", out var t) && t > latest) latest = t;
            }

            books.Add(latest == DateTimeOffset.MinValue ? update : update with { EventTime = latest });
        }
        return new FeedMessage(FeedMessageKind.Book, sequence, rejected);
    }

    public bool VerifyChecksum(OrderBook book, uint checksum) => true; // Coinbase sends no checksum
}
