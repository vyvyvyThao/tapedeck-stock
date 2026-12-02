using System.Globalization;
using System.IO.Hashing;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Ingestor.Exchanges;

/// <summary>
/// Kraken Spot WebSocket API v2, public: <c>trade</c> and <c>book</c> channels. No authentication.
/// Docs: https://docs.kraken.com/api/docs/websocket-v2/trade and https://docs.kraken.com/api/docs/websocket-v2/book
/// </summary>
/// <remarks>
/// Facts verified against recordings (2026-12-02):
/// <list type="bullet">
/// <item>Symbols are written BTC/USD; we convert to and from BTC-USD.</item>
/// <item>Trade <c>side</c> is already the aggressor (taker) side, unlike Coinbase.</item>
/// <item>Prices and sizes are JSON numbers written with fixed precision ("0.00040000"). The book
/// checksum is computed from exactly that text, so numbers are read from their raw text.</item>
/// <item>No sequence numbers. Integrity comes from <c>checksum</c>: CRC32 of the top 10 levels after
/// each update. Our recomputation matched all 18,321 updates in the recording.</item>
/// <item>The book is depth-limited: after each update the client must drop levels beyond the
/// subscribed depth, or its checksum will drift.</item>
/// </list>
/// </remarks>
public sealed class KrakenAdapter(int bookDepth = 100) : IExchangeAdapter
{
    public string Exchange => "kraken";
    public Uri Endpoint { get; } = new("wss://ws.kraken.com/v2");
    public int? ExchangeBookDepth => bookDepth;

    public IEnumerable<string> SubscribeMessages(IReadOnlyList<string> symbols, bool includeBook)
    {
        var krakenSymbols = new JsonArray(symbols.Select(s => (JsonNode)JsonValue.Create(ToKraken(s))).ToArray());

        // snapshot=true: Kraken resends its latest trades after each (re)connect. Our duplicate
        // filter drops the ones already published; the rest fill part of any disconnect gap.
        yield return Subscribe(new JsonObject { ["channel"] = "trade", ["symbol"] = krakenSymbols, ["snapshot"] = true });

        if (includeBook)
            yield return Subscribe(new JsonObject
            {
                ["channel"] = "book",
                ["symbol"] = krakenSymbols.DeepClone(),
                ["depth"] = bookDepth,
                ["snapshot"] = true,
            });
        // Kraken sends heartbeats on its own once a subscription is active.
    }

    static string Subscribe(JsonObject parameters) =>
        new JsonObject { ["method"] = "subscribe", ["params"] = parameters }.ToJsonString();

    public FeedMessage Parse(JsonElement message, DateTimeOffset receivedAt, List<TradeEvent> trades, List<ExchangeBookUpdate> books)
    {
        // Responses to our requests: {"method":"subscribe","success":true,...}
        if (Json.GetString(message, "method") is { } method)
        {
            var ok = message.TryGetProperty("success", out var s) && s.ValueKind == JsonValueKind.True;
            return ok
                ? new FeedMessage(FeedMessageKind.SubscriptionAck, Detail: $"{method} {(message.TryGetProperty("result", out var r) ? r.GetRawText() : "")}")
                : new FeedMessage(FeedMessageKind.Error, Detail: message.GetRawText());
        }

        var type = Json.GetString(message, "type");
        return Json.GetString(message, "channel") switch
        {
            "heartbeat" => new FeedMessage(FeedMessageKind.Heartbeat),
            "status" => new FeedMessage(FeedMessageKind.Status, Detail: Json.Array(message, "data").GetRawText()),
            "trade" => ParseTrades(message, type == "snapshot", receivedAt, trades),
            "book" => ParseBook(message, type == "snapshot", receivedAt, books),
            _ => new FeedMessage(FeedMessageKind.Other, Detail: message.GetRawText()),
        };
    }

    FeedMessage ParseTrades(JsonElement message, bool snapshot, DateTimeOffset receivedAt, List<TradeEvent> trades)
    {
        var rejected = 0;
        foreach (var t in Json.Array(message, "data").EnumerateArray())
        {
            if (Json.GetString(t, "symbol") is not { Length: > 0 } symbol
                || !t.TryGetProperty("trade_id", out var id) || id.ValueKind != JsonValueKind.Number
                || !Json.TryGetDecimal(t, "price", out var price) || price <= 0
                || !Json.TryGetDecimal(t, "qty", out var qty) || qty <= 0
                || !Json.TryGetTime(t, "timestamp", out var time))
            {
                rejected++;
                continue;
            }

            trades.Add(new TradeEvent
            {
                Exchange = Exchange,
                Symbol = FromKraken(symbol),
                TradeId = id.GetRawText(),
                Price = price,
                Size = qty,
                Side = Json.GetString(t, "side") switch
                {
                    "buy" => TradeSide.Buy,
                    "sell" => TradeSide.Sell,
                    _ => TradeSide.Unknown,
                },
                EventTime = time,
                IngestTime = receivedAt,
            });
        }
        return new FeedMessage(snapshot ? FeedMessageKind.TradeSnapshot : FeedMessageKind.Trades, Rejected: rejected);
    }

    static FeedMessage ParseBook(JsonElement message, bool snapshot, DateTimeOffset receivedAt, List<ExchangeBookUpdate> books)
    {
        var rejected = 0;
        foreach (var d in Json.Array(message, "data").EnumerateArray())
        {
            if (Json.GetString(d, "symbol") is not { Length: > 0 } symbol) { rejected++; continue; }

            uint? checksum = d.TryGetProperty("checksum", out var c) && c.TryGetUInt32(out var value) ? value : null;
            var time = Json.TryGetTime(d, "timestamp", out var t) ? t : receivedAt; // snapshots carry no timestamp
            var update = new ExchangeBookUpdate(FromKraken(symbol), snapshot, [], [], time, checksum);

            rejected += ReadLevels(Json.Array(d, "bids"), update.Bids);
            rejected += ReadLevels(Json.Array(d, "asks"), update.Asks);
            books.Add(update);
        }
        return new FeedMessage(FeedMessageKind.Book, Rejected: rejected);
    }

    static int ReadLevels(JsonElement levels, List<BookLevel> into)
    {
        var rejected = 0;
        foreach (var l in levels.EnumerateArray())
        {
            if (Json.TryGetDecimal(l, "price", out var price) && Json.TryGetDecimal(l, "qty", out var qty))
                into.Add(new BookLevel(price, qty));
            else
                rejected++;
        }
        return rejected;
    }

    /// <summary>
    /// Kraken's checksum: for the top 10 asks (lowest first) and then the top 10 bids (highest first),
    /// write price and quantity with the decimal point removed and leading zeros dropped, join it all,
    /// and take the CRC32.
    /// </summary>
    public bool VerifyChecksum(OrderBook book, uint checksum) => Checksum(book) == checksum;

    public static uint Checksum(OrderBook book)
    {
        var text = new StringBuilder(1000);
        foreach (var l in book.TopAsks(10)) text.Append(Digits(l.Price)).Append(Digits(l.Size));
        foreach (var l in book.TopBids(10)) text.Append(Digits(l.Price)).Append(Digits(l.Size));
        return Crc32.HashToUInt32(Encoding.ASCII.GetBytes(text.ToString()));
    }

    static string Digits(decimal value) =>
        value.ToString(CultureInfo.InvariantCulture).Replace(".", "", StringComparison.Ordinal).TrimStart('0');

    public static string ToKraken(string symbol) => symbol.Replace('-', '/');
    public static string FromKraken(string symbol) => symbol.Replace('/', '-');
}
