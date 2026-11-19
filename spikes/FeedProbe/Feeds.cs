using System.Text.Json;
using System.Text.Json.Nodes;

namespace FeedProbe;

/// <summary>One public exchange WebSocket feed: where to connect, how to subscribe,
/// and how to label and count its messages for the rate statistics.</summary>
interface IExchangeFeed
{
    string Name { get; }
    Uri Endpoint { get; }

    /// <summary>Messages to send right after connecting.</summary>
    IEnumerable<string> SubscribeMessages(Options options);

    /// <summary>A short label for a message, used for the per-type counts (e.g. "market_trades:update").</summary>
    string Classify(JsonElement root);

    /// <summary>Number of data items (trades or book levels) in a message. One WebSocket message
    /// often batches many items, so items/sec is the more meaningful throughput number.</summary>
    int CountItems(JsonElement root);

    /// <summary>True for subscription acks, status and error messages, which are worth printing.</summary>
    bool IsNoteworthy(string label);
}

static class Feeds
{
    public static IExchangeFeed Create(string exchange) => exchange switch
    {
        "coinbase" => new CoinbaseFeed(),
        "kraken" => new KrakenFeed(),
        _ => throw new ArgumentOutOfRangeException(nameof(exchange), exchange, "unknown exchange"),
    };

    internal static string Serialize(JsonObject o) => o.ToJsonString();

    internal static JsonArray ToJsonArray(IEnumerable<string> values) => new(values.Select(v => (JsonNode)v!).ToArray());

    internal static string? GetString(JsonElement e, string property) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(property, out var v) && v.ValueKind == JsonValueKind.String
            ? v.GetString()
            : null;

    internal static int ArrayLength(JsonElement e, string property) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(property, out var v) && v.ValueKind == JsonValueKind.Array
            ? v.GetArrayLength()
            : 0;
}

/// <summary>
/// Coinbase Advanced Trade public market-data feed. Market-data channels need no authentication.
/// Docs: https://docs.cdp.coinbase.com/coinbase-app/advanced-trade-apis/websocket/websocket-channels
/// </summary>
sealed class CoinbaseFeed : IExchangeFeed
{
    public string Name => "coinbase";
    public Uri Endpoint { get; } = new("wss://advanced-trade-ws.coinbase.com");

    public IEnumerable<string> SubscribeMessages(Options options)
    {
        // One channel per subscribe message. Symbols are already in Coinbase's BASE-QUOTE form.
        yield return Feeds.Serialize(new JsonObject
        {
            ["type"] = "subscribe",
            ["product_ids"] = Feeds.ToJsonArray(options.Symbols),
            ["channel"] = options.Channel == "book" ? "level2" : "market_trades",
        });

        // The server may close a connection whose channels go quiet; heartbeats keep it open.
        yield return Feeds.Serialize(new JsonObject { ["type"] = "subscribe", ["channel"] = "heartbeats" });
    }

    public string Classify(JsonElement root)
    {
        if (Feeds.GetString(root, "type") == "error") return "error";
        var channel = Feeds.GetString(root, "channel");
        if (channel is null) return "other";

        // Snapshot vs update matters for order-book reconstruction, so keep it in the label.
        if (root.TryGetProperty("events", out var events) && events.ValueKind == JsonValueKind.Array
            && events.GetArrayLength() > 0 && Feeds.GetString(events[0], "type") is { } eventType)
            return $"{channel}:{eventType}";
        return channel;
    }

    public int CountItems(JsonElement root)
    {
        if (!root.TryGetProperty("events", out var events) || events.ValueKind != JsonValueKind.Array) return 0;
        var n = 0;
        foreach (var ev in events.EnumerateArray())
            n += Feeds.ArrayLength(ev, "trades") + Feeds.ArrayLength(ev, "updates");
        return n;
    }

    public bool IsNoteworthy(string label) => label is "error" or "subscriptions" or "other";
}

/// <summary>
/// Kraken Spot WebSocket API v2, public endpoint. No authentication for market data.
/// Docs: https://docs.kraken.com/api/docs/websocket-v2/trade and .../websocket-v2/book
/// </summary>
sealed class KrakenFeed : IExchangeFeed
{
    public string Name => "kraken";
    public Uri Endpoint { get; } = new("wss://ws.kraken.com/v2");

    public IEnumerable<string> SubscribeMessages(Options options)
    {
        var symbols = Feeds.ToJsonArray(options.Symbols.Select(s => s.Replace('-', '/'))); // BTC-USD -> BTC/USD

        var parameters = options.Channel == "book"
            ? new JsonObject { ["channel"] = "book", ["symbol"] = symbols, ["depth"] = options.Depth, ["snapshot"] = true }
            : new JsonObject { ["channel"] = "trade", ["symbol"] = symbols, ["snapshot"] = false };

        // Kraken sends heartbeats on its own once a subscription is active.
        yield return Feeds.Serialize(new JsonObject { ["method"] = "subscribe", ["params"] = parameters });
    }

    public string Classify(JsonElement root)
    {
        if (Feeds.GetString(root, "method") is { } method)
        {
            var ok = root.TryGetProperty("success", out var s) && s.ValueKind == JsonValueKind.True;
            return ok ? $"ack:{method}" : $"ack:{method}:failed";
        }

        var channel = Feeds.GetString(root, "channel");
        if (channel is null) return "other";
        return Feeds.GetString(root, "type") is { } type ? $"{channel}:{type}" : channel;
    }

    public int CountItems(JsonElement root)
    {
        var channel = Feeds.GetString(root, "channel");
        if (channel is not ("trade" or "book")) return 0;
        if (!root.TryGetProperty("data", out var data) || data.ValueKind != JsonValueKind.Array) return 0;

        if (channel == "trade") return data.GetArrayLength();

        var n = 0; // book: count changed price levels
        foreach (var entry in data.EnumerateArray())
            n += Feeds.ArrayLength(entry, "bids") + Feeds.ArrayLength(entry, "asks");
        return n;
    }

    public bool IsNoteworthy(string label) => label.StartsWith("ack:") || label.StartsWith("status") || label == "other";
}
