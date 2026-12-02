using System.Globalization;
using System.Text.Json;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Ingestor.Exchanges;

/// <summary>
/// Everything exchange-specific lives behind this interface: where to connect, how to subscribe,
/// how to turn the exchange's JSON into normalized trades and book updates, and how to check the
/// exchange's own book checksum. Connection, gap handling and publishing are shared.
/// </summary>
public interface IExchangeAdapter
{
    /// <summary>Lowercase name, used in events and logs.</summary>
    string Exchange { get; }

    Uri Endpoint { get; }

    /// <summary>Book depth the exchange maintains for us, or null for the full book. Our copy must
    /// be cut to this depth after every update, or it will not match the exchange's checksum.</summary>
    int? ExchangeBookDepth { get; }

    /// <summary>Messages to send right after each (re)connect. Symbols are canonical (BTC-USD).</summary>
    IEnumerable<string> SubscribeMessages(IReadOnlyList<string> symbols, bool includeBook);

    /// <summary>Reads one WebSocket message, appending any trades and book updates it contains.</summary>
    FeedMessage Parse(JsonElement message, DateTimeOffset receivedAt, List<TradeEvent> trades, List<ExchangeBookUpdate> books);

    /// <summary>True if <paramref name="book"/> matches the exchange's checksum. Exchanges without
    /// book checksums return true and rely on sequence numbers instead.</summary>
    bool VerifyChecksum(OrderBook book, uint checksum);
}

/// <summary>A book change exactly as the exchange sent it, in canonical symbols and decimals.</summary>
/// <param name="IsSnapshot">True: replace the whole book. False: apply as changes (size 0 = remove).</param>
/// <param name="Checksum">The exchange's checksum of its book after this update, if it sends one.</param>
public sealed record ExchangeBookUpdate(
    string Symbol,
    bool IsSnapshot,
    List<BookLevel> Bids,
    List<BookLevel> Asks,
    DateTimeOffset EventTime,
    uint? Checksum);

/// <param name="Kind">What the message was.</param>
/// <param name="Sequence">The exchange's per-connection message counter, if it has one.</param>
/// <param name="Rejected">Items in the message that could not be parsed and were skipped.</param>
/// <param name="Detail">Error, status or subscription text worth logging.</param>
public readonly record struct FeedMessage(
    FeedMessageKind Kind,
    long? Sequence = null,
    int Rejected = 0,
    string? Detail = null);

public enum FeedMessageKind
{
    /// <summary>Trades that happened just now.</summary>
    Trades,
    /// <summary>Recent trades sent once after subscribing. They may overlap trades already published.</summary>
    TradeSnapshot,
    /// <summary>Order-book snapshot or update(s).</summary>
    Book,
    Heartbeat,
    SubscriptionAck,
    /// <summary>Exchange status, e.g. upcoming maintenance.</summary>
    Status,
    Error,
    Other,
}

/// <summary>Small JSON helpers shared by the adapters.</summary>
static class Json
{
    public static string? GetString(JsonElement e, string property) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(property, out var v) && v.ValueKind == JsonValueKind.String
            ? v.GetString()
            : null;

    /// <summary>Reads a number that may be sent as a JSON string ("59248.46") or a JSON number
    /// (59248.46), from its exact text, so trailing zeros (scale) survive. Kraken's checksum
    /// depends on them.</summary>
    public static bool TryGetDecimal(JsonElement e, string property, out decimal value)
    {
        value = 0;
        if (e.ValueKind != JsonValueKind.Object || !e.TryGetProperty(property, out var v)) return false;
        var text = v.ValueKind switch
        {
            JsonValueKind.String => v.GetString(),
            JsonValueKind.Number => v.GetRawText(),
            _ => null,
        };
        return decimal.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out value);
    }

    public static bool TryGetTime(JsonElement e, string property, out DateTimeOffset time) =>
        DateTimeOffset.TryParse(GetString(e, property), CultureInfo.InvariantCulture, DateTimeStyles.AssumeUniversal, out time);

    public static JsonElement Array(JsonElement e, string property) =>
        e.ValueKind == JsonValueKind.Object && e.TryGetProperty(property, out var v) && v.ValueKind == JsonValueKind.Array ? v : Empty;

    static readonly JsonElement Empty = JsonDocument.Parse("[]").RootElement;
}
