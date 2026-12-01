using System.Text.Json;
using Tapedeck.Contracts;

namespace Tapedeck.Ingestor.Exchanges;

/// <summary>
/// Everything exchange-specific lives behind this interface: where to connect, how to subscribe,
/// and how to turn the exchange's JSON into normalized <see cref="TradeEvent"/>s.
/// The connection, gap detection and publishing code is shared by all exchanges.
/// </summary>
public interface IExchangeAdapter
{
    /// <summary>Lowercase name, used in <see cref="TradeEvent.Exchange"/> and in logs.</summary>
    string Exchange { get; }

    Uri Endpoint { get; }

    /// <summary>Messages to send right after each (re)connect. Symbols are canonical (BTC-USD).</summary>
    IEnumerable<string> SubscribeMessages(IReadOnlyList<string> symbols);

    /// <summary>Reads one WebSocket message. Appends any trades it contains to <paramref name="trades"/>
    /// and reports what kind of message it was.</summary>
    FeedMessage Parse(JsonElement message, DateTimeOffset receivedAt, List<TradeEvent> trades);
}

/// <param name="Kind">What the message was.</param>
/// <param name="Sequence">The exchange's per-connection message counter, if it has one.</param>
/// <param name="Rejected">Trades in the message that could not be parsed and were skipped.</param>
/// <param name="Detail">Error or subscription text worth logging.</param>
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
    Heartbeat,
    SubscriptionAck,
    Error,
    Other,
}
