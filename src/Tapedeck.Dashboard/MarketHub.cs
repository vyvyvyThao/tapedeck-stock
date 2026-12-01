using Microsoft.AspNetCore.SignalR;

namespace Tapedeck.Dashboard;

/// <summary>
/// The SignalR endpoint browsers connect to (/hubs/market). SignalR keeps a WebSocket open to each
/// browser so the server can push updates the moment they happen.
/// </summary>
/// <remarks>
/// Messages the server pushes:
/// <list type="bullet">
/// <item><c>trade</c> and <c>candle</c>: only to browsers subscribed to that symbol (a SignalR group);</item>
/// <item><c>tickers</c>: latest price of every symbol, to everyone, twice a second.</item>
/// </list>
/// </remarks>
public sealed class MarketHub : Hub
{
    public static string Group(string exchange, string symbol) => $"stream:{MarketState.StreamKey(exchange, symbol)}";

    /// <summary>Called by the browser when the user picks a symbol.</summary>
    public Task Subscribe(string exchange, string symbol) =>
        Groups.AddToGroupAsync(Context.ConnectionId, Group(exchange, symbol));

    public Task Unsubscribe(string exchange, string symbol) =>
        Groups.RemoveFromGroupAsync(Context.ConnectionId, Group(exchange, symbol));
}
