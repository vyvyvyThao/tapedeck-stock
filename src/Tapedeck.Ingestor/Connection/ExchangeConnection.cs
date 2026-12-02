using System.Buffers;
using System.Net.WebSockets;
using System.Text;

namespace Tapedeck.Ingestor.Connection;

/// <summary>
/// Keeps one WebSocket connection to an exchange alive: connect, subscribe, receive, and on any
/// failure reconnect with exponential backoff (1s, 2s, 4s … 30s). A feed that is silent for
/// 30 seconds counts as dead. Exchange-agnostic: it only moves bytes. Grown from the M0 FeedProbe.
/// </summary>
public sealed class ExchangeConnection(
    string exchange,
    Uri endpoint,
    Func<IEnumerable<string>> subscribeMessages,
    ILogger logger)
{
    static readonly TimeSpan IdleTimeout = TimeSpan.FromSeconds(30);
    static readonly TimeSpan InitialBackoff = TimeSpan.FromSeconds(1);
    static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(30);
    const int ReceiveChunkBytes = 16 * 1024;

    CancellationTokenSource? _receive;
    string? _reconnectReason;

    /// <summary>Drops the current connection and connects again, e.g. to get a fresh order-book
    /// snapshot after a sequence gap or checksum mismatch. Safe to call from inside onMessage.</summary>
    public void RequestReconnect(string reason)
    {
        _reconnectReason ??= reason;
        _receive?.Cancel();
    }

    /// <param name="onConnected">Called after each successful (re)connect, before any message.
    /// Per-connection state such as sequence tracking must be reset here.</param>
    /// <param name="onMessage">Called with each complete message and the local time it arrived.
    /// The bytes are only valid during the call.</param>
    public async Task RunAsync(
        Action onConnected,
        Action<ReadOnlyMemory<byte>, DateTimeOffset> onMessage,
        CancellationToken ct)
    {
        var backoff = InitialBackoff;

        while (!ct.IsCancellationRequested)
        {
            string reason;
            _reconnectReason = null;
            using (var ws = new ClientWebSocket())
            {
                ws.Options.KeepAliveInterval = TimeSpan.FromSeconds(20);
                try
                {
                    await ws.ConnectAsync(endpoint, ct);
                    logger.LogInformation("{Exchange}: connected to {Endpoint}", exchange, endpoint);
                    onConnected();

                    foreach (var message in subscribeMessages())
                    {
                        await ws.SendAsync(Encoding.UTF8.GetBytes(message), WebSocketMessageType.Text, endOfMessage: true, ct);
                        logger.LogInformation("{Exchange}: sent {Message}", exchange, message);
                    }

                    backoff = InitialBackoff;
                    reason = await ReceiveLoopAsync(ws, onMessage, ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    await CloseQuietlyAsync(ws);
                    logger.LogInformation("{Exchange}: connection closed (shutting down)", exchange);
                    return;
                }
                catch (OperationCanceledException)
                {
                    reason = _reconnectReason is { } requested ? $"resync: {requested}" : $"no data for {IdleTimeout.TotalSeconds:0}s";
                }
                catch (Exception ex) when (ex is WebSocketException or IOException or HttpRequestException)
                {
                    reason = $"{ex.GetType().Name}: {ex.Message}";
                }
            }

            logger.LogWarning("{Exchange}: disconnected ({Reason}); reconnecting in {Seconds:0}s",
                exchange, reason, backoff.TotalSeconds);

            try { await Task.Delay(backoff, ct); }
            catch (OperationCanceledException) { return; }
            backoff = TimeSpan.FromSeconds(Math.Min(backoff.TotalSeconds * 2, MaxBackoff.TotalSeconds));
        }
    }

    /// <summary>Receives complete messages until the server closes the connection.
    /// Throws OperationCanceledException on shutdown or when the feed goes silent.</summary>
    async Task<string> ReceiveLoopAsync(
        ClientWebSocket ws, Action<ReadOnlyMemory<byte>, DateTimeOffset> onMessage, CancellationToken ct)
    {
        using var idle = CancellationTokenSource.CreateLinkedTokenSource(ct);
        _receive = idle;
        var buffer = new ArrayBufferWriter<byte>(64 * 1024);

        while (true)
        {
            // One WebSocket message can arrive in several chunks; collect them all first.
            buffer.ResetWrittenCount();
            ValueWebSocketReceiveResult result;
            do
            {
                idle.CancelAfter(IdleTimeout); // re-arm the silence timer on every read
                result = await ws.ReceiveAsync(buffer.GetMemory(ReceiveChunkBytes), idle.Token);
                buffer.Advance(result.Count);
            }
            while (!result.EndOfMessage && result.MessageType != WebSocketMessageType.Close);

            if (result.MessageType == WebSocketMessageType.Close)
                return $"server closed the connection: {ws.CloseStatus} {ws.CloseStatusDescription}".TrimEnd();

            onMessage(buffer.WrittenMemory, DateTimeOffset.UtcNow);
        }
    }

    static async Task CloseQuietlyAsync(ClientWebSocket ws)
    {
        if (ws.State != WebSocketState.Open) return;
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "ingestor stopping", timeout.Token);
        }
        catch (Exception ex) when (ex is WebSocketException or OperationCanceledException or IOException)
        {
            // Best effort only; we are shutting down anyway.
        }
    }
}
