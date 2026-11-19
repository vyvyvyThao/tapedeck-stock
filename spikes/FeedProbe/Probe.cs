using System.Buffers;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;

namespace FeedProbe;

/// <summary>Connects to one exchange feed, subscribes, and receives until cancelled.
/// Reconnects with exponential backoff when the connection drops or goes silent.</summary>
sealed class Probe(IExchangeFeed feed, Options options, Stats stats, Recorder? recorder)
{
    static readonly TimeSpan IdleTimeout = TimeSpan.FromSeconds(30);
    static readonly TimeSpan InitialBackoff = TimeSpan.FromSeconds(1);
    static readonly TimeSpan MaxBackoff = TimeSpan.FromSeconds(30);
    const int ReceiveChunkBytes = 16 * 1024;
    const int MaxPrintedChars = 400;

    public async Task RunAsync(CancellationToken ct)
    {
        var backoff = InitialBackoff;
        var firstAttempt = true;

        while (!ct.IsCancellationRequested)
        {
            if (!firstAttempt) stats.OnReconnect();
            firstAttempt = false;

            string reason;
            using (var ws = new ClientWebSocket())
            {
                ws.Options.KeepAliveInterval = TimeSpan.FromSeconds(20);
                try
                {
                    await ws.ConnectAsync(feed.Endpoint, ct);
                    Log($"connected to {feed.Endpoint}");
                    recorder?.Event("connected", feed.Endpoint.ToString());

                    foreach (var message in feed.SubscribeMessages(options))
                    {
                        await ws.SendAsync(Encoding.UTF8.GetBytes(message), WebSocketMessageType.Text, endOfMessage: true, ct);
                        Log($"sent {message}");
                    }

                    backoff = InitialBackoff;
                    reason = await ReceiveLoopAsync(ws, ct);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    await CloseQuietlyAsync(ws);
                    recorder?.Event("stopped", "Ctrl+C or --minutes elapsed");
                    return;
                }
                catch (OperationCanceledException)
                {
                    reason = $"no data for {IdleTimeout.TotalSeconds:0}s";
                }
                catch (Exception ex)
                {
                    reason = $"{ex.GetType().Name}: {ex.Message}";
                }
            }

            Log($"disconnected ({reason}); reconnecting in {backoff.TotalSeconds:0}s");
            recorder?.Event("disconnected", reason);

            try { await Task.Delay(backoff, ct); }
            catch (OperationCanceledException) { return; }
            backoff = TimeSpan.FromSeconds(Math.Min(backoff.TotalSeconds * 2, MaxBackoff.TotalSeconds));
        }
    }

    /// <summary>Receives complete messages until the server closes the connection.
    /// Throws OperationCanceledException on user stop or when the feed goes silent.</summary>
    async Task<string> ReceiveLoopAsync(ClientWebSocket ws, CancellationToken ct)
    {
        using var idle = CancellationTokenSource.CreateLinkedTokenSource(ct);
        var buffer = new ArrayBufferWriter<byte>(64 * 1024);

        while (true)
        {
            buffer.ResetWrittenCount();
            ValueWebSocketReceiveResult result;
            do
            {
                idle.CancelAfter(IdleTimeout); // re-arms the silence timer on every read
                result = await ws.ReceiveAsync(buffer.GetMemory(ReceiveChunkBytes), idle.Token);
                buffer.Advance(result.Count);
            }
            while (!result.EndOfMessage && result.MessageType != WebSocketMessageType.Close);

            if (result.MessageType == WebSocketMessageType.Close)
                return $"server closed the connection: {ws.CloseStatus} {ws.CloseStatusDescription}".TrimEnd();

            Handle(buffer.WrittenMemory);
        }
    }

    void Handle(ReadOnlyMemory<byte> raw)
    {
        var received = DateTimeOffset.UtcNow;
        try
        {
            using var doc = JsonDocument.Parse(raw);
            var root = doc.RootElement;
            var label = feed.Classify(root);

            stats.OnMessage(raw.Length, feed.CountItems(root), label, isSnapshot: label.EndsWith(":snapshot"));
            recorder?.Message(received, raw.Span, root);

            if (feed.IsNoteworthy(label)) Log($"{label}: {Truncate(raw.Span)}");
        }
        catch (JsonException)
        {
            stats.OnMessage(raw.Length, 0, "unparsed", isSnapshot: false);
            recorder?.Unparsed(received, raw.Span);
            Log($"unparsed message: {Truncate(raw.Span)}");
        }
    }

    static async Task CloseQuietlyAsync(ClientWebSocket ws)
    {
        if (ws.State != WebSocketState.Open) return;
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await ws.CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "probe stopped", timeout.Token);
        }
        catch
        {
            // Best effort only; we are shutting down anyway.
        }
    }

    static string Truncate(ReadOnlySpan<byte> raw)
    {
        var text = Encoding.UTF8.GetString(raw);
        return text.Length <= MaxPrintedChars ? text : text[..MaxPrintedChars] + $"... ({text.Length} chars)";
    }

    static void Log(string message) => Console.WriteLine($"{DateTime.Now:HH:mm:ss} {message}");
}
