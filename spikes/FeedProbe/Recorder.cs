using System.Text;
using System.Text.Json;

namespace FeedProbe;

/// <summary>
/// Writes a JSON Lines recording: one line per WebSocket message, plus connection events.
/// <code>
/// {"recv":"2026-11-18T20:15:03.123+00:00","ex":"coinbase","raw":{...exchange message verbatim...}}
/// {"recv":"...","ex":"coinbase","event":"disconnected","detail":"..."}
/// </code>
/// Recordings become test fixtures and the input for the replay load generator later.
/// </summary>
sealed class Recorder : IAsyncDisposable
{
    readonly FileStream _file;
    readonly Utf8JsonWriter _writer;
    readonly string _exchange;

    public string FilePath { get; }

    public Recorder(string filePath, string exchange)
    {
        FilePath = Path.GetFullPath(filePath);
        _exchange = exchange;
        Directory.CreateDirectory(Path.GetDirectoryName(FilePath)!);
        _file = new FileStream(FilePath, FileMode.CreateNew, FileAccess.Write, FileShare.Read, bufferSize: 1 << 16);
        _writer = new Utf8JsonWriter(_file);
    }

    /// <summary>Records a message that already parsed as JSON. The raw bytes are kept verbatim
    /// unless they contain line breaks, which would break the one-message-per-line format.</summary>
    public void Message(DateTimeOffset received, ReadOnlySpan<byte> raw, JsonElement parsed)
    {
        Begin(received);
        _writer.WritePropertyName("raw");
        if (raw.IndexOfAny((byte)'\n', (byte)'\r') < 0)
            _writer.WriteRawValue(raw, skipInputValidation: true);
        else
            parsed.WriteTo(_writer);
        End();
    }

    /// <summary>Records a message that was not valid JSON, as a string.</summary>
    public void Unparsed(DateTimeOffset received, ReadOnlySpan<byte> raw)
    {
        Begin(received);
        _writer.WriteString("rawText", Encoding.UTF8.GetString(raw));
        End();
    }

    public void Event(string name, string detail)
    {
        Begin(DateTimeOffset.UtcNow);
        _writer.WriteString("event", name);
        _writer.WriteString("detail", detail);
        End();
    }

    public long BytesWritten => _file.Position;

    void Begin(DateTimeOffset received)
    {
        _writer.Reset();
        _writer.WriteStartObject();
        _writer.WriteString("recv", received);
        _writer.WriteString("ex", _exchange);
    }

    void End()
    {
        _writer.WriteEndObject();
        _writer.Flush();
        _file.WriteByte((byte)'\n');
    }

    public async ValueTask DisposeAsync()
    {
        await _writer.DisposeAsync();
        await _file.FlushAsync();
        await _file.DisposeAsync();
    }
}
