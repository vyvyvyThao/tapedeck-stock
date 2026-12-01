namespace Tapedeck.Ingestor.Pipeline;

/// <summary>
/// Watches an exchange's per-connection message counter. Each message should carry the previous
/// number + 1; anything else means messages were lost or reordered on the way.
/// </summary>
/// <remarks>A lost trades message cannot be recovered from the WebSocket. M1 detects and reports
/// it; later milestones can backfill the hole from the exchange's REST API.</remarks>
public sealed class SequenceGapDetector
{
    long? _last;

    /// <summary>Call on every new connection: counters restart per connection.</summary>
    public void Reset() => _last = null;

    /// <summary>Records <paramref name="sequence"/> and returns a gap if it was not the expected next number.</summary>
    public SequenceGap? Observe(long sequence)
    {
        SequenceGap? gap = _last is { } last && sequence != last + 1
            ? new SequenceGap(Expected: last + 1, Received: sequence)
            : null;

        // Never move backwards: a late or repeated message must not hide a later gap.
        _last = _last is { } previous ? Math.Max(previous, sequence) : sequence;
        return gap;
    }
}

public readonly record struct SequenceGap(long Expected, long Received)
{
    /// <summary>Messages skipped. Zero or negative means a repeated or out-of-order message instead.</summary>
    public long Missing => Received - Expected;
}
