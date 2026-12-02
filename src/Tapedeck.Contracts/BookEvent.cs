using System.Text.Json.Serialization;

namespace Tapedeck.Contracts;

/// <summary>One price level: total size resting at a price. Size 0 in a delta means "level removed".</summary>
public readonly record struct BookLevel(decimal Price, decimal Size);

public enum BookEventKind
{
    /// <summary>The complete view: replace everything you have with these levels.</summary>
    [JsonStringEnumMemberName("snapshot")] Snapshot,
    /// <summary>Only the levels that changed since the previous event.</summary>
    [JsonStringEnumMemberName("delta")] Delta,
}

/// <summary>
/// A change to the top <see cref="Depth"/> levels of one exchange's order book for one symbol.
/// Published to <see cref="Topics.Book"/> by the Ingestor, keyed by symbol.
/// </summary>
/// <remarks>
/// <para>The Ingestor keeps the exchange's full book, verifies it with the exchange's own integrity
/// checks, and publishes only changes to the top <see cref="Depth"/> levels (a depth-limited view).</para>
/// <para><b>Rebuilding</b>: take a snapshot, then apply deltas whose <see cref="Sequence"/> is exactly
/// one higher than the previous event's. Any other sequence means an event was missed: discard the
/// book and wait for the next snapshot. Snapshots ("keyframes") are re-sent every few seconds, so a
/// reader that falls out of sync, or starts late, recovers on its own.</para>
/// <para><b>Checking</b>: after applying an event, <see cref="BookChecksum"/> of your top 10 levels
/// must equal <see cref="Checksum"/>.</para>
/// </remarks>
public sealed record BookEvent
{
    public required string Exchange { get; init; }
    public required string Symbol { get; init; }
    public required BookEventKind Kind { get; init; }

    /// <summary>Per exchange+symbol counter set by the Ingestor; +1 for every event, snapshots included.</summary>
    public required long Sequence { get; init; }

    /// <summary>Number of levels per side in the view.</summary>
    public required int Depth { get; init; }

    /// <summary>Best (highest) first for snapshots. Deltas list changed levels in any order.</summary>
    public required IReadOnlyList<BookLevel> Bids { get; init; }

    /// <summary>Best (lowest) first for snapshots. Deltas list changed levels in any order.</summary>
    public required IReadOnlyList<BookLevel> Asks { get; init; }

    /// <summary>Exchange time of the change.</summary>
    public required DateTimeOffset EventTime { get; init; }

    public required DateTimeOffset IngestTime { get; init; }

    /// <summary>CRC32 of the top 10 levels after this event, see <see cref="BookChecksum"/>.</summary>
    public required uint Checksum { get; init; }
}
