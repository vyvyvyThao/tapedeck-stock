namespace Tapedeck.Contracts;

/// <summary>
/// Top of book for one exchange and symbol: the best bid and best ask. Published to
/// <see cref="Topics.Quotes"/> by the Books service whenever they change (at most every 100 ms).
/// </summary>
public sealed record QuoteEvent
{
    public required string Exchange { get; init; }
    public required string Symbol { get; init; }
    public required decimal BidPrice { get; init; }
    public required decimal BidSize { get; init; }
    public required decimal AskPrice { get; init; }
    public required decimal AskSize { get; init; }

    /// <summary>Exchange time of the book change that produced this quote.</summary>
    public required DateTimeOffset EventTime { get; init; }

    /// <summary>Midpoint between best bid and best ask: the usual "fair price" of a book.</summary>
    public decimal Mid => (BidPrice + AskPrice) / 2;

    /// <summary>Spread in basis points of the mid (1 bp = 0.01%).</summary>
    public decimal SpreadBps => Mid == 0 ? 0 : Math.Round((AskPrice - BidPrice) / Mid * 10_000m, 2);
}

/// <summary>
/// The top levels of one book, for display. Published to <see cref="Topics.Depth"/> (a compacted
/// topic keyed by "exchange:symbol", so Kafka keeps the latest one per book) at most 4 times a second.
/// </summary>
public sealed record DepthEvent
{
    public required string Exchange { get; init; }
    public required string Symbol { get; init; }

    /// <summary>False while the Books service has detected a problem and waits for a fresh snapshot.</summary>
    public required bool InSync { get; init; }

    /// <summary>Highest first.</summary>
    public required IReadOnlyList<BookLevel> Bids { get; init; }

    /// <summary>Lowest first.</summary>
    public required IReadOnlyList<BookLevel> Asks { get; init; }

    public required DateTimeOffset EventTime { get; init; }
}
