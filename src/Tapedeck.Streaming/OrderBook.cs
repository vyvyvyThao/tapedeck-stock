using Tapedeck.Contracts;

namespace Tapedeck.Streaming;

/// <summary>
/// An order book: total size at each price, bids sorted highest first, asks lowest first.
/// Not thread-safe; each book belongs to one reader.
/// </summary>
public sealed class OrderBook
{
    readonly SortedDictionary<decimal, decimal> _bids = new(Comparer<decimal>.Create((a, b) => b.CompareTo(a)));
    readonly SortedDictionary<decimal, decimal> _asks = new();

    public int BidCount => _bids.Count;
    public int AskCount => _asks.Count;

    public void Clear()
    {
        _bids.Clear();
        _asks.Clear();
    }

    /// <summary>Sets the total size at a price; size 0 removes the level.</summary>
    public void SetBid(decimal price, decimal size) => Set(_bids, price, size);

    /// <summary>Sets the total size at a price; size 0 removes the level.</summary>
    public void SetAsk(decimal price, decimal size) => Set(_asks, price, size);

    public void Apply(IEnumerable<BookLevel> bids, IEnumerable<BookLevel> asks)
    {
        foreach (var l in bids) SetBid(l.Price, l.Size);
        foreach (var l in asks) SetAsk(l.Price, l.Size);
    }

    /// <summary>Keeps only the best <paramref name="depth"/> levels per side. Exchanges that send a
    /// depth-limited book (Kraken) expect the client to drop levels that fall out of range.</summary>
    public void Truncate(int depth)
    {
        Trim(_bids, depth);
        Trim(_asks, depth);
    }

    /// <summary>Best bids, highest first.</summary>
    public BookLevel[] TopBids(int count) => Top(_bids, count);

    /// <summary>Best asks, lowest first.</summary>
    public BookLevel[] TopAsks(int count) => Top(_asks, count);

    public BookLevel? BestBid => _bids.Count == 0 ? null : Top(_bids, 1)[0];
    public BookLevel? BestAsk => _asks.Count == 0 ? null : Top(_asks, 1)[0];

    /// <summary>Tapedeck checksum of the current top 10 levels.</summary>
    public uint Checksum() => BookChecksum.Compute(TopAsks(BookChecksum.Levels), TopBids(BookChecksum.Levels));

    static void Set(SortedDictionary<decimal, decimal> side, decimal price, decimal size)
    {
        if (size == 0) side.Remove(price);
        else side[price] = size;
    }

    static void Trim(SortedDictionary<decimal, decimal> side, int depth)
    {
        if (side.Count <= depth) return;
        var extra = side.Keys.Skip(depth).ToList();
        foreach (var price in extra) side.Remove(price);
    }

    static BookLevel[] Top(SortedDictionary<decimal, decimal> side, int count)
    {
        var result = new BookLevel[Math.Min(count, side.Count)];
        var i = 0;
        foreach (var (price, size) in side)
        {
            if (i == result.Length) break;
            result[i++] = new BookLevel(price, size);
        }
        return result;
    }

    /// <summary>
    /// Levels that differ between two views of one side: changed or new levels with their new
    /// size, and levels that disappeared with size 0. Applying the result to <paramref name="before"/>
    /// gives <paramref name="after"/>.
    /// </summary>
    public static List<BookLevel> Diff(IReadOnlyList<BookLevel> before, IReadOnlyList<BookLevel> after)
    {
        var changes = new List<BookLevel>();
        var old = new Dictionary<decimal, decimal>(before.Count);
        foreach (var l in before) old[l.Price] = l.Size;

        foreach (var l in after)
        {
            if (!old.Remove(l.Price, out var size) || size != l.Size) changes.Add(l);
        }
        foreach (var (price, _) in old) changes.Add(new BookLevel(price, 0));
        return changes;
    }
}
