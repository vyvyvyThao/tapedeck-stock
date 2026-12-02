using System.Globalization;
using System.IO.Hashing;
using System.Text;

namespace Tapedeck.Contracts;

/// <summary>
/// Tapedeck's own order-book checksum, independent of any exchange: CRC32 over the top 10 asks
/// (lowest first) then the top 10 bids (highest first), each written as "price:size;" with
/// trailing zeros removed. Producer and consumer compute it the same way; a mismatch means the
/// consumer's book differs from the producer's.
/// </summary>
public static class BookChecksum
{
    public const int Levels = 10;

    /// <param name="asks">Lowest price first.</param>
    /// <param name="bids">Highest price first.</param>
    public static uint Compute(IEnumerable<BookLevel> asks, IEnumerable<BookLevel> bids)
    {
        var text = new StringBuilder(800);
        foreach (var level in asks.Take(Levels)) Append(text, level);
        text.Append('|');
        foreach (var level in bids.Take(Levels)) Append(text, level);
        return Crc32.HashToUInt32(Encoding.ASCII.GetBytes(text.ToString()));
    }

    static void Append(StringBuilder text, BookLevel level) =>
        text.Append(Canonical(level.Price)).Append(':').Append(Canonical(level.Size)).Append(';');

    /// <summary>1.50 and 1.5 are the same number but different text; strip trailing zeros so
    /// both sides always write the same text, whatever scale the JSON carried.</summary>
    static string Canonical(decimal value) => (value / 1.0000000000000000000000000000m).ToString(CultureInfo.InvariantCulture);
}
