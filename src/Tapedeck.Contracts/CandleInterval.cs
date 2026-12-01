namespace Tapedeck.Contracts;

/// <summary>The candle intervals the system builds, by name ("1m") and length.</summary>
public static class CandleInterval
{
    public static readonly IReadOnlyList<(string Name, TimeSpan Length)> All =
    [
        ("1s", TimeSpan.FromSeconds(1)),
        ("1m", TimeSpan.FromMinutes(1)),
        ("5m", TimeSpan.FromMinutes(5)),
        ("1h", TimeSpan.FromHours(1)),
    ];

    public static TimeSpan? Length(string name) =>
        All.FirstOrDefault(i => i.Name == name) is { Name: not null } match ? match.Length : null;

    /// <summary>Start of the window containing <paramref name="time"/>: windows are aligned to
    /// whole multiples of the interval since 0001-01-01 UTC, so 1m windows start on :00 seconds.</summary>
    public static DateTimeOffset WindowStart(DateTimeOffset time, TimeSpan length)
    {
        var ticks = time.UtcTicks;
        return new DateTimeOffset(ticks - ticks % length.Ticks, TimeSpan.Zero);
    }
}
