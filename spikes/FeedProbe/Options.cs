using System.Text.RegularExpressions;

namespace FeedProbe;

/// <summary>Command-line options. Symbols are always in canonical BASE-QUOTE form (e.g. BTC-USD);
/// each exchange adapter converts them to its own naming.</summary>
sealed record Options(
    string Exchange,
    string Channel,
    IReadOnlyList<string> Symbols,
    int Depth,
    TimeSpan? Duration,
    string OutDir,
    bool Record)
{
    public const string Usage = """
        FeedProbe - record a raw exchange WebSocket feed and measure its message rate.

        Usage:
          dotnet run -- --exchange <coinbase|kraken> [options]

        Options:
          --exchange <name>   coinbase | kraken                        (required)
          --channel <name>    trades | book                            (default: trades)
          --symbols <list>    comma-separated, BASE-QUOTE form          (default: BTC-USD,ETH-USD,SOL-USD)
          --depth <n>         Kraken book depth: 10|25|100|500|1000     (default: 10)
          --minutes <n>       stop after n minutes; 0 = until Ctrl+C    (default: 15)
          --out <dir>         directory for recordings                  (default: recordings)
          --no-record         measure only; don't write a recording
          --help              show this help

        Examples:
          dotnet run -- --exchange coinbase --minutes 1
          dotnet run -- --exchange kraken --channel book --depth 100 --minutes 20
        """;

    static readonly string[] Exchanges = ["coinbase", "kraken"];
    static readonly string[] Channels = ["trades", "book"];
    static readonly int[] KrakenDepths = [10, 25, 100, 500, 1000];
    static readonly Regex SymbolPattern = new("^[A-Z0-9]+-[A-Z0-9]+$", RegexOptions.Compiled);

    public static Options? Parse(string[] args, out string? error)
    {
        error = null;
        string? exchange = null;
        var channel = "trades";
        string[] symbols = ["BTC-USD", "ETH-USD", "SOL-USD"];
        var depth = 10;
        double minutes = 15;
        var outDir = "recordings";
        var record = true;

        try
        {
            for (var i = 0; i < args.Length; i++)
            {
                var flag = args[i];
                string Value() => i + 1 < args.Length ? args[++i] : throw new ArgumentException($"missing value for {flag}");

                switch (flag)
                {
                    case "--exchange": exchange = Value().ToLowerInvariant(); break;
                    case "--channel": channel = Value().ToLowerInvariant(); break;
                    case "--symbols":
                        symbols = Value().Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
                                         .Select(s => s.ToUpperInvariant()).ToArray();
                        break;
                    case "--depth": depth = int.Parse(Value()); break;
                    case "--minutes": minutes = double.Parse(Value(), System.Globalization.CultureInfo.InvariantCulture); break;
                    case "--out": outDir = Value(); break;
                    case "--no-record": record = false; break;
                    default: throw new ArgumentException($"unknown option {flag}");
                }
            }
        }
        catch (Exception ex) when (ex is ArgumentException or FormatException or OverflowException)
        {
            error = ex.Message;
            return null;
        }

        if (exchange is null) error = "--exchange is required";
        else if (!Exchanges.Contains(exchange)) error = $"unknown exchange '{exchange}' (expected: {string.Join(", ", Exchanges)})";
        else if (!Channels.Contains(channel)) error = $"unknown channel '{channel}' (expected: {string.Join(", ", Channels)})";
        else if (symbols.Length == 0) error = "--symbols needs at least one symbol";
        else if (symbols.FirstOrDefault(s => !SymbolPattern.IsMatch(s)) is { } bad) error = $"symbol '{bad}' is not in BASE-QUOTE form (e.g. BTC-USD)";
        else if (!KrakenDepths.Contains(depth)) error = $"--depth must be one of {string.Join(", ", KrakenDepths)}";
        else if (minutes < 0) error = "--minutes must be >= 0";

        if (error is not null) return null;

        return new Options(exchange!, channel, symbols, depth,
            minutes == 0 ? null : TimeSpan.FromMinutes(minutes), outDir, record);
    }
}
