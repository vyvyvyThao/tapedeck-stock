namespace Tapedeck.Ingestor.Exchanges;

public static class ExchangeAdapters
{
    public static readonly IReadOnlyList<string> Supported = ["coinbase", "kraken"];

    public static IExchangeAdapter Create(string exchange) => exchange.ToLowerInvariant() switch
    {
        "coinbase" => new CoinbaseAdapter(),
        "kraken" => new KrakenAdapter(bookDepth: 100),
        _ => throw new ArgumentOutOfRangeException(nameof(exchange), exchange,
            $"Unsupported exchange. Supported: {string.Join(", ", Supported)}."),
    };
}
