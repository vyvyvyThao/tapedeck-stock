namespace Tapedeck.Ingestor.Exchanges;

public static class ExchangeAdapters
{
    /// <summary>Exchanges this ingestor can connect to. Kraken joins in Milestone 4.</summary>
    public static IExchangeAdapter Create(string exchange) => exchange.ToLowerInvariant() switch
    {
        "coinbase" => new CoinbaseAdapter(),
        _ => throw new ArgumentOutOfRangeException(nameof(exchange), exchange, "Unsupported exchange. Supported: coinbase."),
    };
}
