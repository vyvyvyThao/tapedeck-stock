namespace Tapedeck.Contracts;

/// <summary>Kafka topic names. The version suffix changes only for breaking schema changes,
/// so old and new consumers can run side by side during a migration.</summary>
public static class Topics
{
    /// <summary>Normalized trades from every exchange. Key = <see cref="TradeEvent.Symbol"/>,
    /// so all trades of one symbol land in one partition and stay in order.</summary>
    public const string Trades = "md.trades.v1";

    /// <summary>OHLCV candles built from <see cref="Trades"/>: live updates, finals and corrections.
    /// Key = <see cref="CandleEvent.Symbol"/>.</summary>
    public const string Candles = "md.candles.v1";
}
