using Npgsql;
using Tapedeck.Contracts;

namespace Tapedeck.Dashboard;

/// <summary>Reads candle history from Postgres (written by the Candles service).</summary>
public sealed class CandleQueries(NpgsqlDataSource db)
{
    /// <summary>The newest <paramref name="limit"/> candles, returned oldest first (chart order).</summary>
    public async Task<IReadOnlyList<CandleEvent>> LatestAsync(string exchange, string symbol, string interval, int limit, CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("""
            SELECT open_time, close_time, open, high, low, close, volume, buy_volume, trade_count, is_final
            FROM candles
            WHERE exchange = @exchange AND symbol = @symbol AND interval = @interval
            ORDER BY open_time DESC
            LIMIT @limit
            """);
        cmd.Parameters.AddWithValue("exchange", exchange);
        cmd.Parameters.AddWithValue("symbol", symbol);
        cmd.Parameters.AddWithValue("interval", interval);
        cmd.Parameters.AddWithValue("limit", limit);

        var candles = new List<CandleEvent>(limit);
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
        {
            candles.Add(new CandleEvent
            {
                Exchange = exchange,
                Symbol = symbol,
                Interval = interval,
                OpenTime = new DateTimeOffset(reader.GetDateTime(0), TimeSpan.Zero),
                CloseTime = new DateTimeOffset(reader.GetDateTime(1), TimeSpan.Zero),
                Open = reader.GetDecimal(2),
                High = reader.GetDecimal(3),
                Low = reader.GetDecimal(4),
                Close = reader.GetDecimal(5),
                Volume = reader.GetDecimal(6),
                BuyVolume = reader.GetDecimal(7),
                TradeCount = reader.GetInt32(8),
                IsFinal = reader.GetBoolean(9),
            });
        }

        candles.Reverse();
        return candles;
    }

    /// <summary>Symbols with candles in the last day, so the dashboard lists them even before a live trade arrives.</summary>
    public async Task<IReadOnlyList<(string Exchange, string Symbol)>> RecentStreamsAsync(CancellationToken ct)
    {
        await using var cmd = db.CreateCommand("""
            SELECT DISTINCT exchange, symbol FROM candles
            WHERE interval = '1h' AND open_time > now() - interval '1 day'
            ORDER BY exchange, symbol
            """);
        var streams = new List<(string, string)>();
        await using var reader = await cmd.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct)) streams.Add((reader.GetString(0), reader.GetString(1)));
        return streams;
    }
}
