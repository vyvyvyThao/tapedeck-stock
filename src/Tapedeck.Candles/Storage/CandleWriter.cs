using Npgsql;
using NpgsqlTypes;
using Tapedeck.Contracts;

namespace Tapedeck.Candles.Storage;

/// <summary>Writes candles to the <c>candles</c> table (see infra/postgres/init.sql).</summary>
public sealed class CandleWriter(NpgsqlDataSource db)
{
    // One statement for the whole batch: each column arrives as an array and unnest() turns the
    // arrays back into rows. The WHERE clause is CandleEvent.Supersedes in SQL: an update only
    // replaces a row if it has more trades, or the same trades and is final. Replaying the same
    // candle twice therefore changes nothing (idempotent), which makes at-least-once delivery safe.
    const string Upsert = """
        INSERT INTO candles (exchange, symbol, interval, open_time, close_time,
                             open, high, low, close, volume, buy_volume, trade_count, is_final)
        SELECT * FROM unnest(@exchange, @symbol, @interval, @open_time, @close_time,
                             @open, @high, @low, @close, @volume, @buy_volume, @trade_count, @is_final)
        ON CONFLICT (exchange, symbol, interval, open_time) DO UPDATE SET
            close_time = EXCLUDED.close_time, open = EXCLUDED.open, high = EXCLUDED.high,
            low = EXCLUDED.low, close = EXCLUDED.close, volume = EXCLUDED.volume,
            buy_volume = EXCLUDED.buy_volume, trade_count = EXCLUDED.trade_count,
            is_final = EXCLUDED.is_final, updated_at = now()
        WHERE EXCLUDED.trade_count > candles.trade_count
           OR (EXCLUDED.trade_count = candles.trade_count AND EXCLUDED.is_final AND NOT candles.is_final)
        """;

    /// <summary>Upserts a batch. The batch must not contain the same window twice (Postgres refuses
    /// to update one row twice in one statement); <see cref="CandleStoreService"/> collapses repeats first.</summary>
    public async Task<int> UpsertAsync(IReadOnlyCollection<CandleEvent> candles, CancellationToken ct)
    {
        if (candles.Count == 0) return 0;

        await using var cmd = db.CreateCommand(Upsert);
        Add(cmd, "exchange", NpgsqlDbType.Text, candles.Select(c => c.Exchange));
        Add(cmd, "symbol", NpgsqlDbType.Text, candles.Select(c => c.Symbol));
        Add(cmd, "interval", NpgsqlDbType.Text, candles.Select(c => c.Interval));
        Add(cmd, "open_time", NpgsqlDbType.TimestampTz, candles.Select(c => c.OpenTime.UtcDateTime));
        Add(cmd, "close_time", NpgsqlDbType.TimestampTz, candles.Select(c => c.CloseTime.UtcDateTime));
        Add(cmd, "open", NpgsqlDbType.Numeric, candles.Select(c => c.Open));
        Add(cmd, "high", NpgsqlDbType.Numeric, candles.Select(c => c.High));
        Add(cmd, "low", NpgsqlDbType.Numeric, candles.Select(c => c.Low));
        Add(cmd, "close", NpgsqlDbType.Numeric, candles.Select(c => c.Close));
        Add(cmd, "volume", NpgsqlDbType.Numeric, candles.Select(c => c.Volume));
        Add(cmd, "buy_volume", NpgsqlDbType.Numeric, candles.Select(c => c.BuyVolume));
        Add(cmd, "trade_count", NpgsqlDbType.Integer, candles.Select(c => c.TradeCount));
        Add(cmd, "is_final", NpgsqlDbType.Boolean, candles.Select(c => c.IsFinal));

        return await cmd.ExecuteNonQueryAsync(ct); // rows actually inserted or changed
    }

    static void Add<T>(NpgsqlCommand cmd, string name, NpgsqlDbType type, IEnumerable<T> values) =>
        cmd.Parameters.Add(new NpgsqlParameter(name, NpgsqlDbType.Array | type) { Value = values.ToArray() });
}
