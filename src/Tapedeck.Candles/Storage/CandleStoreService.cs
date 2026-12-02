using Confluent.Kafka;
using Microsoft.Extensions.Options;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Candles.Storage;

/// <summary>
/// Reads <see cref="Topics.Candles"/> and saves candles to Postgres, so history survives restarts
/// and the dashboard can load past candles.
/// </summary>
/// <remarks>
/// <para>Its own consumer group, independent of the aggregator: if the database is slow or down,
/// candles keep flowing to the dashboard and this consumer simply falls behind (lag), then catches up.</para>
/// <para><b>Write, then commit.</b> Offsets are committed only after the batch is in the database.
/// A crash in between means the batch is read and written again, which the idempotent upsert makes
/// harmless. At-least-once delivery plus idempotent writes gives the same result as exactly-once.</para>
/// </remarks>
public sealed class CandleStoreService(
    IOptions<KafkaOptions> kafka,
    CandleWriter writer,
    CandlesStats stats,
    ILogger<CandleStoreService> logger) : BackgroundService
{
    const int MaxBatch = 1_000;
    static readonly TimeSpan MaxWait = TimeSpan.FromMilliseconds(250);

    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        Task.Factory.StartNew(() => RunAsync(stoppingToken), stoppingToken, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap();

    async Task RunAsync(CancellationToken ct)
    {
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = kafka.Value.BootstrapServers,
            GroupId = "tapedeck-candle-store",
            ClientId = "tapedeck-candle-store",
            EnableAutoCommit = false,                   // we commit ourselves, after writing
            AutoOffsetReset = AutoOffsetReset.Earliest, // first start: store everything still in Kafka
        })
            .SetErrorHandler((_, e) => logger.LogWarning("kafka: {Reason}", e.Reason))
            .Build();

        consumer.Subscribe(Topics.Candles);
        logger.LogInformation("storing {Topic} in Postgres", Topics.Candles);

        // Latest version of each window in this batch; repeats collapse into one row.
        var batch = new Dictionary<string, CandleEvent>(StringComparer.Ordinal);
        var consumed = 0;

        try
        {
            while (!ct.IsCancellationRequested)
            {
                var deadline = DateTime.UtcNow + MaxWait;
                while (consumed < MaxBatch && DateTime.UtcNow < deadline && !ct.IsCancellationRequested)
                {
                    ConsumeResult<string, byte[]>? result;
                    try { result = consumer.Consume(TimeSpan.FromMilliseconds(50)); }
                    catch (ConsumeException ex) { logger.LogWarning("kafka: consume failed: {Reason}", ex.Error.Reason); continue; }
                    if (result is null) continue;

                    consumed++;
                    if (ContractSerializer.DeserializeCandle(result.Message.Value) is not { } candle)
                    {
                        stats.OnUnreadable();
                        continue;
                    }

                    if (!batch.TryGetValue(candle.Key, out var existing) || candle.Supersedes(existing))
                        batch[candle.Key] = candle;
                }

                if (consumed == 0) continue;

                await WriteWithRetryAsync(batch.Values, ct);
                batch.Clear();
                consumed = 0;

                // Everything consumed so far is safely stored. A failed commit is not fatal (seen
                // after the machine slept: "Unknown broker error"): the batch is just re-read and
                // re-written later, which the idempotent upsert makes harmless.
                try { consumer.Commit(); }
                catch (KafkaException ex) { logger.LogWarning("kafka: commit failed ({Reason}); will retry with the next batch", ex.Error.Reason); }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Shutting down. Uncommitted candles are re-read next start; the upsert makes that harmless.
        }
        finally
        {
            consumer.Close();
        }
    }

    /// <summary>Keeps retrying while the database is unavailable. Not committing in the meantime
    /// means nothing is lost: Kafka holds the candles until they are written.</summary>
    async Task WriteWithRetryAsync(IReadOnlyCollection<CandleEvent> candles, CancellationToken ct)
    {
        var delay = TimeSpan.FromSeconds(1);
        while (true)
        {
            try
            {
                var rows = await writer.UpsertAsync(candles, ct);
                stats.OnStored(rows);
                return;
            }
            catch (Exception ex) when (ex is Npgsql.NpgsqlException or TimeoutException)
            {
                logger.LogError("postgres: write of {Count} candles failed ({Message}); retrying in {Seconds}s",
                    candles.Count, ex.Message, delay.TotalSeconds);
                await Task.Delay(delay, ct);
                delay = TimeSpan.FromSeconds(Math.Min(delay.TotalSeconds * 2, 30));
            }
        }
    }
}
