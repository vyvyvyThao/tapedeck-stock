using Confluent.Kafka;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Options;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Dashboard;

/// <summary>
/// Bridges Kafka to browsers: reads new trades and candles and pushes them over SignalR.
/// </summary>
/// <remarks>
/// <para>Uses <b>manual partition assignment</b> instead of a consumer group: every dashboard
/// instance must see <i>all</i> messages (a group would split partitions between instances), and it
/// only wants what happens from now on, so it starts at the end of each partition and never commits.
/// History comes from Postgres instead.</para>
/// </remarks>
public sealed class MarketStreamService(
    IOptions<KafkaOptions> kafka,
    MarketState state,
    IHubContext<MarketHub> hub,
    ILogger<MarketStreamService> logger) : BackgroundService
{
    static readonly string[] StreamedTopics = [Topics.Trades, Topics.Candles];
    static readonly TimeSpan TickerInterval = TimeSpan.FromMilliseconds(500);

    protected override Task ExecuteAsync(CancellationToken stoppingToken) => Task.WhenAll(
        Task.Factory.StartNew(() => ConsumeAsync(stoppingToken), stoppingToken, TaskCreationOptions.LongRunning, TaskScheduler.Default).Unwrap(),
        BroadcastTickersAsync(stoppingToken));

    async Task ConsumeAsync(CancellationToken ct)
    {
        using var consumer = new ConsumerBuilder<string, byte[]>(new ConsumerConfig
        {
            BootstrapServers = kafka.Value.BootstrapServers,
            GroupId = "tapedeck-dashboard", // required by the client; unused with manual assignment
            ClientId = "tapedeck-dashboard",
            EnableAutoCommit = false,
        })
            .SetErrorHandler((_, e) => logger.LogWarning("kafka: {Reason}", e.Reason))
            .Build();

        var partitions = await FindPartitionsAsync(ct);
        consumer.Assign(partitions.Select(p => new TopicPartitionOffset(p, Offset.End)));
        logger.LogInformation("streaming {Count} partitions of {Topics} to browsers", partitions.Count, string.Join(", ", StreamedTopics));

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, byte[]>? result;
                try { result = consumer.Consume(TimeSpan.FromMilliseconds(100)); }
                catch (ConsumeException ex) { logger.LogWarning("kafka: consume failed: {Reason}", ex.Error.Reason); continue; }
                if (result is null) continue;

                if (result.Topic == Topics.Trades && ContractSerializer.DeserializeTrade(result.Message.Value) is { } trade)
                {
                    state.AddTrade(trade);
                    await hub.Clients.Group(MarketHub.Group(trade.Exchange, trade.Symbol)).SendAsync("trade", trade, ct);
                }
                else if (result.Topic == Topics.Candles && ContractSerializer.DeserializeCandle(result.Message.Value) is { } candle)
                {
                    await hub.Clients.Group(MarketHub.Group(candle.Exchange, candle.Symbol)).SendAsync("candle", candle, ct);
                }
            }
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Shutting down.
        }
        finally
        {
            consumer.Close();
        }
    }

    /// <summary>Asks Kafka how many partitions each topic has, waiting until the topics exist.</summary>
    async Task<List<TopicPartition>> FindPartitionsAsync(CancellationToken ct)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = kafka.Value.BootstrapServers }).Build();
        while (true)
        {
            try
            {
                var metadata = admin.GetMetadata(TimeSpan.FromSeconds(10));
                var found = metadata.Topics
                    .Where(t => StreamedTopics.Contains(t.Topic) && t.Error.Code == ErrorCode.NoError)
                    .SelectMany(t => t.Partitions.Select(p => new TopicPartition(t.Topic, p.PartitionId)))
                    .ToList();
                if (found.Select(p => p.Topic).Distinct().Count() == StreamedTopics.Length) return found;
                logger.LogWarning("waiting for topics {Topics} to exist (run: docker compose up -d)", string.Join(", ", StreamedTopics));
            }
            catch (KafkaException ex)
            {
                logger.LogWarning("kafka: cannot read topic metadata ({Reason}); retrying", ex.Error.Reason);
            }
            await Task.Delay(TimeSpan.FromSeconds(5), ct);
        }
    }

    async Task BroadcastTickersAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(TickerInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                var tickers = state.Tickers();
                if (tickers.Count > 0) await hub.Clients.All.SendAsync("tickers", tickers, ct);
            }
        }
        catch (OperationCanceledException)
        {
            // Shutting down.
        }
    }
}
