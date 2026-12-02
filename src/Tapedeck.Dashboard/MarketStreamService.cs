using Confluent.Kafka;
using Microsoft.AspNetCore.SignalR;
using Microsoft.Extensions.Options;
using Tapedeck.Contracts;
using Tapedeck.Streaming;

namespace Tapedeck.Dashboard;

/// <summary>
/// Bridges Kafka to browsers: reads trades, candles, quotes, depth and alerts and pushes them over
/// SignalR. Per-symbol data goes to that symbol's group; tickers and alerts go to everyone.
/// </summary>
/// <remarks>
/// <para>Uses <b>manual partition assignment</b> instead of a consumer group: every dashboard
/// instance must see <i>all</i> messages (a group would split partitions between instances), and it
/// never commits. Where each topic starts:</para>
/// <list type="bullet">
/// <item>trades, candles, quotes: the newest message (history comes from Postgres and memory);</item>
/// <item>depth: the beginning. The topic is compacted, so this is just the latest book per symbol;</item>
/// <item>alerts: one hour back, to fill the alerts panel.</item>
/// </list>
/// </remarks>
public sealed class MarketStreamService(
    IOptions<KafkaOptions> kafka,
    MarketState state,
    IHubContext<MarketHub> hub,
    ILogger<MarketStreamService> logger) : BackgroundService
{
    static readonly string[] StreamedTopics = [Topics.Trades, Topics.Candles, Topics.Quotes, Topics.Depth, Topics.Alerts];
    static readonly TimeSpan TickerInterval = TimeSpan.FromMilliseconds(500);
    static readonly TimeSpan AlertHistory = TimeSpan.FromHours(1);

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

        consumer.Assign(await StartPositionsAsync(consumer, ct));
        logger.LogInformation("streaming {Topics} to browsers", string.Join(", ", StreamedTopics));

        try
        {
            while (!ct.IsCancellationRequested)
            {
                ConsumeResult<string, byte[]>? result;
                try { result = consumer.Consume(TimeSpan.FromMilliseconds(100)); }
                catch (ConsumeException ex) { logger.LogWarning("kafka: consume failed: {Reason}", ex.Error.Reason); continue; }
                if (result is not null) await ForwardAsync(result, ct);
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

    async Task ForwardAsync(ConsumeResult<string, byte[]> result, CancellationToken ct)
    {
        var value = result.Message.Value;
        switch (result.Topic)
        {
            case Topics.Trades when ContractSerializer.DeserializeTrade(value) is { } trade:
                state.AddTrade(trade);
                await hub.Clients.Group(MarketHub.Group(trade.Exchange, trade.Symbol)).SendAsync("trade", trade, ct);
                break;
            case Topics.Candles when ContractSerializer.DeserializeCandle(value) is { } candle:
                await hub.Clients.Group(MarketHub.Group(candle.Exchange, candle.Symbol)).SendAsync("candle", candle, ct);
                break;
            case Topics.Quotes when ContractSerializer.DeserializeQuote(value) is { } quote:
                state.SetQuote(quote); // reaches browsers through the ticker broadcast
                break;
            case Topics.Depth when ContractSerializer.DeserializeDepth(value) is { } depth:
                state.SetDepth(depth);
                await hub.Clients.Group(MarketHub.Group(depth.Exchange, depth.Symbol)).SendAsync("depth", depth, ct);
                break;
            case Topics.Alerts when ContractSerializer.DeserializeAlert(value) is { } alert:
                if (state.AddAlert(alert)) await hub.Clients.All.SendAsync("alert", alert, ct);
                break;
        }
    }

    /// <summary>Finds every partition and where to start reading it, waiting until the topics exist.</summary>
    async Task<List<TopicPartitionOffset>> StartPositionsAsync(IConsumer<string, byte[]> consumer, CancellationToken ct)
    {
        while (true)
        {
            try
            {
                var partitions = KafkaClients.Partitions(kafka.Value, StreamedTopics);
                var alerts = KafkaClients.OffsetsFrom(consumer, partitions.Where(p => p.Topic == Topics.Alerts), DateTimeOffset.UtcNow - AlertHistory);
                var others = partitions.Where(p => p.Topic != Topics.Alerts)
                    .Select(p => new TopicPartitionOffset(p, p.Topic == Topics.Depth ? Offset.Beginning : Offset.End));
                return [.. alerts, .. others];
            }
            catch (KafkaException ex)
            {
                logger.LogWarning("kafka: cannot read topic metadata ({Reason}); retrying in 5s", ex.Error.Reason);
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
