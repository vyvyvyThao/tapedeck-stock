using System.Text.Json;
using Tapedeck.Contracts;
using Tapedeck.Ingestor.Exchanges;

namespace Tapedeck.Ingestor.Tests;

public class CoinbaseAdapterTests
{
    static readonly DateTimeOffset Received = new(2026, 12, 1, 1, 49, 57, TimeSpan.Zero);
    readonly CoinbaseAdapter _adapter = new();

    static FeedMessage Parse(CoinbaseAdapter adapter, string json, List<TradeEvent> trades)
    {
        using var doc = JsonDocument.Parse(json);
        return adapter.Parse(doc.RootElement, Received, trades, []);
    }

    [Fact]
    public void Trade_update_is_normalized()
    {
        const string json = """
            {"channel":"market_trades","timestamp":"2026-12-01T01:49:57.020915114Z","sequence_num":6,
             "events":[{"type":"update","trades":[{"product_id":"BTC-USD","trade_id":"1152806633",
             "price":"59248.46","size":"0.00000004","time":"2026-12-01T01:49:56.956645Z","side":"BUY"}]}]}
            """;
        var trades = new List<TradeEvent>();

        var message = Parse(_adapter, json, trades);

        Assert.Equal(FeedMessageKind.Trades, message.Kind);
        Assert.Equal(6, message.Sequence);
        var trade = Assert.Single(trades);
        Assert.Equal("coinbase", trade.Exchange);
        Assert.Equal("BTC-USD", trade.Symbol);
        Assert.Equal("1152806633", trade.TradeId);
        Assert.Equal(59248.46m, trade.Price);
        Assert.Equal(0.00000004m, trade.Size); // decimal keeps tiny sizes exact
        Assert.Equal(new DateTimeOffset(2026, 12, 1, 1, 49, 56, TimeSpan.Zero).AddTicks(9566450), trade.EventTime);
        Assert.Equal(Received, trade.IngestTime);
    }

    [Theory]
    [InlineData("BUY", TradeSide.Sell)]  // Coinbase reports the maker side; the aggressor is the opposite
    [InlineData("SELL", TradeSide.Buy)]
    [InlineData("WHATEVER", TradeSide.Unknown)]
    public void Side_is_converted_from_maker_to_aggressor(string coinbaseSide, TradeSide expected)
    {
        var json = $$"""
            {"channel":"market_trades","sequence_num":1,"events":[{"type":"update","trades":[
             {"product_id":"ETH-USD","trade_id":"1","price":"3000","size":"1","time":"2026-12-01T00:00:00Z","side":"{{coinbaseSide}}"}]}]}
            """;
        var trades = new List<TradeEvent>();

        Parse(_adapter, json, trades);

        Assert.Equal(expected, Assert.Single(trades).Side);
    }

    [Fact]
    public void Snapshot_is_reported_as_snapshot()
    {
        const string json = """
            {"channel":"market_trades","sequence_num":0,"events":[{"type":"snapshot","trades":[
             {"product_id":"ETH-USD","trade_id":"2","price":"3000.10","size":"1","time":"2026-12-01T00:00:01Z","side":"SELL"},
             {"product_id":"ETH-USD","trade_id":"1","price":"3000.00","size":"1","time":"2026-12-01T00:00:00Z","side":"SELL"}]}]}
            """;
        var trades = new List<TradeEvent>();

        var message = Parse(_adapter, json, trades);

        Assert.Equal(FeedMessageKind.TradeSnapshot, message.Kind);
        Assert.Equal(2, trades.Count);
    }

    [Fact]
    public void Malformed_trades_are_skipped_and_counted()
    {
        const string json = """
            {"channel":"market_trades","sequence_num":3,"events":[{"type":"update","trades":[
             {"product_id":"ETH-USD","trade_id":"1","price":"not-a-number","size":"1","time":"2026-12-01T00:00:00Z","side":"BUY"},
             {"product_id":"ETH-USD","trade_id":"2","price":"3000","size":"0","time":"2026-12-01T00:00:00Z","side":"BUY"},
             {"product_id":"ETH-USD","trade_id":"3","price":"3000","size":"1","time":"2026-12-01T00:00:00Z","side":"BUY"}]}]}
            """;
        var trades = new List<TradeEvent>();

        var message = Parse(_adapter, json, trades);

        Assert.Equal(2, message.Rejected);
        Assert.Equal("3", Assert.Single(trades).TradeId);
    }

    [Theory]
    [InlineData("""{"channel":"heartbeats","sequence_num":5,"events":[{"heartbeat_counter":1}]}""", FeedMessageKind.Heartbeat)]
    [InlineData("""{"channel":"subscriptions","sequence_num":3,"events":[{"subscriptions":{"market_trades":["BTC-USD"]}}]}""", FeedMessageKind.SubscriptionAck)]
    [InlineData("""{"type":"error","message":"failure to subscribe"}""", FeedMessageKind.Error)]
    [InlineData("""{"channel":"something_new","sequence_num":9}""", FeedMessageKind.Other)]
    public void Non_trade_messages_are_classified(string json, FeedMessageKind expected)
    {
        var trades = new List<TradeEvent>();

        Assert.Equal(expected, Parse(_adapter, json, trades).Kind);
        Assert.Empty(trades);
    }

    [Fact]
    public void Subscribe_messages_request_trades_book_and_heartbeats()
    {
        var messages = _adapter.SubscribeMessages(["BTC-USD", "ETH-USD"], includeBook: true).ToList();

        Assert.Equal(3, messages.Count);
        Assert.Contains("\"channel\":\"market_trades\"", messages[0]);
        Assert.Contains("\"product_ids\":[\"BTC-USD\",\"ETH-USD\"]", messages[0]);
        Assert.Contains("\"channel\":\"level2\"", messages[1]);
        Assert.Contains("\"channel\":\"heartbeats\"", messages[2]);
        Assert.Equal(2, _adapter.SubscribeMessages(["BTC-USD"], includeBook: false).Count());
    }

    [Fact]
    public void Level2_snapshot_and_update_are_parsed()
    {
        const string json = """
            {"channel":"l2_data","sequence_num":7,"events":[{"type":"update","product_id":"SOL-USD","updates":[
             {"side":"bid","event_time":"2026-12-02T01:25:08.411271Z","price_level":"72.17","new_quantity":"223.74301369"},
             {"side":"offer","event_time":"2026-12-02T01:25:08.411300Z","price_level":"72.18","new_quantity":"0"}]}]}
            """;
        var books = new List<ExchangeBookUpdate>();
        using var doc = JsonDocument.Parse(json);

        var message = _adapter.Parse(doc.RootElement, Received, [], books);

        Assert.Equal(FeedMessageKind.Book, message.Kind);
        Assert.Equal(7, message.Sequence);
        var update = Assert.Single(books);
        Assert.False(update.IsSnapshot);
        Assert.Equal("SOL-USD", update.Symbol);
        Assert.Equal(new BookLevel(72.17m, 223.74301369m), Assert.Single(update.Bids));
        Assert.Equal(new BookLevel(72.18m, 0m), Assert.Single(update.Asks)); // 0 = level removed
        Assert.Null(update.Checksum);
        Assert.Equal(new DateTimeOffset(2026, 12, 2, 1, 25, 8, TimeSpan.Zero).AddTicks(4113000), update.EventTime);
    }

    /// <summary>Runs a real recording (FeedProbe, 2026-12-01) through the adapter.</summary>
    [Fact]
    public void Recorded_feed_parses_completely()
    {
        var trades = new List<TradeEvent>();
        var sequences = new List<long>();
        var rejected = 0;

        foreach (var line in File.ReadLines(Path.Combine(AppContext.BaseDirectory, "Fixtures", "coinbase-market-trades.jsonl")))
        {
            using var doc = JsonDocument.Parse(line);
            if (!doc.RootElement.TryGetProperty("raw", out var raw)) continue; // connection events, not messages

            var message = _adapter.Parse(raw, Received, trades, []);
            rejected += message.Rejected;
            if (message.Sequence is { } s) sequences.Add(s);
        }

        Assert.Equal(0, rejected);
        Assert.True(trades.Count > 100, $"expected many trades, got {trades.Count}");
        Assert.All(trades, t => Assert.Contains(t.Symbol, new[] { "BTC-USD", "ETH-USD", "SOL-USD" }));
        Assert.All(trades, t => Assert.NotEqual(TradeSide.Unknown, t.Side));
        Assert.Equal(Enumerable.Range(0, sequences.Count).Select(i => (long)i), sequences); // no gaps in a healthy recording
    }
}
