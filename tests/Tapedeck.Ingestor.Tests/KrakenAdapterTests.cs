using System.Text.Json;
using Tapedeck.Contracts;
using Tapedeck.Ingestor.Exchanges;
using Tapedeck.Streaming;

namespace Tapedeck.Ingestor.Tests;

public class KrakenAdapterTests
{
    static readonly DateTimeOffset Received = new(2026, 12, 2, 1, 25, 10, TimeSpan.Zero);
    readonly KrakenAdapter _adapter = new(bookDepth: 100);

    static IEnumerable<JsonElement> Recorded(string file)
    {
        foreach (var line in File.ReadLines(Path.Combine(AppContext.BaseDirectory, "Fixtures", file)))
        {
            using var doc = JsonDocument.Parse(line);
            if (doc.RootElement.TryGetProperty("raw", out var raw)) yield return raw.Clone();
        }
    }

    [Fact]
    public void Trade_is_normalized_with_canonical_symbol_and_taker_side()
    {
        const string json = """
            {"channel":"trade","type":"update","data":[{"symbol":"ETH/USD","side":"sell","price":1658.53,"qty":0.013,
             "ord_type":"limit","trade_id":70193168,"timestamp":"2026-12-02T01:25:08.838585Z"}]}
            """;
        var trades = new List<TradeEvent>();
        using var doc = JsonDocument.Parse(json);

        var message = _adapter.Parse(doc.RootElement, Received, trades, []);

        Assert.Equal(FeedMessageKind.Trades, message.Kind);
        var t = Assert.Single(trades);
        Assert.Equal(("kraken", "ETH-USD", "70193168"), (t.Exchange, t.Symbol, t.TradeId));
        Assert.Equal((1658.53m, 0.013m), (t.Price, t.Size));
        Assert.Equal(TradeSide.Sell, t.Side); // Kraken's side is already the aggressor
    }

    [Fact]
    public void Subscribe_messages_use_kraken_symbols_and_depth()
    {
        var messages = _adapter.SubscribeMessages(["BTC-USD"], includeBook: true).ToList();

        Assert.Equal(2, messages.Count);
        Assert.Contains("\"channel\":\"trade\"", messages[0]);
        Assert.Contains("\"symbol\":[\"BTC/USD\"]", messages[0]);
        Assert.Contains("\"channel\":\"book\"", messages[1]);
        Assert.Contains("\"depth\":100", messages[1]);
    }

    [Theory]
    [InlineData("""{"method":"subscribe","success":true,"result":{"channel":"book"}}""", FeedMessageKind.SubscriptionAck)]
    [InlineData("""{"method":"subscribe","success":false,"error":"Currency pair not supported"}""", FeedMessageKind.Error)]
    [InlineData("""{"channel":"heartbeat"}""", FeedMessageKind.Heartbeat)]
    [InlineData("""{"channel":"status","type":"update","data":[{"system":"online"}]}""", FeedMessageKind.Status)]
    public void Control_messages_are_classified(string json, FeedMessageKind expected)
    {
        using var doc = JsonDocument.Parse(json);
        Assert.Equal(expected, _adapter.Parse(doc.RootElement, Received, [], []).Kind);
    }

    [Fact]
    public void Numbers_keep_their_exact_text_for_the_checksum()
    {
        const string json = """
            {"channel":"book","type":"snapshot","data":[{"symbol":"BTC/USD","bids":[{"price":59658.8,"qty":0.00040000}],"asks":[],"checksum":1}]}
            """;
        var books = new List<ExchangeBookUpdate>();
        using var doc = JsonDocument.Parse(json);

        _adapter.Parse(doc.RootElement, Received, [], books);

        Assert.Equal("0.00040000", Assert.Single(Assert.Single(books).Bids).Size.ToString(System.Globalization.CultureInfo.InvariantCulture));
    }

    /// <summary>Replays a real Kraken book recording and checks every exchange checksum, the way the
    /// Ingestor does: apply, cut to depth 100, verify.</summary>
    [Fact]
    public void Recorded_book_matches_every_kraken_checksum()
    {
        var books = new Dictionary<string, OrderBook>();
        int verified = 0, failed = 0;

        foreach (var raw in Recorded("kraken-book.jsonl"))
        {
            var updates = new List<ExchangeBookUpdate>();
            _adapter.Parse(raw, Received, [], updates);
            foreach (var u in updates)
            {
                if (!books.TryGetValue(u.Symbol, out var book)) books[u.Symbol] = book = new OrderBook();
                if (u.IsSnapshot) book.Clear();
                book.Apply(u.Bids, u.Asks);
                book.Truncate(100);
                if (u.Checksum is not { } checksum) continue;
                if (_adapter.VerifyChecksum(book, checksum)) verified++;
                else failed++;
            }
        }

        Assert.Equal(0, failed);
        Assert.True(verified > 300, $"expected hundreds of checked updates, got {verified}");
        Assert.Equal(["BTC-USD", "ETH-USD", "SOL-USD"], books.Keys.Order());
    }

    [Fact]
    public void A_corrupted_book_fails_the_checksum()
    {
        var book = new OrderBook();
        uint? checksum = null;
        foreach (var raw in Recorded("kraken-book.jsonl"))
        {
            var updates = new List<ExchangeBookUpdate>();
            _adapter.Parse(raw, Received, [], updates);
            var snapshot = updates.FirstOrDefault(u => u.IsSnapshot && u.Symbol == "BTC-USD");
            if (snapshot is null) continue;
            book.Apply(snapshot.Bids, snapshot.Asks);
            checksum = snapshot.Checksum;
            break;
        }
        Assert.True(_adapter.VerifyChecksum(book, checksum!.Value));

        var best = book.BestBid!.Value;
        book.SetBid(best.Price, best.Size + 0.00000001m); // one tiny change in the top 10

        Assert.False(_adapter.VerifyChecksum(book, checksum.Value));
    }

    [Fact]
    public void Recorded_trades_parse_completely()
    {
        var trades = new List<TradeEvent>();
        var rejected = 0;
        foreach (var raw in Recorded("kraken-trades.jsonl"))
            rejected += _adapter.Parse(raw, Received, trades, []).Rejected;

        Assert.Equal(0, rejected);
        Assert.NotEmpty(trades);
        Assert.All(trades, t => Assert.Matches("^[A-Z]+-USD$", t.Symbol));
    }
}
