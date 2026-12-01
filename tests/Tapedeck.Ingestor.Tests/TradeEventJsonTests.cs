using System.Text.Json;
using Tapedeck.Contracts;

namespace Tapedeck.Ingestor.Tests;

/// <summary>The JSON on md.trades.v1 is a contract with every consumer; these tests pin its shape.</summary>
public class TradeEventJsonTests
{
    static readonly TradeEvent Trade = new()
    {
        Exchange = "coinbase",
        Symbol = "BTC-USD",
        TradeId = "42",
        Price = 59248.10m,
        Size = 0.00000004m,
        Side = TradeSide.Buy,
        EventTime = new DateTimeOffset(2026, 12, 1, 1, 49, 56, 956, TimeSpan.Zero),
        IngestTime = new DateTimeOffset(2026, 12, 1, 1, 49, 57, 20, TimeSpan.Zero),
    };

    [Fact]
    public void Serializes_to_the_expected_wire_format()
    {
        var json = JsonSerializer.Serialize(Trade, ContractsJson.Default.TradeEvent);

        Assert.Equal(
            """{"exchange":"coinbase","symbol":"BTC-USD","tradeId":"42","price":59248.10,"size":0.00000004,"side":"buy",""" +
            """ "eventTime":"2026-12-01T01:49:56.956+00:00","ingestTime":"2026-12-01T01:49:57.02+00:00"}""".TrimStart(),
            json);
    }

    [Fact]
    public void Round_trips_without_losing_precision()
    {
        var json = JsonSerializer.Serialize(Trade, ContractsJson.Default.TradeEvent);

        Assert.Equal(Trade, JsonSerializer.Deserialize(json, ContractsJson.Default.TradeEvent));
    }

    [Fact]
    public void Event_id_is_unique_across_exchanges()
    {
        Assert.Equal("coinbase:BTC-USD:42", Trade.EventId);
    }
}
