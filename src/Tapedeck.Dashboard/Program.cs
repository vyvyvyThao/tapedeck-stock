using System.Text.Json.Serialization;
using Npgsql;
using Tapedeck.Contracts;
using Tapedeck.Dashboard;
using Tapedeck.Streaming;

// Tapedeck Dashboard: serves the web page (wwwroot), a small REST API for history, and a SignalR
// hub that pushes live trades, candles and tickers from Kafka to the browser.
//
//   GET  /                         the dashboard page
//   GET  /api/streams              symbols that have data
//   GET  /api/candles?exchange=&symbol=&interval=&limit=   candle history (Postgres)
//   GET  /api/trades?exchange=&symbol=&limit=              recent trades (memory)
//   GET  /api/depth?exchange=&symbol=                      latest order-book levels (memory)
//   GET  /api/alerts?limit=                                recent alerts (memory)
//   WS   /hubs/market              live updates (SignalR)

var builder = WebApplication.CreateBuilder(args);

builder.Logging.AddSimpleConsole(o =>
{
    o.SingleLine = true;
    o.TimestampFormat = "HH:mm:ss ";
});

builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(
    builder.Configuration.GetConnectionString("Postgres")
    ?? throw new InvalidOperationException("ConnectionStrings:Postgres is missing")));
builder.Services.AddSingleton<CandleQueries>();
builder.Services.AddSingleton<MarketState>();
builder.Services.AddHostedService<MarketStreamService>();

// Same JSON shape as on Kafka (camelCase, "buy"/"sell"), for both the API and SignalR.
builder.Services.ConfigureHttpJsonOptions(o => o.SerializerOptions.Converters.Add(new JsonStringEnumConverter()));
builder.Services.AddSignalR().AddJsonProtocol(o => o.PayloadSerializerOptions.Converters.Add(new JsonStringEnumConverter()));

var app = builder.Build();

app.UseDefaultFiles();   // "/" serves wwwroot/index.html
app.UseStaticFiles();

app.MapHub<MarketHub>("/hubs/market");

var api = app.MapGroup("/api");

api.MapGet("/streams", async (MarketState state, CandleQueries queries, CancellationToken ct) =>
{
    var live = state.Tickers().Select(t => (t.Exchange, t.Symbol));
    var stored = await queries.RecentStreamsAsync(ct);
    return live.Concat(stored).Distinct().OrderBy(s => s.Exchange).ThenBy(s => s.Symbol)
        .Select(s => new { exchange = s.Exchange, symbol = s.Symbol });
});

api.MapGet("/candles", async (string exchange, string symbol, string interval, int? limit, CandleQueries queries, CancellationToken ct) =>
{
    if (CandleInterval.Length(interval) is null)
        return Results.BadRequest($"unknown interval '{interval}'; use {string.Join(", ", CandleInterval.All.Select(i => i.Name))}");
    return Results.Ok(await queries.LatestAsync(exchange, symbol, interval, Math.Clamp(limit ?? 500, 1, 2000), ct));
});

api.MapGet("/trades", (string exchange, string symbol, int? limit, MarketState state) =>
    state.RecentTrades(exchange, symbol, Math.Clamp(limit ?? 50, 1, 200)));

api.MapGet("/depth", (string exchange, string symbol, MarketState state) =>
    state.Depth(exchange, symbol) is { } depth ? Results.Ok(depth) : Results.NoContent());

api.MapGet("/alerts", (int? limit, MarketState state) => state.RecentAlerts(Math.Clamp(limit ?? 50, 1, 100)));

app.Run();
