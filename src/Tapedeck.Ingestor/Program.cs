using System.Text.RegularExpressions;
using Tapedeck.Ingestor;
using Tapedeck.Ingestor.Exchanges;
using Tapedeck.Ingestor.Publishing;
using Tapedeck.Streaming;

// Tapedeck Ingestor: connects to each configured exchange's public WebSocket feed, normalizes trades
// and order books, and publishes them to Kafka (md.trades.v1, md.book.v1).
// Settings: appsettings.json. To run a single exchange:  dotnet run -- --Ingestor:Exchanges:0=kraken --Ingestor:Exchanges:1=

var builder = Host.CreateApplicationBuilder(args);

builder.Logging.AddSimpleConsole(o =>
{
    o.SingleLine = true;
    o.TimestampFormat = "HH:mm:ss ";
});

builder.Services.AddOptions<IngestorOptions>()
    .Bind(builder.Configuration.GetSection("Ingestor"))
    .Validate(o => o.Symbols.Count > 0, "Ingestor:Symbols needs at least one symbol")
    .Validate(o => o.Symbols.All(s => Regex.IsMatch(s, "^[A-Z0-9]+-[A-Z0-9]+$")),
        "Ingestor:Symbols must be uppercase BASE-QUOTE, e.g. BTC-USD")
    .Validate(o => o.Exchanges.Any(e => e.Length > 0), "Ingestor:Exchanges needs at least one exchange")
    .Validate(o => o.Book.Depth is >= 1 and <= 100 && o.Book.KeyframeSeconds >= 1, "Ingestor:Book: Depth 1–100, KeyframeSeconds ≥ 1")
    .ValidateOnStart();
builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));

builder.Services.AddSingleton<IngestorStatsRegistry>();
builder.Services.AddSingleton<IMarketDataPublisher, KafkaPublisher>();
builder.Services.AddHostedService<StatsReporter>();

// One pipeline (connection + worker) per exchange.
var exchanges = builder.Configuration.GetSection("Ingestor:Exchanges").Get<string[]>() ?? [];
foreach (var exchange in exchanges.Where(e => !string.IsNullOrWhiteSpace(e)).Distinct(StringComparer.OrdinalIgnoreCase))
{
    var adapter = ExchangeAdapters.Create(exchange);
    builder.Services.AddSingleton<IHostedService>(sp => ActivatorUtilities.CreateInstance<IngestorWorker>(sp, adapter));
}

builder.Build().Run();
