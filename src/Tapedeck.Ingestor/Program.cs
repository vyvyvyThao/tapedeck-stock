using System.Text.RegularExpressions;
using Tapedeck.Ingestor;
using Tapedeck.Ingestor.Exchanges;
using Tapedeck.Ingestor.Publishing;
using Tapedeck.Streaming;

// Tapedeck Ingestor: connects to one exchange's public WebSocket feed, normalizes trades,
// and publishes them to Kafka (md.trades.v1). Settings: appsettings.json, or override on the
// command line, e.g.  dotnet run -- --Ingestor:Symbols:0=BTC-USD --Ingestor:Symbols:1=ETH-USD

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
    .ValidateOnStart();
builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));

builder.Services.AddSingleton<IngestorStats>();
builder.Services.AddSingleton(_ => ExchangeAdapters.Create(builder.Configuration["Ingestor:Exchange"] ?? ""));
builder.Services.AddSingleton<ITradePublisher, KafkaTradePublisher>();
builder.Services.AddHostedService<IngestorWorker>();
builder.Services.AddHostedService<StatsReporter>();

builder.Build().Run();
