using Npgsql;
using Tapedeck.Candles;
using Tapedeck.Candles.Storage;
using Tapedeck.Streaming;

// Tapedeck Candles: two independent pipelines in one process.
//   1. CandleAggregatorService   md.trades.v1  → event-time OHLCV candles → md.candles.v1
//   2. CandleStoreService        md.candles.v1 → Postgres (candles table)
// They share nothing but the topic between them, so either could move to its own process later.

var builder = Host.CreateApplicationBuilder(args);

builder.Logging.AddSimpleConsole(o =>
{
    o.SingleLine = true;
    o.TimestampFormat = "HH:mm:ss ";
});

builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));
builder.Services.AddOptions<CandlesOptions>()
    .Bind(builder.Configuration.GetSection("Candles"))
    .Validate(o => o.OutOfOrdernessSeconds >= 0 && o.AllowedLatenessSeconds >= 0, "Candles: durations must not be negative")
    .Validate(o => o.PublishIntervalMs is >= 10 and <= 5000, "Candles:PublishIntervalMs must be 10–5000")
    .ValidateOnStart();

builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(
    builder.Configuration.GetConnectionString("Postgres")
    ?? throw new InvalidOperationException("ConnectionStrings:Postgres is missing")));
builder.Services.AddSingleton<CandleWriter>();
builder.Services.AddSingleton<CandlesStats>();

builder.Services.AddHostedService<CandleAggregatorService>();
builder.Services.AddHostedService<CandleStoreService>();
builder.Services.AddHostedService<CandlesStatsReporter>();

builder.Build().Run();
