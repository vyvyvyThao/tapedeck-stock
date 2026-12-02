using Tapedeck.Alerts;
using Tapedeck.Streaming;

// Tapedeck Alerts: the anomaly detector.
//   md.trades.v1, md.candles.v1, md.quotes.v1 → rules → alerts.v1
// Rules: large trade, volume spike, cross-exchange price divergence, stale feed.

var builder = Host.CreateApplicationBuilder(args);

builder.Logging.AddSimpleConsole(o =>
{
    o.SingleLine = true;
    o.TimestampFormat = "HH:mm:ss ";
});

builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));
builder.Services.AddOptions<AlertsOptions>()
    .Bind(builder.Configuration.GetSection("Alerts"))
    .Validate(o => o.LargeTrade.MinNotional > 0 && o.VolumeSpike.Lookback >= o.VolumeSpike.MinHistory && o.VolumeSpike.MinHistory >= 2
                   && o.Divergence.ThresholdBps > 0 && o.StaleFeed.AfterSeconds > 0,
        "Alerts: thresholds must be positive and VolumeSpike.Lookback ≥ MinHistory ≥ 2")
    .ValidateOnStart();

builder.Services.AddSingleton<AlertsStats>();
builder.Services.AddHostedService<AlertsService>();
builder.Services.AddHostedService<AlertsStatsReporter>();

builder.Build().Run();
