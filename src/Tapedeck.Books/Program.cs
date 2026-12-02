using Tapedeck.Books;
using Tapedeck.Streaming;

// Tapedeck Books: the order-book builder.
//   md.book.v1 → rebuild + validate every book → md.quotes.v1 (best bid/ask) and md.depth.v1 (top levels)

var builder = Host.CreateApplicationBuilder(args);

builder.Logging.AddSimpleConsole(o =>
{
    o.SingleLine = true;
    o.TimestampFormat = "HH:mm:ss ";
});

builder.Services.Configure<KafkaOptions>(builder.Configuration.GetSection("Kafka"));
builder.Services.AddOptions<BooksOptions>()
    .Bind(builder.Configuration.GetSection("Books"))
    .Validate(o => o.StartBackSeconds > 0 && o.QuoteIntervalMs >= 10 && o.DepthIntervalMs >= 10 && o.DepthLevels is >= 1 and <= 50,
        "Books: StartBackSeconds > 0, intervals ≥ 10 ms, DepthLevels 1–50")
    .ValidateOnStart();

builder.Services.AddSingleton<BooksStats>();
builder.Services.AddHostedService<BooksService>();
builder.Services.AddHostedService<BooksStatsReporter>();

builder.Build().Run();
