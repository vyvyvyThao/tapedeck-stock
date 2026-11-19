using System.Text.Json;
using FeedProbe;

// FeedProbe: Milestone 0 spike. Connects to one public exchange WebSocket feed, records every raw
// message to a JSON Lines file, and measures message and item rates. Run with --help for options.

if (args.Contains("--help") || args.Contains("-h"))
{
    Console.WriteLine(Options.Usage);
    return 0;
}

var options = Options.Parse(args, out var error);
if (options is null)
{
    Console.Error.WriteLine($"error: {error}");
    Console.Error.WriteLine();
    Console.Error.WriteLine(Options.Usage);
    return 2;
}

var feed = Feeds.Create(options.Exchange);

using var cts = new CancellationTokenSource();
Console.CancelKeyPress += (_, e) =>
{
    e.Cancel = true; // let the probe close the socket and flush the recording
    cts.Cancel();
};
if (options.Duration is { } duration) cts.CancelAfter(duration);

var started = DateTimeOffset.UtcNow;
Recorder? recorder = options.Record
    ? new Recorder(Path.Combine(options.OutDir, $"{feed.Name}-{options.Channel}-{started:yyyyMMdd-HHmmss}.jsonl"), feed.Name)
    : null;

Console.WriteLine($"FeedProbe | {feed.Name} | {options.Channel} | {string.Join(",", options.Symbols)}");
Console.WriteLine($"Running {(options.Duration is { } d ? $"for {d.TotalMinutes:0.#} min" : "until Ctrl+C")}. " +
                  (recorder is null ? "Not recording." : $"Recording to {recorder.FilePath}"));
Console.WriteLine();

var stats = new Stats();
var reporter = stats.ReportLoopAsync(cts.Token);
await new Probe(feed, options, stats, recorder).RunAsync(cts.Token);
await reporter;

var ended = DateTimeOffset.UtcNow;
long? recordingBytes = recorder?.BytesWritten;
if (recorder is not null) await recorder.DisposeAsync();

var summary = stats.BuildSummary(options, feed.Name, started, ended, recorder?.FilePath, recordingBytes);
var json = JsonSerializer.Serialize(summary, new JsonSerializerOptions(JsonSerializerDefaults.Web) { WriteIndented = true });

Console.WriteLine();
Console.WriteLine("=== Summary ===");
Console.WriteLine(json);

if (recorder is not null)
{
    var summaryPath = Path.ChangeExtension(recorder.FilePath, ".summary.json");
    await File.WriteAllTextAsync(summaryPath, json);
    Console.WriteLine($"Summary saved to {summaryPath}");
}

return 0;
