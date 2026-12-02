namespace Tapedeck.Ingestor;

/// <summary>The "Ingestor" section of appsettings.json.</summary>
public sealed class IngestorOptions
{
    /// <summary>Exchanges to connect to; each gets its own connection and pipeline in this process.</summary>
    public List<string> Exchanges { get; set; } = [];

    /// <summary>Canonical symbols, BASE-QUOTE (e.g. BTC-USD), subscribed on every exchange.</summary>
    public List<string> Symbols { get; set; } = [];

    public BookOptions Book { get; set; } = new();
}

public sealed class BookOptions
{
    /// <summary>Subscribe to order books and publish them to md.book.v1.</summary>
    public bool Enabled { get; set; } = true;

    /// <summary>Levels per side in the published view.</summary>
    public int Depth { get; set; } = 50;

    /// <summary>How often a full snapshot is re-published even without problems, so readers that
    /// start late or lose sync recover within this time.</summary>
    public int KeyframeSeconds { get; set; } = 10;
}
