namespace Tapedeck.Ingestor;

/// <summary>The "Ingestor" section of appsettings.json.</summary>
public sealed class IngestorOptions
{
    /// <summary>Which exchange this process connects to. Run one process per exchange.</summary>
    public string Exchange { get; set; } = "";

    /// <summary>Canonical symbols, BASE-QUOTE (e.g. BTC-USD).</summary>
    public List<string> Symbols { get; set; } = [];
}
