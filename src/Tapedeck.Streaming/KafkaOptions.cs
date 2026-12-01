namespace Tapedeck.Streaming;

/// <summary>The "Kafka" section of each service's appsettings.json.</summary>
public sealed class KafkaOptions
{
    public string BootstrapServers { get; set; } = "localhost:9092";
}
