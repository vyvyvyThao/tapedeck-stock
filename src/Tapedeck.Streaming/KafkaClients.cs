using Confluent.Kafka;

namespace Tapedeck.Streaming;

/// <summary>Kafka client settings every Tapedeck service uses, in one place.</summary>
public static class KafkaClients
{
    /// <summary>Safe, fast producer: waits for the broker to store each message, never duplicates or
    /// reorders on retry, and batches for up to 5 ms.</summary>
    public static IProducer<string, byte[]> Producer(KafkaOptions options, string clientId, Action<string>? onError = null) =>
        new ProducerBuilder<string, byte[]>(new ProducerConfig
        {
            BootstrapServers = options.BootstrapServers,
            ClientId = clientId,
            Acks = Acks.All,
            EnableIdempotence = true,
            LingerMs = 5,
            CompressionType = CompressionType.Lz4,
        })
        .SetErrorHandler((_, e) => onError?.Invoke(e.Reason))
        .Build();

    /// <summary>Partitions of the given topics, for consumers that assign partitions themselves.</summary>
    public static List<TopicPartition> Partitions(KafkaOptions options, IEnumerable<string> topics)
    {
        using var admin = new AdminClientBuilder(new AdminClientConfig { BootstrapServers = options.BootstrapServers }).Build();
        var wanted = topics.ToHashSet();
        var metadata = admin.GetMetadata(TimeSpan.FromSeconds(10));
        var missing = wanted.Except(metadata.Topics.Where(t => t.Error.Code == ErrorCode.NoError).Select(t => t.Topic)).ToList();
        if (missing.Count > 0)
            throw new KafkaException(new Error(ErrorCode.UnknownTopicOrPart, $"topics missing: {string.Join(", ", missing)} (run: docker compose up -d)"));

        return metadata.Topics
            .Where(t => wanted.Contains(t.Topic))
            .SelectMany(t => t.Partitions.Select(p => new TopicPartition(t.Topic, p.PartitionId)))
            .ToList();
    }

    /// <summary>Start positions for reading <paramref name="partitions"/> from <paramref name="from"/>
    /// (by message timestamp); partitions with nothing newer start at the end.</summary>
    public static IEnumerable<TopicPartitionOffset> OffsetsFrom(IConsumer<string, byte[]> consumer, IEnumerable<TopicPartition> partitions, DateTimeOffset from) =>
        consumer.OffsetsForTimes(partitions.Select(p => new TopicPartitionTimestamp(p, new Timestamp(from))), TimeSpan.FromSeconds(10))
            .Select(o => o.Offset.Value < 0 ? new TopicPartitionOffset(o.TopicPartition, Offset.End) : o);
}
