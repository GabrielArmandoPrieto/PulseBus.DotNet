using Confluent.Kafka;

namespace PulseBus.DotNet.Kafka.Options;

public sealed class KafkaProducerOptions
{
    #region [ Properties ]
    public const string SectionName = "PulseBus:Kafka:Producer";

    public Acks Acks { get; set; } = Acks.All;
    public bool EnableIdempotence { get; set; } = true;
    public int MessageTimeoutMs { get; set; } = 30_000; 
    #endregion
}