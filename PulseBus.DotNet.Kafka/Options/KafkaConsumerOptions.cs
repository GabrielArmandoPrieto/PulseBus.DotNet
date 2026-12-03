using Confluent.Kafka;

namespace PulseBus.DotNet.Kafka.Options;

public sealed class KafkaConsumerOptions
{
    #region [ Properties ]
    public const string SectionName = "PulseBus:Kafka:Consumer";

    public string GroupId { get; set; } = "pulsebus-consumer-group";
    public AutoOffsetReset AutoOffsetReset { get; set; } = AutoOffsetReset.Earliest;
    public IList<string> Topics { get; set; } = [];
    public int MaxRetryAttempts { get; set; } = 3;
    public string DeadLetterTopicSuffix { get; set; } = ".dlq"; 
    #endregion
}