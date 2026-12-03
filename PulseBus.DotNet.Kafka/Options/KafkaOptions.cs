namespace PulseBus.DotNet.Kafka.Options;

public sealed class KafkaOptions
{
    #region [ Properties ]
    public const string SectionName = "PulseBus:Kafka";

    public string BootstrapServers { get; set; } = "localhost:9092";
    public string ClientId { get; set; } = "pulsebus-dotnet";
    public string TopicPrefix { get; set; } = string.Empty; 
    #endregion
}