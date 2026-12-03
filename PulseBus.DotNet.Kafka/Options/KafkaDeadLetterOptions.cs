using PulseBus.DotNet.Abstractions.Abstractions;

namespace PulseBus.DotNet.Kafka.Options;

public sealed class KafkaDeadLetterOptions<T>
{
    #region [ Properties ]
    public OnDeadLetterAsync<T>? OnDeadLetter { get; set; } 
    #endregion
}