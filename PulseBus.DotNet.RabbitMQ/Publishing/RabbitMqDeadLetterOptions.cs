using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.RabbitMQ.Publishing;

/// <summary>
/// Optional per-payload dead-letter hook registered in the RabbitMQ transport.
/// </summary>
public sealed class RabbitMqDeadLetterOptions<TPayload>
{
    public OnDeadLetterAsync<TPayload>? OnDeadLetter { get; set; }
}