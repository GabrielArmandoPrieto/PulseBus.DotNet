using System.Text;
using System.Text.Json;
using Confluent.Kafka;
using PulseBus.DotNet.Abstractions.Envelopes;

namespace PulseBus.DotNet.Kafka.Mapping;

public sealed class KafkaEnvelopeMapper
{
    #region [ Properties ]
    private const string MessageIdHeader = "x-pulsebus-message-id";
    private const string CorrelationIdHeader = "x-pulsebus-correlation-id";
    private const string CategoryHeader = "x-pulsebus-category";
    private const string AttemptCountHeader = "x-pulsebus-attempt-count";

    private static readonly JsonSerializerOptions SerializerOptions = new(JsonSerializerDefaults.Web);
    #endregion

    #region [ ToKafkaMessage ]
    public Message<string, byte[]> ToKafkaMessage<T>(MessageEnvelope<T> envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var key = !string.IsNullOrWhiteSpace(envelope.CorrelationId)
            ? envelope.CorrelationId
            : envelope.MessageId.ToString("N");

        var value = JsonSerializer.SerializeToUtf8Bytes(envelope, SerializerOptions);

        var headers = new Headers
        {
            { MessageIdHeader, Encoding.UTF8.GetBytes(envelope.MessageId.ToString()) },
            { CorrelationIdHeader, Encoding.UTF8.GetBytes(envelope.CorrelationId ?? string.Empty) },
            { CategoryHeader, Encoding.UTF8.GetBytes(envelope.Category ?? string.Empty) },
            { AttemptCountHeader, Encoding.UTF8.GetBytes(envelope.AttemptCount.ToString()) }
        };

        return new Message<string, byte[]>
        {
            Key = key,
            Value = value,
            Headers = headers
        };
    }
    #endregion

    #region [ ToMessageEnvelope ]
    public MessageEnvelope<T>? ToMessageEnvelope<T>(Message<string, byte[]> message)
    {
        ArgumentNullException.ThrowIfNull(message);

        if (message.Value is null || message.Value.Length == 0)
        {
            return null;
        }

        return JsonSerializer.Deserialize<MessageEnvelope<T>>(message.Value, SerializerOptions);
    } 
    #endregion
}