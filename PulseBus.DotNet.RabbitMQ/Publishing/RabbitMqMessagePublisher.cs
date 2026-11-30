using System.Text;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Abstractions.Exceptions;
using PulseBus.DotNet.Abstractions.Serialization;
using PulseBus.DotNet.RabbitMQ.Connection;
using PulseBus.DotNet.RabbitMQ.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace PulseBus.DotNet.RabbitMQ.Publishing;

// Publishes MessageEnvelope<T> instances to a RabbitMQ exchange using Category as routing key.
public sealed class RabbitMqMessagePublisher : IMessagePublisher
{
    #region [ Properties ]
    private readonly RabbitMqConnectionProvider _connectionProvider;
    private readonly IMessageSerializer _serializer;
    private readonly RabbitMqOptions _options;
    #endregion

    #region [ Constructor ]
    public RabbitMqMessagePublisher(
    RabbitMqConnectionProvider connectionProvider,
    IMessageSerializer? serializer = null)
    {
        _connectionProvider = connectionProvider;
        if (serializer != null)
        {
            _serializer = serializer;
        }
        else
        {
            IMessageSerializer defaultSerializer = new JsonMessageSerializer();
            _serializer = defaultSerializer;
        }
        
        _options = connectionProvider.Options;
    }
    #endregion

    #region [ PublishAsync ]
    public async Task PublishAsync<T>(
        MessageEnvelope<T> envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        try
        {
            var connection = await _connectionProvider.GetConnectionAsync(cancellationToken);
            await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);

            await channel.ExchangeDeclareAsync(
                exchange: _options.ExchangeName,
                type: _options.ExchangeType,
                durable: true,
                autoDelete: false,
                cancellationToken: cancellationToken);

            var body = _serializer.Serialize(envelope);
            var props = new BasicProperties
            {
                Persistent = true,
                MessageId = envelope.MessageId.ToString(),
                CorrelationId = envelope.CorrelationId,
                Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
                Headers = new Dictionary<string, object?>()
            };

            if (!string.IsNullOrWhiteSpace(envelope.TenantId))
            {
                props.Headers["x-tenant-id"] = Encoding.UTF8.GetBytes(envelope.TenantId);
            }

            foreach (var header in envelope.Headers)
            {
                props.Headers[header.Key] = Encoding.UTF8.GetBytes(header.Value);
            }

            await channel.BasicPublishAsync(
                exchange: _options.ExchangeName,
                routingKey: envelope.Category,
                mandatory: false,
                basicProperties: props,
                body: body,
                cancellationToken: cancellationToken);
        }
        catch (PulseBusException)
        {
            throw;
        }
        catch (RabbitMQClientException ex)
        {
            throw new TransportException("Failed to publish message to RabbitMQ.", ex)
            {
                MessageId = envelope.MessageId.ToString(),
                Category = envelope.Category,
                IsTransient = true
            };
        }
    } 
    #endregion
}