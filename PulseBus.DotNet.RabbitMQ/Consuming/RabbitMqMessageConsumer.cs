using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Abstractions.Exceptions;
using PulseBus.DotNet.Abstractions.Options;
using PulseBus.DotNet.Abstractions.Serialization;
using PulseBus.DotNet.RabbitMQ.Connection;
using PulseBus.DotNet.RabbitMQ.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace PulseBus.DotNet.RabbitMQ.Consuming;

// Consumes RabbitMQ messages by category and dispatches them to typed IMessageHandler<T> instances.
public sealed class RabbitMqMessageConsumer : IMessageConsumer, IMessageSubscriber, IAsyncDisposable
{
    #region [ Properties ]
    private readonly RabbitMqConnectionProvider _connectionProvider;
    private readonly IMessageSerializer _serializer;
    private readonly RabbitMqOptions _options;
    private readonly RetryPolicy _retryPolicy;
    private readonly ConcurrentDictionary<string, Func<IChannel, BasicDeliverEventArgs, CancellationToken, Task>> _registrations = new();

    private IChannel? _channel;
    private CancellationTokenSource? _consumerCts;
    #endregion

    #region [ Constructor ]
    public RabbitMqMessageConsumer(
    RabbitMqConnectionProvider connectionProvider,
    IMessageSerializer? serializer = null,
    IOptions<RetryPolicy>? retryPolicy = null)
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
        _retryPolicy = retryPolicy?.Value ?? new RetryPolicy();
    }
    #endregion

    #region [ SubscribeAsync ]
    public Task SubscribeAsync<T>(
        string category,
        IMessageHandler<T> handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(category);
        ArgumentNullException.ThrowIfNull(handler);

        _registrations[category] = async (ch, args, ct) =>
        {
            var envelope = _serializer.Deserialize<MessageEnvelope<T>>(args.Body.ToArray());
            if (envelope is null)
            {
                await ch.BasicAckAsync(args.DeliveryTag, multiple: false, ct);
                return;
            }

            envelope.AttemptCount++;
            envelope.Status = MessageStatus.Processing;

            MessageHandlingResult result;
            try
            {
                result = await handler.HandleAsync(envelope, ct);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                result = MessageHandlingResult.Retry(ex.Message);
            }

            switch (result.Outcome)
            {
                case HandlingOutcome.Succeeded:
                    envelope.Status = MessageStatus.Processed;
                    await ch.BasicAckAsync(args.DeliveryTag, multiple: false, ct);
                    break;

                case HandlingOutcome.Retry when envelope.AttemptCount < _retryPolicy.MaxAttempts:
                    envelope.Status = MessageStatus.Failed;
                    var delay = result.RetryAfter ?? _retryPolicy.GetDelayForAttempt(envelope.AttemptCount);
                    await Task.Delay(delay, ct);
                    await ch.BasicNackAsync(args.DeliveryTag, multiple: false, requeue: true, ct);
                    break;

                default:
                    envelope.Status = MessageStatus.DeadLettered;
                    var dlqBody = _serializer.Serialize(envelope);
                    var dlqProps = new BasicProperties
                    {
                        Persistent = true,
                        MessageId = envelope.MessageId.ToString(),
                        CorrelationId = envelope.CorrelationId
                    };
                    await ch.BasicPublishAsync(
                        exchange: _options.DeadLetterExchangeName,
                        routingKey: args.RoutingKey,
                        mandatory: false,
                        basicProperties: dlqProps,
                        body: dlqBody,
                        ct);
                    await ch.BasicAckAsync(args.DeliveryTag, multiple: false, ct);
                    break;
            }
        };

        return Task.CompletedTask;
    }
    #endregion

    #region [ StartAsync ]
    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        var connection = await _connectionProvider.GetConnectionAsync(cancellationToken);
        _channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);
        _consumerCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

        await _channel.ExchangeDeclareAsync(
            exchange: _options.ExchangeName,
            type: _options.ExchangeType,
            durable: true,
            autoDelete: false,
            cancellationToken: cancellationToken);

        await _channel.ExchangeDeclareAsync(
            exchange: _options.DeadLetterExchangeName,
            type: "topic",
            durable: true,
            autoDelete: false,
            cancellationToken: cancellationToken);

        await _channel.BasicQosAsync(prefetchSize: 0, prefetchCount: 10, global: false, cancellationToken);

        foreach (var (category, dispatch) in _registrations)
        {
            var queueName = $"{_options.ExchangeName}.{category}";
            var dlqName = $"{queueName}.dlq";

            await _channel.QueueDeclareAsync(dlqName, durable: true, exclusive: false, autoDelete: false, cancellationToken: cancellationToken);
            await _channel.QueueBindAsync(dlqName, _options.DeadLetterExchangeName, routingKey: category, cancellationToken: cancellationToken);

            await _channel.QueueDeclareAsync(queueName, durable: true, exclusive: false, autoDelete: false, cancellationToken: cancellationToken);
            await _channel.QueueBindAsync(queueName, _options.ExchangeName, routingKey: category, cancellationToken: cancellationToken);

            var consumer = new AsyncEventingBasicConsumer(_channel);
            consumer.ReceivedAsync += async (_, eventArgs) =>
            {
                await dispatch(_channel, eventArgs, _consumerCts.Token);
            };

            await _channel.BasicConsumeAsync(queue: queueName, autoAck: false, consumer: consumer, cancellationToken: cancellationToken);
        }
    }
    #endregion

    #region [ StopAsync ]
    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        if (_consumerCts is not null)
        {
            await _consumerCts.CancelAsync();
        }

        if (_channel is not null)
        {
            await _channel.CloseAsync(cancellationToken);
        }
    }
    #endregion

    #region [ Dispose ]
    public async ValueTask DisposeAsync()
    {
        await StopAsync();
        if (_channel is not null)
        {
            await _channel.DisposeAsync();
        }
        _consumerCts?.Dispose();
    } 
    #endregion
}