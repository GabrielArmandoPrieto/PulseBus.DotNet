using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Channels;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Abstractions.Exceptions;
using PulseBus.DotNet.Abstractions.Options;
using PulseBus.DotNet.Abstractions.Retries;
using PulseBus.DotNet.Abstractions.Serialization;
using PulseBus.DotNet.Abstractions.Webhooks;
using PulseBus.DotNet.RabbitMQ.Connection;
using PulseBus.DotNet.RabbitMQ.Options;
using PulseBus.DotNet.RabbitMQ.Publishing;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using System.Collections.Concurrent;

namespace PulseBus.DotNet.RabbitMQ.Consuming;

/// <summary>
/// Consumes RabbitMQ messages by category and dispatches Tcp handlers or Webhook endpoints with broker-managed retry delays.
/// </summary>
public sealed class RabbitMqMessageConsumer : IMessageConsumer, IMessageSubscriber, IAsyncDisposable
{
    #region [ Properties ]
    private readonly RabbitMqConnectionProvider _connectionProvider;
    private readonly IMessageSerializer _serializer;
    private readonly RabbitMqOptions _options;
    private readonly RetryPolicy _retryPolicy;
    private readonly IWebhookDispatcher? _webhookDispatcher;
    private readonly IRetryAttemptTracker? _retryAttemptTracker;
    private readonly TimeSpan _parcelStep;
    private readonly TimeSpan _maxParcelDelay;
    private readonly ConcurrentDictionary<string, string> _declaredRetryRoutes = new();
    private readonly SemaphoreSlim _parcelLock = new(1, 1);
    private readonly ConcurrentDictionary<string, Func<IChannel, BasicDeliverEventArgs, CancellationToken, Task>> _registrations = new();
    private readonly IServiceProvider? _serviceProvider;

    private IChannel? _channel;
    private CancellationTokenSource? _consumerCts;
    #endregion

    #region [ Constructor ]
    public RabbitMqMessageConsumer(
        RabbitMqConnectionProvider connectionProvider,
        IMessageSerializer? serializer = null,
        IOptions<RetryPolicy>? retryPolicy = null,
        IWebhookDispatcher? webhookDispatcher = null,
        IRetryAttemptTracker? retryAttemptTracker = null,
        TimeSpan? parcelStep = null,
        TimeSpan? maxParcelDelay = null,
        IServiceProvider? serviceProvider = null)
    {
        _connectionProvider = connectionProvider ?? throw new ArgumentNullException(nameof(connectionProvider));
        _serializer = serializer ?? new JsonMessageSerializer();
        _options = connectionProvider.Options;
        _retryPolicy = retryPolicy?.Value ?? new RetryPolicy();
        _webhookDispatcher = webhookDispatcher;
        _retryAttemptTracker = retryAttemptTracker;
        _parcelStep = parcelStep ?? TimeSpan.FromSeconds(5);
        _maxParcelDelay = maxParcelDelay ?? TimeSpan.FromMinutes(2);
        _serviceProvider = serviceProvider;

        if (_parcelStep <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(parcelStep), "ParcelStep must be greater than zero.");
        }

        if (_maxParcelDelay < _parcelStep)
        {
            throw new ArgumentOutOfRangeException(nameof(maxParcelDelay), "MaxParcelDelay must be greater than or equal to ParcelStep.");
        }

        _serviceProvider = serviceProvider;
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

            envelope.Status = MessageStatus.Processing;

            MessageHandlingResult result;
            try
            {
                result = await DispatchEnvelopeAsync(envelope, handler, ct);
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
                    if (_retryAttemptTracker is not null)
                    {
                        await _retryAttemptTracker.ResetAsync(envelope.MessageId, envelope.TenantId, ct);
                    }

                    await ch.BasicAckAsync(args.DeliveryTag, multiple: false, ct);
                    break;

                case HandlingOutcome.Retry:
                    var attempt = await ResolveAttemptCountAsync(envelope, ct);
                    envelope.AttemptCount = attempt;

                    if (attempt <= _retryPolicy.MaxAttempts)
                    {
                        envelope.Status = MessageStatus.Failed;
                        var delay = result.RetryAfter ?? _retryPolicy.GetDelayForAttempt(attempt);

                        // Delegate delay and requeueing to RabbitMQ TTL + DLX so consumer restarts do not lose scheduled retries.
                        await PublishDelayedRetryAsync(ch, envelope, args.RoutingKey, delay, ct);
                        await ch.BasicAckAsync(args.DeliveryTag, multiple: false, ct);
                    }
                    else
                    {
                        await SendToDeadLetterAsync(
                            ch,
                            envelope,
                            args.RoutingKey,
                            DeadLetterOrigin.RetryExhausted,
                            result.Reason ?? $"Exceeded maximum retry attempts ({_retryPolicy.MaxAttempts}).",
                            ct);
                        await ch.BasicAckAsync(args.DeliveryTag, multiple: false, ct);
                    }
                    break;

                default:
                    await SendToDeadLetterAsync(
                        ch,
                        envelope,
                        args.RoutingKey,
                        DeadLetterOrigin.ConsumerRejected,
                        result.Reason ?? "Message rejected to dead-letter.",
                        ct);
                    await ch.BasicAckAsync(args.DeliveryTag, multiple: false, ct);
                    break;
            }
        };

        return Task.CompletedTask;
    }
    #endregion

    #region [ Dispatch & Broker Retry Helpers ]
    private Task<MessageHandlingResult> DispatchEnvelopeAsync<T>(
        MessageEnvelope<T> envelope,
        IMessageHandler<T> handler,
        CancellationToken cancellationToken)
    {
        var channelType = envelope.Target?.ChannelType ?? ChannelType.Tcp;

        return channelType switch
        {
            ChannelType.Tcp => handler.HandleAsync(envelope, cancellationToken),
            ChannelType.Webhook => DispatchWebhookEnvelopeAsync(envelope, cancellationToken),
            _ => Task.FromResult(MessageHandlingResult.DeadLetter($"Unsupported channel type: {channelType}."))
        };
    }

    private Task<MessageHandlingResult> DispatchWebhookEnvelopeAsync<T>(
        MessageEnvelope<T> envelope,
        CancellationToken cancellationToken)
    {
        if (_webhookDispatcher is null)
        {
            return Task.FromResult(
                MessageHandlingResult.DeadLetter("Webhook channel received, but no IWebhookDispatcher is registered."));
        }

        var endpoint = envelope.Target?.Endpoint;
        if (string.IsNullOrWhiteSpace(endpoint) ||
            !Uri.TryCreate(endpoint, UriKind.Absolute, out var targetUri) ||
            (targetUri.Scheme != Uri.UriSchemeHttp && targetUri.Scheme != Uri.UriSchemeHttps))
        {
            return Task.FromResult(
                MessageHandlingResult.DeadLetter("Webhook channel requires a valid absolute HTTP/HTTPS target URI."));
        }

        return _webhookDispatcher.DispatchAsync(envelope, targetUri, cancellationToken);
    }

    private async Task<int> ResolveAttemptCountAsync<T>(
        MessageEnvelope<T> envelope,
        CancellationToken cancellationToken)
    {
        if (_retryAttemptTracker is null)
        {
            envelope.AttemptCount++;
            return envelope.AttemptCount;
        }

        var ttl = TimeSpan.FromTicks(_maxParcelDelay.Ticks * Math.Max(1, _retryPolicy.MaxAttempts + 1)) + TimeSpan.FromMinutes(5);
        return await _retryAttemptTracker.IncrementAndGetAsync(
            envelope.MessageId,
            envelope.TenantId,
            ttl,
            cancellationToken);
    }

    private async Task PublishDelayedRetryAsync<T>(
        IChannel channel,
        MessageEnvelope<T> envelope,
        string originalRoutingKey,
        TimeSpan requestedDelay,
        CancellationToken cancellationToken)
    {
        var (retryExchange, retryRoutingKey) = await EnsureRetryParcelAsync(
            channel,
            originalRoutingKey,
            requestedDelay,
            cancellationToken);

        var body = _serializer.Serialize(envelope);
        var props = new BasicProperties
        {
            Persistent = true,
            MessageId = envelope.MessageId.ToString(),
            CorrelationId = envelope.CorrelationId,
            Headers = new Dictionary<string, object?>
            {
                ["x-attempt-count"] = envelope.AttemptCount,
                ["x-original-routing-key"] = originalRoutingKey
            }
        };

        await channel.BasicPublishAsync(
            exchange: retryExchange,
            routingKey: retryRoutingKey,
            mandatory: false,
            basicProperties: props,
            body: body,
            cancellationToken: cancellationToken);
    }

    private async Task<(string RetryExchange, string RetryRoutingKey)> EnsureRetryParcelAsync(
        IChannel channel,
        string originalRoutingKey,
        TimeSpan requestedDelay,
        CancellationToken cancellationToken)
    {
        var clampedDelay = requestedDelay <= TimeSpan.Zero
            ? _parcelStep
            : requestedDelay > _maxParcelDelay
                ? _maxParcelDelay
                : requestedDelay;

        var stepMs = Math.Max(1L, (long)_parcelStep.TotalMilliseconds);
        var requestedMs = (long)Math.Ceiling(clampedDelay.TotalMilliseconds);
        var buckets = Math.Max(1L, (long)Math.Ceiling((double)requestedMs / stepMs));
        var parcelTtlMs = buckets * stepMs;
        var parcelSeconds = Math.Max(1L, (long)Math.Ceiling(parcelTtlMs / 1000.0));

        var retryExchange = $"{_options.ExchangeName}.retry";
        var cacheKey = $"{parcelSeconds}s:{originalRoutingKey}";
        var queueName = $"{retryExchange}.{parcelSeconds}s.{originalRoutingKey}";
        var retryRoutingKey = $"retry.{parcelSeconds}s.{originalRoutingKey}";

        if (_declaredRetryRoutes.TryGetValue(cacheKey, out var cachedRoute))
        {
            //LogRetryParcelCache(cacheKey, queueName, cachedRoute, parcelTtlMs, wasCreated: false);
            return (retryExchange, cachedRoute);
        }

        await _parcelLock.WaitAsync(cancellationToken);
        try
        {
            if (_declaredRetryRoutes.TryGetValue(cacheKey, out cachedRoute))
            {
                //LogRetryParcelCache(cacheKey, queueName, cachedRoute, parcelTtlMs, wasCreated: false);
                return (retryExchange, cachedRoute);
            }

            await channel.ExchangeDeclareAsync(
                exchange: retryExchange,
                type: ExchangeType.Direct,
                durable: true,
                autoDelete: false,
                cancellationToken: cancellationToken);

            // Dead-letter expired retry messages back to the main exchange with the original routing key.
            var queueArgs = new Dictionary<string, object?>
            {
                ["x-message-ttl"] = parcelTtlMs,
                ["x-dead-letter-exchange"] = _options.ExchangeName,
                ["x-dead-letter-routing-key"] = originalRoutingKey
            };

            await channel.QueueDeclareAsync(
                queue: queueName,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: queueArgs,
                cancellationToken: cancellationToken);

            await channel.QueueBindAsync(
                queue: queueName,
                exchange: retryExchange,
                routingKey: retryRoutingKey,
                cancellationToken: cancellationToken);

            _declaredRetryRoutes[cacheKey] = retryRoutingKey;
            //LogRetryParcelCache(cacheKey, queueName, retryRoutingKey, parcelTtlMs, wasCreated: true);
            return (retryExchange, retryRoutingKey);
        }
        finally
        {
            _parcelLock.Release();
        }
    }

    private async Task SendToDeadLetterAsync<T>(
        IChannel channel,
        MessageEnvelope<T> envelope,
        string routingKey,
        DeadLetterOrigin origin,
        string? reason,
        CancellationToken cancellationToken)
    {
        envelope.Status = MessageStatus.DeadLettered;
        if (_retryAttemptTracker is not null)
        {
            await _retryAttemptTracker.ResetAsync(envelope.MessageId, envelope.TenantId, cancellationToken);
        }

        var dlqBody = _serializer.Serialize(envelope);
        var dlqProps = new BasicProperties
        {
            Persistent = true,
            MessageId = envelope.MessageId.ToString(),
            CorrelationId = envelope.CorrelationId
        };

        await channel.BasicPublishAsync(
            exchange: _options.DeadLetterExchangeName,
            routingKey: routingKey,
            mandatory: false,
            basicProperties: dlqProps,
            body: dlqBody,
            cancellationToken: cancellationToken).ConfigureAwait(false);

        var callback = _serviceProvider?
            .GetService<IOptionsMonitor<RabbitMqDeadLetterOptions<T>>>()?
            .CurrentValue
            .OnDeadLetter;

        if (callback is null)
        {
            return;
        }

        var context = new DeadLetterContext<T>(
            Envelope: envelope,
            Origin: origin,
            Reason: reason,
            AttemptCount: envelope.AttemptCount);

        // Invoke registered extension callback in all dead-letter paths without breaking consumer ack flow.
        try
        {
            await callback(context, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _ = ex;
        }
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

    #region [ LogRetryParcelCache ]
    /// <summary>
    /// Temporary diagnostic helper used only during testing to inspect retry parcel creation, reuse, and cache state.
    /// Remove or keep disabled outside test runs.
    /// </summary>
    /// <param name="cacheKey">Cache lookup key formatted as "{seconds}s:{originalRoutingKey}".</param>
    /// <param name="queueName">Declared or targeted RabbitMQ retry queue name.</param>
    /// <param name="retryRoutingKey">Routing key bound to the retry queue on the retry exchange.</param>
    /// <param name="parcelTtlMs">Effective time-to-live in milliseconds configured for the retry parcel.</param>
    /// <param name="wasCreated">True if the parcel was newly declared; false if reused from cache.</param>
    private void LogRetryParcelCache(string cacheKey, string queueName, string retryRoutingKey, long parcelTtlMs, bool wasCreated)
    {
        var actionLabel = wasCreated ? "CREATED" : "REUSED";
        var snapshot = string.Join(
            " | ",
            _declaredRetryRoutes.Select(kvp => $"{kvp.Key} => {kvp.Value}"));

        Console.WriteLine(
            $"[RetryParcel {actionLabel}] Key='{cacheKey}', Queue='{queueName}', TtlMs={parcelTtlMs} | CacheEntries ({_declaredRetryRoutes.Count}): [{snapshot}]");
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
        _parcelLock.Dispose();
        _consumerCts?.Dispose();
    }
    #endregion
}