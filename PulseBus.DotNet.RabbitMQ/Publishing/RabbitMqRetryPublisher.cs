using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using RabbitMQ.Client;
using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;

namespace PulseBus.DotNet.RabbitMQ.Publishing;

public sealed record RetryParcel(
    string Key,
    string QueueName,
    string RoutingKey,
    TimeSpan Ttl);

public sealed class RabbitMqRetryOptions
{
    #region [ Properties ]
    public required string MainExchangeName { get; init; }
    public required string RetryExchangeName { get; init; }
    public required string DeadLetterExchangeName { get; init; } 

    /// <summary>
    /// Step size used to bucket requested delays into shared TTL queues (e.g., 5s groups 12s and 15s into a 15s parcel).
    /// </summary>
    public TimeSpan ParcelStep { get; init; } = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Upper bound allowed per retry hop to prevent unbounded wait times in the broker.
    /// </summary>
    public TimeSpan MaxDelay { get; init; } = TimeSpan.FromMinutes(2);

    public JsonSerializerOptions SerializerOptions { get; init; } = new(JsonSerializerDefaults.Web);
    #endregion
}

public sealed class RabbitMqRetryPublisher : IRabbitMqRetryPublisher, IDisposable
{
    private readonly IChannel _channel;
    private readonly RabbitMqRetryOptions _options;
    private readonly IServiceProvider? _serviceProvider;
    private readonly ConcurrentDictionary<string, RetryParcel> _parcels = new();
    private readonly SemaphoreSlim _topologyLock = new(1, 1);
    private bool _disposed;

    #region [ Constructor ]
    public RabbitMqRetryPublisher(
    IChannel channel,
    RabbitMqRetryOptions options,
    IServiceProvider? serviceProvider = null)
    {
        _channel = channel ?? throw new ArgumentNullException(nameof(channel));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _serviceProvider = serviceProvider;

        if (_options.ParcelStep <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(options.ParcelStep), "ParcelStep must be greater than zero.");
        }

        if (_options.MaxDelay < _options.ParcelStep)
        {
            throw new ArgumentOutOfRangeException(nameof(options.MaxDelay), "MaxDelay must be greater than or equal to ParcelStep.");
        }
    }
    #endregion

    #region [ PublishRetryAsync ]
    public async Task PublishRetryAsync<TPayload>(
        MessageEnvelope<TPayload> envelope,
        string routingKey,
        TimeSpan delay,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentException.ThrowIfNullOrWhiteSpace(routingKey);

        var parcel = await GetOrCreateParcelAsync(delay, routingKey, cancellationToken);

        var properties = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json",
            MessageId = envelope.MessageId.ToString(),
            CorrelationId = envelope.CorrelationId,
            Headers = new Dictionary<string, object?>
            {
                ["x-original-routing-key"] = routingKey,
                ["x-retry-parcel"] = parcel.Key,
                ["x-requested-delay-ms"] = (long)Math.Max(0, delay.TotalMilliseconds)
            }
        };

        // Route the message to the retry exchange using the parcel's routing key so the broker holds it until its TTL expires.
        await PublishToExchangeAsync(
            _options.RetryExchangeName,
            parcel.RoutingKey,
            envelope,
            properties,
            cancellationToken);
    }
    #endregion

    #region [ PublishDeadLetterAsync ]
    public async Task PublishDeadLetterAsync<TPayload>(
        MessageEnvelope<TPayload> envelope,
        string routingKey,
        CancellationToken cancellationToken = default)
    {
        await PublishDeadLetterAsync(
            envelope,
            routingKey,
            onDeadLetter: null,
            origin: DeadLetterOrigin.ConsumerRejected,
            reason: null,
            cancellationToken);
    }

    public async Task PublishDeadLetterAsync<TPayload>(
        MessageEnvelope<TPayload> envelope,
        string routingKey,
        OnDeadLetterAsync<TPayload>? onDeadLetter,
        DeadLetterOrigin origin = DeadLetterOrigin.ConsumerRejected,
        string? reason = null,
        CancellationToken cancellationToken = default)
    {
        ObjectDisposedException.ThrowIf(_disposed, this);
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentException.ThrowIfNullOrWhiteSpace(routingKey);

        var properties = new BasicProperties
        {
            Persistent = true,
            ContentType = "application/json",
            MessageId = envelope.MessageId.ToString(),
            CorrelationId = envelope.CorrelationId
        };

        await PublishToExchangeAsync(
            _options.DeadLetterExchangeName,
            routingKey,
            envelope,
            properties,
            cancellationToken).ConfigureAwait(false);

        var configuredCallback = _serviceProvider?
            .GetService<IOptionsMonitor<RabbitMqDeadLetterOptions<TPayload>>>()?
            .CurrentValue
            .OnDeadLetter;

        var effectiveCallback = onDeadLetter ?? configuredCallback;
        if (effectiveCallback is null)
        {
            return;
        }

        var context = new DeadLetterContext<TPayload>(
            Envelope: envelope,
            Origin: origin,
            Reason: reason,
            AttemptCount: envelope.AttemptCount);

        // Invoke caller hook after broker dispatch without failing the publish operation on hook errors.
        try
        {
            await effectiveCallback(context, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            // Keep broker publish resilient if an external audit/DB callback fails.
            _ = ex;
        }
    }
    #endregion

    #region [ GetOrCreateParcelAsync ]
    private async Task<RetryParcel> GetOrCreateParcelAsync(
        TimeSpan requestedDelay,
        string targetRoutingKey,
        CancellationToken cancellationToken)
    {
        var clampedDelay = requestedDelay <= TimeSpan.Zero
            ? _options.ParcelStep
            : requestedDelay > _options.MaxDelay
                ? _options.MaxDelay
                : requestedDelay;

        var stepMs = (long)_options.ParcelStep.TotalMilliseconds;
        var requestedMs = (long)Math.Ceiling(clampedDelay.TotalMilliseconds);
        var bucketCount = Math.Max(1, (long)Math.Ceiling((double)requestedMs / stepMs));
        var parcelTtl = TimeSpan.FromMilliseconds(bucketCount * stepMs);
        var parcelSeconds = (long)Math.Ceiling(parcelTtl.TotalSeconds);

        // Scope the parcel key by both TTL bucket and target routing key so dead-letter routing returns to the exact origin category.
        var parcelKey = $"parcel.{parcelSeconds}s.{targetRoutingKey}";
        var queueName = $"q.retry.{parcelSeconds}s.{targetRoutingKey}";
        var retryRoutingKey = $"retry.{parcelSeconds}s.{targetRoutingKey}";

        if (_parcels.TryGetValue(parcelKey, out var existing))
        {
            return existing;
        }

        await _topologyLock.WaitAsync(cancellationToken);
        try
        {
            if (_parcels.TryGetValue(parcelKey, out existing))
            {
                return existing;
            }

            await _channel.ExchangeDeclareAsync(
                exchange: _options.RetryExchangeName,
                type: ExchangeType.Direct,
                durable: true,
                autoDelete: false,
                cancellationToken: cancellationToken);

            // Configure queue-level TTL and dead-letter routing back to the main exchange upon expiration.
            var queueArgs = new Dictionary<string, object?>
            {
                ["x-message-ttl"] = (long)parcelTtl.TotalMilliseconds,
                ["x-dead-letter-exchange"] = _options.MainExchangeName,
                ["x-dead-letter-routing-key"] = targetRoutingKey
            };

            await _channel.QueueDeclareAsync(
                queue: queueName,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: queueArgs,
                cancellationToken: cancellationToken);

            await _channel.QueueBindAsync(
                queue: queueName,
                exchange: _options.RetryExchangeName,
                routingKey: retryRoutingKey,
                cancellationToken: cancellationToken);

            var created = new RetryParcel(parcelKey, queueName, retryRoutingKey, parcelTtl);
            _parcels[parcelKey] = created;
            return created;
        }
        finally
        {
            _topologyLock.Release();
        }
    }
    #endregion

    #region [ PublishToExchangeAsync ]
        private async Task PublishToExchangeAsync<TPayload>(
        string exchangeName,
        string routingKey,
        MessageEnvelope<TPayload> envelope,
        BasicProperties properties,
        CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(exchangeName);

        var json = JsonSerializer.Serialize(envelope, _options.SerializerOptions);
        var body = Encoding.UTF8.GetBytes(json);

        await _channel.BasicPublishAsync(
            exchange: exchangeName,
            routingKey: routingKey,
            mandatory: false,
            basicProperties: properties,
            body: body,
            cancellationToken: cancellationToken);
    }
    #endregion

    #region [ Dispose ]
    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _topologyLock.Dispose();
        _disposed = true;
    } 
    #endregion
}