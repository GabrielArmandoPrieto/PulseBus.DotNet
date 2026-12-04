using System.Text.Json;
using Confluent.Kafka;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Kafka.Mapping;
using PulseBus.DotNet.Kafka.Options;

namespace PulseBus.DotNet.Kafka.Consuming;

public delegate Task<MessageHandlingResult> KafkaEnvelopeDispatchDelegate(
    ConsumeResult<string, byte[]> consumeResult,
    IServiceProvider serviceProvider,
    CancellationToken cancellationToken);

public sealed class KafkaConsumerWorker : BackgroundService
{
    #region [ Properties ]
    private readonly IConsumer<string, byte[]> _consumer;
    private readonly IProducer<string, byte[]> _dlqProducer;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly KafkaEnvelopeMapper _mapper;
    private readonly KafkaConsumerOptions _consumerOptions;
    private readonly KafkaEnvelopeDispatchDelegate _dispatchDelegate;
    private readonly ILogger<KafkaConsumerWorker> _logger;
    #endregion

    #region [ Constructor ]
    public KafkaConsumerWorker(
        IConsumer<string, byte[]> consumer,
        IProducer<string, byte[]> dlqProducer,
        IServiceScopeFactory scopeFactory,
        KafkaEnvelopeMapper mapper,
        IOptions<KafkaConsumerOptions> consumerOptions,
        KafkaEnvelopeDispatchDelegate dispatchDelegate,
        ILogger<KafkaConsumerWorker> logger)
    {
        _consumer = consumer ?? throw new ArgumentNullException(nameof(consumer));
        _dlqProducer = dlqProducer ?? throw new ArgumentNullException(nameof(dlqProducer));
        _scopeFactory = scopeFactory ?? throw new ArgumentNullException(nameof(scopeFactory));
        _mapper = mapper ?? throw new ArgumentNullException(nameof(mapper));
        _consumerOptions = consumerOptions?.Value ?? throw new ArgumentNullException(nameof(consumerOptions));
        _dispatchDelegate = dispatchDelegate ?? throw new ArgumentNullException(nameof(dispatchDelegate));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }
    #endregion

    #region [ ExecuteAsync ]
    protected override Task ExecuteAsync(CancellationToken stoppingToken)
        => Task.Run(() => ConsumeLoopAsync(stoppingToken), stoppingToken);
    #endregion

    #region [ ConsumeLoopAsync ]
    private async Task ConsumeLoopAsync(CancellationToken stoppingToken)
    {
        if (_consumerOptions.Topics.Count == 0)
        {
            _logger.LogWarning("KafkaConsumerWorker started with no subscribed topics.");
            return;
        }

        _consumer.Subscribe(_consumerOptions.Topics);
        _logger.LogInformation(
            "KafkaConsumerWorker subscribed to topics: {Topics} (GroupId={GroupId}).",
            string.Join(", ", _consumerOptions.Topics),
            _consumerOptions.GroupId);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ConsumeResult<string, byte[]>? consumeResult = null;

                try
                {
                    consumeResult = _consumer.Consume(stoppingToken);
                    if (consumeResult?.Message is null)
                    {
                        continue;
                    }

                    await ProcessMessageWithRetriesAsync(consumeResult, stoppingToken);
                    _consumer.Commit(consumeResult);
                }
                catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
                {
                    break;
                }
                catch (ConsumeException ex)
                {
                    _logger.LogError(
                        ex,
                        "Kafka consume error (Code={ErrorCode}, Reason={Reason}). Consumer loop remains active.",
                        ex.Error.Code,
                        ex.Error.Reason);

                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                }
                catch (Exception ex)
                {
                    _logger.LogError(
                        ex,
                        "Unexpected error in Kafka consumer loop (Topic={Topic}, Partition={Partition}, Offset={Offset}). Consumer loop remains active.",
                        consumeResult?.Topic ?? "unknown",
                        consumeResult?.Partition.Value ?? -1,
                        consumeResult?.Offset.Value ?? -1);

                    await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Graceful shutdown.
        }
        finally
        {
            try
            {
                _consumer.Close();
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Error while closing Kafka consumer during shutdown.");
            }
        }
    }
    #endregion

    #region [ ProcessMessageWithRetriesAsync ]
    private async Task ProcessMessageWithRetriesAsync(
        ConsumeResult<string, byte[]> consumeResult,
        CancellationToken stoppingToken)
    {
        var maxAttempts = Math.Max(1, _consumerOptions.MaxRetryAttempts);

        for (var attempt = 1; attempt <= maxAttempts; attempt++)
        {
            MessageHandlingResult result;

            try
            {
                await using var scope = _scopeFactory.CreateAsyncScope();
                result = await _dispatchDelegate(consumeResult, scope.ServiceProvider, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                throw;
            }
            catch (TimeoutException ex)
            {
                _logger.LogWarning(
                    ex,
                    "Timeout processing Kafka message on Topic={Topic}, Offset={Offset} (Attempt {Attempt}/{MaxAttempts}).",
                    consumeResult.Topic,
                    consumeResult.Offset.Value,
                    attempt,
                    maxAttempts);

                result = MessageHandlingResult.Retry(retryAfter: TimeSpan.FromSeconds(1));
            }
            catch (Exception ex)
            {
                _logger.LogError(
                    ex,
                    "Unhandled exception processing Kafka message on Topic={Topic}, Offset={Offset} (Attempt {Attempt}/{MaxAttempts}).",
                    consumeResult.Topic,
                    consumeResult.Offset.Value,
                    attempt,
                    maxAttempts);

                result = MessageHandlingResult.Retry(retryAfter: TimeSpan.FromSeconds(1));
            }

            if (result.Outcome == HandlingOutcome.Succeeded)
            {
                return;
            }

            if (result.Outcome == HandlingOutcome.DeadLetter)
            {
                await RouteToDeadLetterTopicAsync(
                    consumeResult,
                    result.Reason,
                    attempt,
                    DeadLetterOrigin.ConsumerRejected,
                    stoppingToken);
                return;
            }

            if (attempt < maxAttempts)
            {
                var delay = result.RetryAfter ?? TimeSpan.FromSeconds(1);
                if (delay > TimeSpan.Zero)
                {
                    await Task.Delay(delay, stoppingToken);
                }
            }
            else
            {
                await RouteToDeadLetterTopicAsync(
                    consumeResult,
                    result.Reason ?? $"Retry attempts exhausted ({maxAttempts}).",
                    attempt,
                    DeadLetterOrigin.RetryExhausted,
                    stoppingToken);
            }
        }
    }
    #endregion

    #region [ RouteToDeadLetterTopicAsync ]
    private async Task RouteToDeadLetterTopicAsync(
        ConsumeResult<string, byte[]> consumeResult,
        string? reason,
        int attemptCount,
        DeadLetterOrigin origin,
        CancellationToken stoppingToken)
    {
        await InvokeDeadLetterCallbackAsync(consumeResult, reason, attemptCount, origin, stoppingToken);

        if (string.IsNullOrWhiteSpace(_consumerOptions.DeadLetterTopicSuffix))
        {
            return;
        }

        var dlqTopic = $"{consumeResult.Topic}{_consumerOptions.DeadLetterTopicSuffix}";

        try
        {
            await _dlqProducer.ProduceAsync(
                dlqTopic,
                new Message<string, byte[]>
                {
                    Key = consumeResult.Message.Key,
                    Value = consumeResult.Message.Value,
                    Headers = consumeResult.Message.Headers
                },
                stoppingToken);

            _logger.LogWarning(
                "Routed Kafka message from {Topic} (Offset={Offset}) to DLQ topic {DlqTopic}. Reason: {Reason}",
                consumeResult.Topic,
                consumeResult.Offset.Value,
                dlqTopic,
                reason ?? "none");
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Failed to publish message to DLQ topic {DlqTopic} from {Topic} (Offset={Offset}).",
                dlqTopic,
                consumeResult.Topic,
                consumeResult.Offset.Value);
        }
    }
    #endregion

    #region [ InvokeDeadLetterCallbackAsync ]
    private async Task InvokeDeadLetterCallbackAsync(
        ConsumeResult<string, byte[]> consumeResult,
        string? reason,
        int attemptCount,
        DeadLetterOrigin origin,
        CancellationToken stoppingToken)
    {
        try
        {
            var envelope = _mapper.ToMessageEnvelope<JsonElement>(consumeResult.Message);
            if (envelope is null)
            {
                return;
            }

            await using var scope = _scopeFactory.CreateAsyncScope();
            var dlqOptions = scope.ServiceProvider.GetService<IOptions<KafkaDeadLetterOptions<JsonElement>>>()?.Value;
            if (dlqOptions?.OnDeadLetter is not null)
            {
                var context = new DeadLetterContext<JsonElement>(
                    Envelope: envelope,
                    Origin: origin,
                    Reason: reason,
                    AttemptCount: attemptCount);

                await dlqOptions.OnDeadLetter(context, stoppingToken);
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(
                ex,
                "Error invoking Kafka dead-letter callback for Topic={Topic}, Offset={Offset}.",
                consumeResult.Topic,
                consumeResult.Offset.Value);
        }
    }
    #endregion
}