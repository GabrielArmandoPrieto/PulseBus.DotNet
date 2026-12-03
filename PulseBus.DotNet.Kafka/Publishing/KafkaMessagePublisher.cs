using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Kafka.Mapping;
using PulseBus.DotNet.Kafka.Options;

namespace PulseBus.DotNet.Kafka.Publishing;

public sealed class KafkaMessagePublisher : IMessagePublisher
{
    #region [ Properties ]
    private readonly IProducer<string, byte[]> _producer;
    private readonly KafkaEnvelopeMapper _mapper;
    private readonly KafkaOptions _kafkaOptions;
    private readonly ILogger<KafkaMessagePublisher> _logger;
    #endregion

    #region [ Constructor ]
        public KafkaMessagePublisher(
        IProducer<string, byte[]> producer,
        KafkaEnvelopeMapper mapper,
        IOptions<KafkaOptions> kafkaOptions,
        ILogger<KafkaMessagePublisher> logger)
    {
        _producer = producer ?? throw new ArgumentNullException(nameof(producer));
        _mapper = mapper ?? throw new ArgumentNullException(nameof(mapper));
        _kafkaOptions = kafkaOptions?.Value ?? throw new ArgumentNullException(nameof(kafkaOptions));
        _logger = logger ?? throw new ArgumentNullException(nameof(logger));
    }
    #endregion

    #region [ PublishAsync ]
    public async Task PublishAsync<T>(
        MessageEnvelope<T> envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var baseTopic = string.IsNullOrWhiteSpace(envelope.Category)
            ? "pulsebus.events"
            : envelope.Category;

        var topic = string.IsNullOrWhiteSpace(_kafkaOptions.TopicPrefix)
            ? baseTopic
            : $"{_kafkaOptions.TopicPrefix}.{baseTopic}";

        var kafkaMessage = _mapper.ToKafkaMessage(envelope);

        try
        {
            await _producer.ProduceAsync(topic, kafkaMessage, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _logger.LogWarning(
                "Kafka publish cancelled for MessageId={MessageId}, CorrelationId={CorrelationId}, Topic={Topic}.",
                envelope.MessageId,
                envelope.CorrelationId,
                topic);
            throw;
        }
        catch (ProduceException<string, byte[]> ex)
        {
            _logger.LogError(
                ex,
                "Kafka produce failed (Code={ErrorCode}, IsTimeout={IsTimeout}) for MessageId={MessageId}, CorrelationId={CorrelationId}, Topic={Topic}.",
                ex.Error.Code,
                ex.Error.IsLocalError && ex.Error.Code == ErrorCode.Local_TimedOut,
                envelope.MessageId,
                envelope.CorrelationId,
                topic);
            throw;
        }
    } 
    #endregion
}