using Confluent.Kafka;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Kafka.Consuming;
using PulseBus.DotNet.Kafka.Mapping;
using PulseBus.DotNet.Kafka.Options;
using PulseBus.DotNet.Kafka.Publishing;

namespace PulseBus.DotNet.Kafka.DependencyInjection;

public static class ServiceCollectionExtensions
{
    #region [ AddPulseBusKafkaCore ]
    public static IServiceCollection AddPulseBusKafkaCore(
        this IServiceCollection services,
        IConfiguration? configuration = null,
        Action<KafkaOptions>? configureOptions = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        var optionsBuilder = services.AddOptions<KafkaOptions>();
        if (configuration is not null)
        {
            optionsBuilder.Bind(configuration.GetSection(KafkaOptions.SectionName));
        }

        if (configureOptions is not null)
        {
            optionsBuilder.Configure(configureOptions);
        }

        services.TryAddSingleton<KafkaEnvelopeMapper>();
        return services;
    }
    #endregion

    #region [ AddPulseBusKafkaProducer ]
    public static IServiceCollection AddPulseBusKafkaProducer(
        this IServiceCollection services,
        IConfiguration? configuration = null,
        Action<KafkaOptions>? configureKafkaOptions = null,
        Action<KafkaProducerOptions>? configureProducerOptions = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddPulseBusKafkaCore(configuration, configureKafkaOptions);

        var producerOptionsBuilder = services.AddOptions<KafkaProducerOptions>();
        if (configuration is not null)
        {
            producerOptionsBuilder.Bind(configuration.GetSection(KafkaProducerOptions.SectionName));
        }

        if (configureProducerOptions is not null)
        {
            producerOptionsBuilder.Configure(configureProducerOptions);
        }

        services.TryAddSingleton<IProducer<string, byte[]>>(sp =>
        {
            var kafka = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
            var producer = sp.GetRequiredService<IOptions<KafkaProducerOptions>>().Value;

            return BuildKafkaProducer(kafka, producer);
        });

        services.TryAddSingleton<IMessagePublisher, KafkaMessagePublisher>();
        return services;
    }
    #endregion

    #region [ AddPulseBusKafkaConsumer ]
    public static IServiceCollection AddPulseBusKafkaConsumer(
        this IServiceCollection services,
        KafkaEnvelopeDispatchDelegate dispatchDelegate,
        IConfiguration? configuration = null,
        Action<KafkaOptions>? configureKafkaOptions = null,
        Action<KafkaConsumerOptions>? configureConsumerOptions = null,
        Action<KafkaProducerOptions>? configureDlqProducerOptions = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dispatchDelegate);

        services.AddPulseBusKafkaCore(configuration, configureKafkaOptions);

        var producerOptionsBuilder = services.AddOptions<KafkaProducerOptions>();
        if (configuration is not null)
        {
            producerOptionsBuilder.Bind(configuration.GetSection(KafkaProducerOptions.SectionName));
        }

        if (configureDlqProducerOptions is not null)
        {
            producerOptionsBuilder.Configure(configureDlqProducerOptions);
        }

        var consumerOptionsBuilder = services.AddOptions<KafkaConsumerOptions>();
        if (configuration is not null)
        {
            consumerOptionsBuilder.Bind(configuration.GetSection(KafkaConsumerOptions.SectionName));
        }

        if (configureConsumerOptions is not null)
        {
            consumerOptionsBuilder.Configure(configureConsumerOptions);
        }

        services.TryAddSingleton<IProducer<string, byte[]>>(sp =>
        {
            var kafka = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
            var producer = sp.GetRequiredService<IOptions<KafkaProducerOptions>>().Value;

            return BuildKafkaProducer(kafka, producer);
        });

        services.TryAddSingleton<IConsumer<string, byte[]>>(sp =>
        {
            var kafka = sp.GetRequiredService<IOptions<KafkaOptions>>().Value;
            var consumer = sp.GetRequiredService<IOptions<KafkaConsumerOptions>>().Value;

            var config = new ConsumerConfig
            {
                BootstrapServers = kafka.BootstrapServers,
                ClientId = kafka.ClientId,
                GroupId = consumer.GroupId,
                AutoOffsetReset = consumer.AutoOffsetReset,
                EnableAutoCommit = false
            };

            return new ConsumerBuilder<string, byte[]>(config).Build();
        });

        services.TryAddSingleton(dispatchDelegate);
        services.AddHostedService<KafkaConsumerWorker>();
        return services;
    }
    #endregion

    #region [ Helpers ]
    private static IProducer<string, byte[]> BuildKafkaProducer(
        KafkaOptions kafka,
        KafkaProducerOptions producer)
    {
        var config = new ProducerConfig
        {
            BootstrapServers = kafka.BootstrapServers,
            ClientId = kafka.ClientId,
            Acks = producer.Acks,
            EnableIdempotence = producer.EnableIdempotence,
            MessageTimeoutMs = producer.MessageTimeoutMs
        };

        return new ProducerBuilder<string, byte[]>(config).Build();
    }
    #endregion
}