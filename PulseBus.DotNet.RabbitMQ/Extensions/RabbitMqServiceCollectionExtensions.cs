using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Options;
using PulseBus.DotNet.Abstractions.Retries;
using PulseBus.DotNet.Abstractions.Serialization;
using PulseBus.DotNet.Abstractions.Webhooks;
using PulseBus.DotNet.RabbitMQ.Connection;
using PulseBus.DotNet.RabbitMQ.Consuming;
using PulseBus.DotNet.RabbitMQ.Options;
using PulseBus.DotNet.RabbitMQ.Publishing;

namespace PulseBus.DotNet.RabbitMQ.Extensions;

public static class RabbitMqServiceCollectionExtensions
{
    #region [ AddPulseBusRabbitMq ]
    /// <summary>
    /// Registers RabbitMQ publisher and consumer services using programmatic configuration.
    /// </summary>
    public static IServiceCollection AddPulseBusRabbitMq(
        this IServiceCollection services,
        Action<RabbitMqOptions> configureOptions,
        TimeSpan? parcelStep = null,
        TimeSpan? maxParcelDelay = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configureOptions);

        return services.AddPulseBusRabbitMq(
            configuration: null,
            configureOptions: configureOptions,
            parcelStep: parcelStep,
            maxParcelDelay: maxParcelDelay);
    }

    /// <summary>
    /// Registers RabbitMQ publisher and consumer services binding from <see cref="RabbitMqOptions.SectionName"/>
    /// ("PulseBus:RabbitMQ") with optional programmatic overrides.
    /// </summary>
    public static IServiceCollection AddPulseBusRabbitMq(
        this IServiceCollection services,
        IConfiguration? configuration,
        Action<RabbitMqOptions>? configureOptions = null,
        TimeSpan? parcelStep = null,
        TimeSpan? maxParcelDelay = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        if (configuration is null && configureOptions is null)
        {
            throw new ArgumentException(
                $"Either {nameof(configuration)} or {nameof(configureOptions)} must be provided.");
        }

        var optionsBuilder = services.AddOptions<RabbitMqOptions>();

        if (configuration is not null)
        {
            optionsBuilder.Bind(configuration.GetSection(RabbitMqOptions.SectionName));
        }

        if (configureOptions is not null)
        {
            optionsBuilder.Configure(configureOptions);
        }

        services.AddSingleton<IMessageSerializer, JsonMessageSerializer>();

        services.AddSingleton<RabbitMqConnectionProvider>(sp =>
        {
            var optionsMonitor = sp.GetRequiredService<IOptions<RabbitMqOptions>>();
            return new RabbitMqConnectionProvider(optionsMonitor);
        });

        services.AddSingleton<IMessagePublisher>(sp =>
        {
            var provider = sp.GetRequiredService<RabbitMqConnectionProvider>();
            var serializer = sp.GetRequiredService<IMessageSerializer>();
            return new RabbitMqMessagePublisher(provider, serializer);
        });

        services.AddSingleton<RabbitMqMessageConsumer>(sp =>
        {
            var provider = sp.GetRequiredService<RabbitMqConnectionProvider>();
            var serializer = sp.GetRequiredService<IMessageSerializer>();
            var retryPolicy = sp.GetRequiredService<IOptions<RetryPolicy>>();

            var webhookDispatcher = sp.GetService<IWebhookDispatcher>();
            var retryTracker = sp.GetService<IRetryAttemptTracker>();

            return new RabbitMqMessageConsumer(
                provider,
                serializer,
                retryPolicy,
                webhookDispatcher,
                retryTracker,
                parcelStep,
                maxParcelDelay);
        });

        services.AddSingleton<IMessageConsumer>(sp => sp.GetRequiredService<RabbitMqMessageConsumer>());
        services.AddSingleton<IMessageSubscriber>(sp => sp.GetRequiredService<RabbitMqMessageConsumer>());

        return services;
    }
    #endregion
}