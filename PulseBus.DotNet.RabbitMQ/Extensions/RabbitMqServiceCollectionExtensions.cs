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
    /// <summary>
    /// Registers RabbitMQ publisher and consumer services along with optional webhook and retry tracker dependencies.
    /// </summary>
    public static IServiceCollection AddPulseBusRabbitMq(
        this IServiceCollection services,
        Action<RabbitMqOptions> configureOptions,
        TimeSpan? parcelStep = null,
        TimeSpan? maxParcelDelay = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configureOptions);

        services.Configure(configureOptions);
        services.AddSingleton<IMessageSerializer, JsonMessageSerializer>();

        services.AddSingleton<RabbitMqConnectionProvider>(sp =>
        {
            // Pass IOptions<RabbitMqOptions> directly to match RabbitMqConnectionProvider's constructor signature.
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

            // Optional services: Webhook channel requires IWebhookDispatcher; Redis tracking uses IRetryAttemptTracker.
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
}