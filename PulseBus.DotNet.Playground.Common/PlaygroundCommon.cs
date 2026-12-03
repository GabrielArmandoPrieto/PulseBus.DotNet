using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.RabbitMQ.Connection;
using PulseBus.DotNet.RabbitMQ.Options;

namespace PulseBus.DotNet.Playground.Common;

public static class PlaygroundCommon
{
    #region [ GetRabittOptions ]
    public static RabbitMqConnectionProvider GetRabittProvider(
        IConfiguration? configuration = null,
        Action<RabbitMqOptions>? configureOptions = null)
    {
        var rabbitMqOptions = new RabbitMqOptions
        {
            HostName = "localhost",
            Port = 5672,
            UserName = "guest",
            Password = "guest",
            VirtualHost = "/",
            ExchangeName = "pulsebus.topic",
            ExchangeType = "topic"
        };

        if (configuration is not null)
        {
            configuration
                .GetSection(RabbitMqOptions.SectionName)
                .Bind(rabbitMqOptions);
        }

        configureOptions?.Invoke(rabbitMqOptions);

        return new RabbitMqConnectionProvider(Options.Create(rabbitMqOptions));
    }
    #endregion
}