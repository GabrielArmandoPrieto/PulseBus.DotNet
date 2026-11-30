using Microsoft.Extensions.Options;
using PulseBus.DotNet.RabbitMQ.Connection;
using PulseBus.DotNet.RabbitMQ.Options;

namespace PulseBus.DotNet.Playground.Common
{
    public static class PlaygroundCommon
    {
        #region [ GetRabittOptions ]
        public static RabbitMqConnectionProvider GetRabittProvider()
        {
            var options = Options.Create(new RabbitMqOptions
            {
                HostName = "localhost",
                Port = 5672,
                UserName = "guest",
                Password = "guest",
                VirtualHost = "/",
                ExchangeName = "pulsebus.topic",
                ExchangeType = "topic"
            });

            return new RabbitMqConnectionProvider(options);
        }
        #endregion
    }
}
