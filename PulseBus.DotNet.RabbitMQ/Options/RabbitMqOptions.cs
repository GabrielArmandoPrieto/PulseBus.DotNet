namespace PulseBus.DotNet.RabbitMQ.Options;

// Connection and topology settings for the RabbitMQ transport adapter.
public sealed class RabbitMqOptions
{
    public const string SectionName = "PulseBus:RabbitMQ";

    #region [ Properties ]
    public string HostName { get; set; } = "localhost";

    public int Port { get; set; } = 5672;

    public string UserName { get; set; } = "guest";

    public string Password { get; set; } = "guest";

    public string VirtualHost { get; set; } = "/";

    public string ExchangeName { get; set; } = "pulsebus.topic";

    public string ExchangeType { get; set; } = "topic";

    public string DeadLetterExchangeName { get; set; } = "pulsebus.dlx";
    #endregion
}