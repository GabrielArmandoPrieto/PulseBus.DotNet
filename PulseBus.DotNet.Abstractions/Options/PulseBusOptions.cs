namespace PulseBus.DotNet.Abstractions.Options;

public sealed class PulseBusOptions
{
    public string ServiceName { get; set; } = "PulseBus.Service";
    public int MaxRetryAttempts { get; set; } = 3;
}