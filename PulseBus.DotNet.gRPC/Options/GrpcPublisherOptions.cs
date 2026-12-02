namespace PulseBus.DotNet.Grpc.Options;

/// <summary>
/// Configuration options for the gRPC transport publisher.
/// </summary>
public sealed class GrpcPublisherOptions
{
    /// <summary>
    /// Gets or sets the maximum wait time per gRPC call attempt before timing out.
    /// Defaults to 1 minute.
    /// </summary>
    public TimeSpan CallTimeout { get; set; } = TimeSpan.FromMinutes(1);
}