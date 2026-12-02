
using PulseBus.DotNet.Abstractions.Channels;

namespace PulseBus.DotNet.Grpc.Options;

public sealed class GrpcClientOptions
{
    public const string SectionName = "PulseBus:Grpc:Client";

    #region [ Properties ]
    /// <summary>
    /// Shared channel type defined in PulseBus.DotNet.Abstractions (e.g., Tcp or Webhook).
    /// </summary>
    public ChannelType ChannelType { get; set; } = ChannelType.Tcp;

    /// <summary>
    /// Target gRPC server or webhook endpoint URI (e.g., "https://localhost:7001" or "http://localhost:5000").
    /// </summary>
    public string Address { get; set; } = string.Empty;

    /// <summary>
    /// Optional relative path when ChannelType is Webhook (e.g., "/pulsebus/webhook").
    /// </summary>
    public string? WebhookPath { get; set; }

    /// <summary>
    /// Optional shared secret or signature header value for Webhook deliveries.
    /// </summary>
    public string? WebhookSignature { get; set; }

    /// <summary>
    /// Default per-call timeout applied as a gRPC deadline when none is explicitly passed.
    /// </summary>
    public TimeSpan DefaultTimeout { get; set; } = TimeSpan.FromSeconds(15);

    /// <summary>
    /// Maximum size in bytes for incoming gRPC messages. Null uses the client default.
    /// </summary>
    public int? MaxReceiveMessageSizeBytes { get; set; }

    /// <summary>
    /// Maximum size in bytes for outgoing gRPC messages. Null uses the client default.
    /// </summary>
    public int? MaxSendMessageSizeBytes { get; set; }

    /// <summary>
    /// Enables HTTP/2 unencrypted traffic (h2c) for local development without TLS.
    /// </summary>
    public bool AllowInsecureHttp2 { get; set; }

    /// <summary>
    /// Optional gRPC channel service-config retry settings for transient transport failures.
    /// </summary>
    public GrpcChannelRetryOptions ChannelRetry { get; set; } = new(); 
    #endregion
}

public sealed class GrpcChannelRetryOptions
{
    #region [ Properties ]
    public bool Enabled { get; set; } = true;
    public int MaxAttempts { get; set; } = 3;
    public TimeSpan InitialBackoff { get; set; } = TimeSpan.FromMilliseconds(200);
    public TimeSpan MaxBackoff { get; set; } = TimeSpan.FromSeconds(2);
    public double BackoffMultiplier { get; set; } = 2.0; 
    #endregion
}