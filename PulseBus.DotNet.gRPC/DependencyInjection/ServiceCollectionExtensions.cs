using Grpc.AspNetCore.Server;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Abstractions;
using PulseBus.DotNet.Abstractions.Envelopes;
using PulseBus.DotNet.Grpc.Contracts;
using PulseBus.DotNet.Grpc.Interceptors;
using PulseBus.DotNet.Grpc.Mapping;
using PulseBus.DotNet.Grpc.Options;
using PulseBus.DotNet.Grpc.Publishing;
using PulseBus.DotNet.Grpc.Server;

namespace PulseBus.DotNet.Grpc.DependencyInjection;

/// <summary>
/// Resolves per-message dependencies from a fresh DI scope before dispatching the envelope.
/// </summary>
public delegate Task<MessageHandlingResult> ScopedEnvelopeDispatchDelegate(
    IServiceProvider scopedServices,
    PulseBus.DotNet.Grpc.Contracts.EnvelopeRequest request,
    GrpcEnvelopeMapper mapper,
    CancellationToken cancellationToken);

/// <summary>
/// Resolves per-query dependencies from a fresh DI scope before dispatching a request/response envelope.
/// </summary>
public delegate Task<EnvelopeResponse> ScopedEnvelopeQueryDispatchDelegate(
    IServiceProvider scopedServices,
    PulseBus.DotNet.Grpc.Contracts.EnvelopeRequest request,
    GrpcEnvelopeMapper mapper,
    CancellationToken cancellationToken);

public static partial class ServiceCollectionExtensions
{
    #region [ AddPulseBusGrpcServer ]
    public static IServiceCollection AddPulseBusGrpcServer(
        this IServiceCollection services,
        ScopedEnvelopeDispatchDelegate scopedDispatchDelegate,
        Action<GrpcServerOptions>? configureOptions = null,
        ScopedEnvelopeQueryDispatchDelegate? scopedQueryDispatchDelegate = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(scopedDispatchDelegate);

        services.AddSingleton<EnvelopeDispatchDelegate>(sp =>
        {
            var scopeFactory = sp.GetRequiredService<IServiceScopeFactory>();
            var lifetime = sp.GetService<IHostApplicationLifetime>();

            return async (request, mapper, cancellationToken) =>
            {
                using var linkedCts = lifetime is not null
                    ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lifetime.ApplicationStopping)
                    : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

                await using var scope = scopeFactory.CreateAsyncScope();
                return await scopedDispatchDelegate(
                        scope.ServiceProvider,
                        request,
                        mapper,
                        linkedCts.Token)
                    .ConfigureAwait(false);
            };
        });

        if (scopedQueryDispatchDelegate is not null)
        {
            services.AddSingleton<EnvelopeQueryDispatchDelegate>(sp =>
            {
                var scopeFactory = sp.GetRequiredService<IServiceScopeFactory>();
                var lifetime = sp.GetService<IHostApplicationLifetime>();

                return async (request, mapper, cancellationToken) =>
                {
                    using var linkedCts = lifetime is not null
                        ? CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, lifetime.ApplicationStopping)
                        : CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);

                    await using var scope = scopeFactory.CreateAsyncScope();
                    return await scopedQueryDispatchDelegate(
                            scope.ServiceProvider,
                            request,
                            mapper,
                            linkedCts.Token)
                        .ConfigureAwait(false);
                };
            });
        }

        return services.AddPulseBusGrpcServerCore(configureOptions);
    }

    public static IServiceCollection AddPulseBusGrpcServer(
        this IServiceCollection services,
        EnvelopeDispatchDelegate dispatchDelegate,
        Action<GrpcServerOptions>? configureOptions = null,
        EnvelopeQueryDispatchDelegate? queryDispatchDelegate = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(dispatchDelegate);

        services.AddSingleton(dispatchDelegate);

        if (queryDispatchDelegate is not null)
        {
            services.AddSingleton(queryDispatchDelegate);
        }

        return services.AddPulseBusGrpcServerCore(configureOptions);
    }
    #endregion

    #region [ AddPulseBusGrpcServerCore ]
    private static IServiceCollection AddPulseBusGrpcServerCore(
        this IServiceCollection services,
        Action<GrpcServerOptions>? configureOptions)
    {
        if (configureOptions is not null)
        {
            services.Configure(configureOptions);
        }

        services.AddGrpc();

        services.AddOptions<GrpcServiceOptions>()
            .Configure<IOptionsMonitor<GrpcServerOptions>>((grpcOptions, serverOptionsMonitor) =>
            {
                var serverOptions = serverOptionsMonitor.CurrentValue;

                grpcOptions.EnableDetailedErrors = serverOptions.EnableDetailedErrors;

                if (!grpcOptions.Interceptors.Any(i => i.Type == typeof(PulseBusServerInterceptor)))
                {
                    grpcOptions.Interceptors.Add<PulseBusServerInterceptor>();
                }

                if (serverOptions.MaxReceiveMessageSizeBytes.HasValue)
                {
                    grpcOptions.MaxReceiveMessageSize = serverOptions.MaxReceiveMessageSizeBytes.Value;
                }

                if (serverOptions.MaxSendMessageSizeBytes.HasValue)
                {
                    grpcOptions.MaxSendMessageSize = serverOptions.MaxSendMessageSizeBytes.Value;
                }
            });

        services.AddScoped<PulseBusGrpcService>();

        return services;
    }
    #endregion

    #region [ AddPulseBusGrpcClient ]
    public static IServiceCollection AddPulseBusGrpcClient(
        this IServiceCollection services,
        Action<GrpcClientOptions>? configureOptions = null,
        Action<GrpcPublisherOptions>? configurePublisherOptions = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        // Ensure GrpcPublisherOptions is always registered with its default CallTimeout (1 minute).
        services.AddOptions<GrpcPublisherOptions>();

        if (configureOptions is not null)
        {
            services.Configure(configureOptions);
        }

        if (configurePublisherOptions is not null)
        {
            services.Configure(configurePublisherOptions);
        }

        // Register the generated gRPC client using configured GrpcClientOptions.
        services.AddGrpcClient<PulseBusTransport.PulseBusTransportClient>((sp, grpcClientOptions) =>
        {
            var clientOptions = sp.GetRequiredService<IOptionsMonitor<GrpcClientOptions>>().CurrentValue;

            // Default to local HTTP/2 server endpoint when no appsettings file is present.
            var address = !string.IsNullOrWhiteSpace(clientOptions.Address)
                ? clientOptions.Address
                : "http://localhost:5080";

            grpcClientOptions.Address = new Uri(address);
        })
        .ConfigureChannel((sp, channelOptions) =>
        {
            var clientOptions = sp.GetRequiredService<IOptionsMonitor<GrpcClientOptions>>().CurrentValue;

            if (clientOptions.AllowInsecureHttp2)
            {
                // Allow unencrypted HTTP/2 endpoints during local development.
                AppContext.SetSwitch("System.Net.Http.SocketsHttpHandler.Http2UnencryptedSupport", true);
            }

            if (clientOptions.MaxReceiveMessageSizeBytes.HasValue)
            {
                channelOptions.MaxReceiveMessageSize = clientOptions.MaxReceiveMessageSizeBytes.Value;
            }

            if (clientOptions.MaxSendMessageSizeBytes.HasValue)
            {
                channelOptions.MaxSendMessageSize = clientOptions.MaxSendMessageSizeBytes.Value;
            }
        })
        .AddInterceptor<PulseBusClientInterceptor>();

        services.AddScoped<GrpcMessagePublisher>();
        services.AddScoped<IMessagePublisher>(sp => sp.GetRequiredService<GrpcMessagePublisher>());

        services.AddScoped<GrpcRequestClient>();
        services.AddScoped<IRequestClient>(sp => sp.GetRequiredService<GrpcRequestClient>());

        return services;
    }
    #endregion

    #region [ AddPulseBusGrpcCore ]
    public static IServiceCollection AddPulseBusGrpcCore(
        this IServiceCollection services,
        IConfiguration configuration)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        services.Configure<GrpcClientOptions>(
            configuration.GetSection(GrpcClientOptions.SectionName));

        services.Configure<GrpcServerOptions>(
            configuration.GetSection(GrpcServerOptions.SectionName));

        // Bind retry policy settings and apply default values when omitted.
        services.Configure<GrpcRetryPolicyOptions>(
            configuration.GetSection(GrpcRetryPolicyOptions.SectionName));
        services.AddOptions<GrpcRetryPolicyOptions>();

        // Ensure open-generic GrpcDeadLetterOptions<T> can be resolved directly if injected as a concrete type.
        services.AddTransient(typeof(GrpcDeadLetterOptions<>));

        services.AddSingleton<GrpcEnvelopeMapper>();
        services.AddTransient<PulseBusClientInterceptor>();
        services.AddTransient<PulseBusServerInterceptor>();

        return services;
    }
    #endregion
}