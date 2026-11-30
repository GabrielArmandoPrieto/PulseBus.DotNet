using Microsoft.Extensions.Options;
using PulseBus.DotNet.Abstractions.Exceptions;
using PulseBus.DotNet.RabbitMQ.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace PulseBus.DotNet.RabbitMQ.Connection;

// Manages a shared AMQP connection and opens channels on demand.
public sealed class RabbitMqConnectionProvider : IAsyncDisposable
{
    #region [ Properties ]
    public readonly RabbitMqOptions Options;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private IConnection? _connection;
    #endregion

    #region [ Constructor ]
    public RabbitMqConnectionProvider(IOptions<RabbitMqOptions> options)
    {
        Options = options.Value;
    }
    #endregion

    #region [ GetConnectionAsync ]
    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken = default)
    {
        if (_connection is { IsOpen: true })
        {
            return _connection;
        }

        await _gate.WaitAsync(cancellationToken);
        try
        {
            if (_connection is { IsOpen: true })
            {
                return _connection;
            }

            var factory = new ConnectionFactory
            {
                HostName = Options.HostName,
                Port = Options.Port,
                UserName = Options.UserName,
                Password = Options.Password,
                VirtualHost = Options.VirtualHost
            };

            _connection = await factory.CreateConnectionAsync(cancellationToken);
            return _connection;
        }
        catch (BrokerUnreachableException ex)
        {
            throw new TransportException("RabbitMQ broker is unreachable.", ex)
            {
                IsTransient = true
            };
        }
        catch (AlreadyClosedException ex)
        {
            throw new TransportException("RabbitMQ connection closed unexpectedly.", ex)
            {
                IsTransient = true
            };
        }
        finally
        {
            _gate.Release();
        }
    }
    #endregion

    #region [ Dispose ]
    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
        {
            await _connection.DisposeAsync();
        }

        _gate.Dispose();
    } 
    #endregion
}