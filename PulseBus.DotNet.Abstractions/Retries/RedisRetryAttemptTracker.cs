using PulseBus.DotNet.Abstractions.Retries;
using StackExchange.Redis;

namespace PulseBus.DotNet.Redis.Retries;

/// <summary>
/// Redis-backed retry attempt counter using an atomic increment and expiration window.
/// </summary>
public sealed class RedisRetryAttemptTracker : IRetryAttemptTracker
{
    private const string IncrementWithTtlScript = """
        local current = redis.call('INCR', KEYS[1])
        if current == 1 then
            redis.call('PEXPIRE', KEYS[1], ARGV[1])
        end
        return current
        """;

    private readonly IDatabase _database;
    private readonly string _keyPrefix;

    public RedisRetryAttemptTracker(IDatabase database, string keyPrefix = "pulsebus:retry")
    {
        _database = database ?? throw new ArgumentNullException(nameof(database));
        _keyPrefix = string.IsNullOrWhiteSpace(keyPrefix) ? "pulsebus:retry" : keyPrefix;
    }

    public async Task<int> IncrementAndGetAsync(
        Guid messageId,
        string? tenantId,
        TimeSpan ttl,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (messageId == Guid.Empty)
        {
            throw new ArgumentException("MessageId cannot be empty.", nameof(messageId));
        }

        var ttlMs = Math.Max(1000L, (long)ttl.TotalMilliseconds);
        var key = BuildKey(messageId, tenantId);

        // Execute atomically so concurrent consumers never race when setting the initial TTL.
        var result = await _database.ScriptEvaluateAsync(
            IncrementWithTtlScript,
            keys: [key],
            values: [ttlMs]);

        return (int)result;
    }

    public Task ResetAsync(
        Guid messageId,
        string? tenantId,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (messageId == Guid.Empty)
        {
            return Task.CompletedTask;
        }

        var key = BuildKey(messageId, tenantId);
        return _database.KeyDeleteAsync(key);
    }

    private string BuildKey(Guid messageId, string? tenantId)
    {
        return string.IsNullOrWhiteSpace(tenantId)
            ? $"{_keyPrefix}:{messageId:D}"
            : $"{_keyPrefix}:{tenantId}:{messageId:D}";
    }
}