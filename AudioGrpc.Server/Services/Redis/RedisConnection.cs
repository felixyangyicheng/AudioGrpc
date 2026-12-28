using StackExchange.Redis;

namespace AudioGrpc.Server.Services.Redis;

/// <summary>
/// Builds a resilient Redis connection: the app keeps running (and logging)
/// while Redis is unreachable — StackExchange.Redis reconnects in the
/// background. Shared by the Redis store and bus.
/// </summary>
internal static class RedisConnection
{
    public static ConnectionMultiplexer Create(string connectionString, ILogger logger)
    {
        var options = ConfigurationOptions.Parse(connectionString);
        options.AbortOnConnectFail = false;
        options.ConnectTimeout = 5000;
        options.ConnectRetry = 3;

        var multiplexer = ConnectionMultiplexer.Connect(options);
        multiplexer.ConnectionFailed += (_, e) =>
            logger.LogWarning("Redis connection failed: {Message}", e.Exception?.Message);
        multiplexer.ConnectionRestored += (_, _) =>
            logger.LogInformation("Redis connection restored");

        return multiplexer;
    }
}