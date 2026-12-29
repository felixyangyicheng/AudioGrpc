using Grpc.Core;
using Grpc.Core.Interceptors;

namespace AudioGrpc.Server.Services;

/// <summary>
/// Enforces authentication on all gRPC calls. Three modes, in priority order:
/// <list type="number">
/// <item><description><c>AudioGrpc:Jwt:SigningKey</c> set — every call must
/// carry a valid, unexpired session JWT from <c>POST /auth/token</c>
/// (per-session identity, automatic expiry).</description></item>
/// <item><description><c>AudioGrpc:AuthToken</c> set — shared bearer secret
/// (simple deployment secret, visible to every client).</description></item>
/// <item><description>Neither set — open access (development default).</description></item>
/// </list>
/// The health-check method is always allowed so monitors keep working.
/// </summary>
public class AuthTokenInterceptor : Interceptor
{
    private const string HealthCheckMethod = "/grpc.health.v1.Health/Check";

    private readonly string _sharedToken;
    private readonly string _jwtSigningKey;
    private readonly TimeSpan _clockSkewLeeway;
    private readonly ILogger<AuthTokenInterceptor> _logger;

    public AuthTokenInterceptor(IConfiguration configuration, ILogger<AuthTokenInterceptor> logger)
    {
        _sharedToken = configuration["AudioGrpc:AuthToken"] ?? string.Empty;
        _jwtSigningKey = configuration["AudioGrpc:Jwt:SigningKey"] ?? string.Empty;
        _clockSkewLeeway = TimeSpan.FromSeconds(configuration.GetValue(
            "AudioGrpc:Jwt:ClockSkewLeewaySeconds", JwtSession.DefaultClockSkewLeeway.TotalSeconds));
        _logger = logger;

        _logger.LogInformation("gRPC auth mode: {Mode}",
            !string.IsNullOrEmpty(_jwtSigningKey) ? "JWT session tokens"
            : !string.IsNullOrEmpty(_sharedToken) ? "shared bearer token"
            : "open");
    }

    private bool IsAuthorized(ServerCallContext context)
    {
        if (context.Method == HealthCheckMethod) return true;

        var header = context.RequestHeaders.GetValue("authorization");

        if (!string.IsNullOrEmpty(_jwtSigningKey))
        {
            if (header is null)
            {
                _logger.LogDebug("Auth check for {Method}: missing authorization header", context.Method);
                return false;
            }
            var valid = JwtSession.Validate(header, _jwtSigningKey, DateTimeOffset.UtcNow,
                out var reason, _clockSkewLeeway);
            if (!valid) _logger.LogDebug("Auth check for {Method} rejected: {Reason}", context.Method, reason);
            return valid;
        }

        if (!string.IsNullOrEmpty(_sharedToken))
        {
            return header == $"Bearer {_sharedToken}";
        }

        return true; // open mode
    }

    private void ThrowIfUnauthorized(ServerCallContext context)
    {
        if (!IsAuthorized(context))
        {
            throw new RpcException(new Status(StatusCode.Unauthenticated,
                "Invalid or missing bearer token."));
        }
    }

    public override Task<TResponse> UnaryServerHandler<TRequest, TResponse>(
        TRequest request, ServerCallContext context, UnaryServerMethod<TRequest, TResponse> continuation)
    {
        ThrowIfUnauthorized(context);
        return continuation(request, context);
    }

    public override Task ServerStreamingServerHandler<TRequest, TResponse>(
        TRequest request, IServerStreamWriter<TResponse> responseStream, ServerCallContext context,
        ServerStreamingServerMethod<TRequest, TResponse> continuation)
    {
        ThrowIfUnauthorized(context);
        return continuation(request, responseStream, context);
    }

    public override Task<TResponse> ClientStreamingServerHandler<TRequest, TResponse>(
        IAsyncStreamReader<TRequest> requestStream, ServerCallContext context,
        ClientStreamingServerMethod<TRequest, TResponse> continuation)
    {
        ThrowIfUnauthorized(context);
        return continuation(requestStream, context);
    }

    public override Task DuplexStreamingServerHandler<TRequest, TResponse>(
        IAsyncStreamReader<TRequest> requestStream, IServerStreamWriter<TResponse> responseStream,
        ServerCallContext context, DuplexStreamingServerMethod<TRequest, TResponse> continuation)
    {
        ThrowIfUnauthorized(context);
        return continuation(requestStream, responseStream, context);
    }
}