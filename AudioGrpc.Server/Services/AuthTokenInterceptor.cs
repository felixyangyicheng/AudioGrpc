using Grpc.Core;
using Grpc.Core.Interceptors;

namespace AudioGrpc.Server.Services;

/// <summary>
/// Enforces a shared bearer token on all gRPC calls when
/// <c>AudioGrpc:AuthToken</c> is configured. Empty (the default) disables
/// authentication. The health-check method is always allowed so monitors
/// keep working without a token.
/// </summary>
public class AuthTokenInterceptor : Interceptor
{
    private const string HealthCheckMethod = "/grpc.health.v1.Health/Check";

    private readonly string _token;
    private readonly ILogger<AuthTokenInterceptor> _logger;

    public AuthTokenInterceptor(IConfiguration configuration, ILogger<AuthTokenInterceptor> logger)
    {
        _token = configuration["AudioGrpc:AuthToken"] ?? string.Empty;
        _logger = logger;
        _logger.LogInformation("AuthTokenInterceptor initialized. Auth enabled: {Enabled}", !string.IsNullOrEmpty(_token));
    }

    private bool IsAuthorized(ServerCallContext context)
    {
        if (string.IsNullOrEmpty(_token)) return true; // auth disabled
        if (context.Method == HealthCheckMethod) return true;

        var header = context.RequestHeaders.GetValue("authorization");
        _logger.LogDebug("Auth check for {Method}: header={Header}", context.Method, header);
        return header == $"Bearer {_token}";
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