using AudioGrpc.Client.Services;
using AudioGrpc.Server.Abstractions;
using AudioGrpc.Server.Services;
using AudioGrpc.Server.Services.InMemory;
using AudioGrpc.Server.Services.Redis;
using AudioGrpc.Shared.Protos;
using Grpc.Net.Client;
using Microsoft.AspNetCore.RateLimiting;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using OpenTelemetry;
using OpenTelemetry.Exporter;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;
using System.Threading.RateLimiting;

namespace AudioGrpc.Server.Extensions;

/// <summary>
/// Registers every AudioGrpc server-side service: the gRPC stack and auth
/// interceptor, call state + background maintenance, per-IP rate limiting,
/// opt-in OpenTelemetry, CORS and the prerender copies of the Blazor client
/// services. Configuration comes from the standard app configuration
/// (appsettings.json / environment variables).
/// </summary>
public static class AudioGrpcServiceCollectionExtensions
{
    public static IServiceCollection AddAudioGrpcServices(
        this IServiceCollection services, IConfiguration configuration)
    {
        AddGrpcStack(services, configuration);
        AddCallState(services, configuration);
        AddRateLimiting(services, configuration);
        AddTelemetry(services, configuration);
        AddCors(services, configuration);
        AddPrerenderServices(services);
        return services;
    }

    // ── gRPC ─────────────────────────────────────────────────
    // Audio chunks are small (~100 ms of Opus); cap both directions explicitly
    // (config: AudioGrpc:MaxMessageSizeBytes) so oversized messages are
    // rejected instead of buffered without bound.
    private static void AddGrpcStack(IServiceCollection services, IConfiguration configuration)
    {
        var maxMessageSizeBytes = configuration.GetValue("AudioGrpc:MaxMessageSizeBytes", 4 * 1024 * 1024);

        services.AddSingleton<AuthTokenInterceptor>();
        services.AddGrpc(options =>
        {
            options.MaxReceiveMessageSize = maxMessageSizeBytes;
            options.MaxSendMessageSize = maxMessageSizeBytes;
            // JWT session tokens > shared bearer token > open (see the
            // interceptor); no-op while both are unconfigured.
            options.Interceptors.Add<AuthTokenInterceptor>();
        });

        // Standard gRPC health service (grpc.health.v1.Health) for gRPC-aware
        // load balancers and monitors; GET /health is the HTTP equivalent.
        services.AddGrpcHealthChecks()
            .AddCheck("self", () => HealthCheckResult.Healthy("AudioGrpc server is running"));
    }

    // ── Call state ───────────────────────────────────────────
    // In-memory (default, single instance) or Redis (multi instance) via
    // AudioGrpc:Redis. Both implementations sit behind ICallStateStore +
    // IRealtimeBus, so the gRPC services never know which is active.
    private static void AddCallState(IServiceCollection services, IConfiguration configuration)
    {
        services.AddSingleton<CallStateManager>();
        services.AddSingleton<TimeProvider>(TimeProvider.System);
        services.AddHostedService<CallStateMaintenanceService>();

        var redisConnection = configuration["AudioGrpc:Redis"];
        if (!string.IsNullOrWhiteSpace(redisConnection))
        {
            services.AddSingleton<ICallStateStore>(sp => new RedisCallStateStore(
                sp.GetRequiredService<TimeProvider>(),
                sp.GetRequiredService<ILogger<RedisCallStateStore>>(),
                redisConnection));
            services.AddSingleton<IRealtimeBus>(sp => new RedisRealtimeBus(
                sp.GetRequiredService<ILogger<RedisRealtimeBus>>(),
                redisConnection));
        }
        else
        {
            services.AddSingleton<ICallStateStore, InMemoryCallStateStore>();
            services.AddSingleton<IRealtimeBus, InMemoryRealtimeBus>();
        }

        // The audio relay keeps its stream registry in instance state, so it
        // must be a singleton (gRPC services default to transient per call).
        services.AddSingleton<AudioStreamServiceImpl>();
    }

    // ── Rate limiting ────────────────────────────────────────
    // Fixed-window guard against runaway clients (reconnect storms, ICE
    // candidate floods), partitioned per remote IP so one abusive client
    // cannot exhaust everyone's budget. Streaming calls count as one request
    // each. Config: AudioGrpc:RateLimitPermitLimit / RateLimitWindowSeconds.
    private static void AddRateLimiting(IServiceCollection services, IConfiguration configuration)
    {
        var rateLimitPermits = configuration.GetValue("AudioGrpc:RateLimitPermitLimit", 500);
        var rateLimitWindowSeconds = configuration.GetValue("AudioGrpc:RateLimitWindowSeconds", 10);

        services.AddRateLimiter(options =>
        {
            options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
            options.AddPolicy("audio-grpc", httpContext =>
                RateLimitPartition.GetFixedWindowLimiter(
                    httpContext.Connection.RemoteIpAddress?.ToString() ?? "unknown",
                    _ => new FixedWindowRateLimiterOptions
                    {
                        PermitLimit = rateLimitPermits,
                        Window = TimeSpan.FromSeconds(rateLimitWindowSeconds),
                        QueueLimit = 0
                    }));
        });
    }

    // ── OpenTelemetry (opt-in) ───────────────────────────────
    // Set OpenTelemetry:Endpoint to an OTLP collector (e.g. http://localhost:4318
    // for http/protobuf, or host:4317 with OpenTelemetry:Protocol=grpc) to
    // export request traces and runtime/ASP.NET Core metrics. Empty (default)
    // keeps the app free of telemetry dependencies.
    private static void AddTelemetry(IServiceCollection services, IConfiguration configuration)
    {
        var otelEndpoint = configuration["OpenTelemetry:Endpoint"];
        if (string.IsNullOrWhiteSpace(otelEndpoint)) return;

        var otelServiceName = configuration["OpenTelemetry:ServiceName"] ?? "audiogrpc-server";
        var otelUseGrpc = string.Equals(configuration["OpenTelemetry:Protocol"], "grpc",
            StringComparison.OrdinalIgnoreCase);

        services.AddOpenTelemetry()
            .ConfigureResource(r => r.AddService(otelServiceName))
            .WithTracing(tracing => tracing
                .AddAspNetCoreInstrumentation()
                .AddHttpClientInstrumentation()
                .AddOtlpExporter(o =>
                {
                    o.Endpoint = new Uri(otelEndpoint);
                    if (otelUseGrpc) o.Protocol = OtlpExportProtocol.Grpc;
                }))
            .WithMetrics(metrics => metrics
                .AddAspNetCoreInstrumentation()
                .AddRuntimeInstrumentation()
                .AddOtlpExporter(o =>
                {
                    o.Endpoint = new Uri(otelEndpoint);
                    if (otelUseGrpc) o.Protocol = OtlpExportProtocol.Grpc;
                }));
    }

    // ── CORS (for gRPC-Web from browser) ─────────────────────
    // AudioGrpc:CorsOrigins — comma-separated list of allowed origins.
    // Empty (the default) allows any origin, which is fine for development;
    // set explicit origins in production, e.g. "https://calls.example.com".
    private static void AddCors(IServiceCollection services, IConfiguration configuration)
    {
        var corsOrigins = (configuration["AudioGrpc:CorsOrigins"] ?? string.Empty)
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        services.AddCors(options =>
        {
            options.AddDefaultPolicy(policy =>
            {
                if (corsOrigins.Length > 0)
                    policy.WithOrigins(corsOrigins);
                else
                    policy.AllowAnyOrigin();

                // Scoped down from AllowAny*: the browser client only needs
                // these methods/headers, and gRPC-Web status must be exposed
                // to JS.
                policy.WithMethods("GET", "POST", "OPTIONS")
                      .WithHeaders("accept", "authorization", "content-type",
                                   "grpc-timeout", "grpc-accept-encoding",
                                   "user-agent", "x-grpc-web", "x-requested-with")
                      .WithExposedHeaders("grpc-status", "grpc-message");
            });
        });
    }

    // ── Prerender support (Home.razor is statically rendered) ─
    // The server-side copies of the client services only need to be
    // constructible: the prerendered join screen never invokes them (the
    // interactive WASM circuit uses the client-side registrations and
    // channel). JS interop during prerender is guarded (BL0016), so the
    // missing browser environment degrades instead of throwing.
    private static void AddPrerenderServices(IServiceCollection services)
    {
        var prerenderChannel = GrpcChannel.ForAddress("http://localhost");
        services.AddSingleton(prerenderChannel);
        services.AddScoped(_ => new Signaling.SignalingClient(prerenderChannel));
        services.AddScoped(_ => new AudioStream.AudioStreamClient(prerenderChannel));
        services.AddScoped<GrpcSignalingService>();
        services.AddScoped<WebRTCService>();
        services.AddScoped<GrpcAudioStreamService>();
    }
}
