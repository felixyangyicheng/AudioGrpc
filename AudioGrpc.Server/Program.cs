using AudioGrpc.Client.Services;
using AudioGrpc.Server.Services;
using AudioGrpc.Shared.Protos;
using Grpc.AspNetCore.Web;
using Grpc.Net.Client;
using Microsoft.AspNetCore.RateLimiting;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using System.Threading.RateLimiting;
using OpenTelemetry;
using OpenTelemetry.Exporter;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

var builder = WebApplication.CreateBuilder(args);

// ── gRPC ────────────────────────────────────────────────────
// Audio chunks are small (~100 ms of Opus); cap both directions explicitly
// (config: AudioGrpc:MaxMessageSizeBytes) so oversized messages are rejected
// instead of buffered without bound.
var maxMessageSizeBytes = builder.Configuration.GetValue("AudioGrpc:MaxMessageSizeBytes", 4 * 1024 * 1024);
builder.Services.AddSingleton<AuthTokenInterceptor>();
builder.Services.AddGrpc(options =>
{
    options.MaxReceiveMessageSize = maxMessageSizeBytes;
    options.MaxSendMessageSize = maxMessageSizeBytes;
    // Shared-secret bearer auth; no-op while AudioGrpc:AuthToken is empty.
    options.Interceptors.Add<AuthTokenInterceptor>();
});

// Standard gRPC health service (grpc.health.v1.Health) for gRPC-aware
// load balancers and monitors; the HTTP GET /health below is the equivalent
// for plain HTTP probes.
builder.Services.AddGrpcHealthChecks()
    .AddCheck("self", () => HealthCheckResult.Healthy("AudioGrpc server is running"));

builder.Services.AddSingleton<CallStateManager>();
builder.Services.AddSingleton<TimeProvider>(TimeProvider.System);
builder.Services.AddHostedService<CallStateMaintenanceService>();
// The audio relay keeps its stream registry in instance state, so it must be
// a singleton (gRPC services default to transient, one instance per call).
builder.Services.AddSingleton<AudioStreamServiceImpl>();

// ── Rate limiting ───────────────────────────────────────────
// Fixed-window guard against runaway clients (reconnect storms, ICE
// candidate floods). Streaming calls count as one request each.
// Config: AudioGrpc:RateLimitPermitLimit / RateLimitWindowSeconds.
var rateLimitPermits = builder.Configuration.GetValue("AudioGrpc:RateLimitPermitLimit", 500);
var rateLimitWindowSeconds = builder.Configuration.GetValue("AudioGrpc:RateLimitWindowSeconds", 10);

builder.Services.AddRateLimiter(options =>
{
    options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;

    // Partitioned per remote IP so one abusive client cannot exhaust the
    // budget of everyone else. Requests without a remote IP share an
    // "unknown" bucket. Streaming calls count as one request each.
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

// ── OpenTelemetry (opt-in) ───────────────────────────────────
// Set OpenTelemetry:Endpoint to an OTLP collector (e.g. http://localhost:4318
// for http/protobuf, or host:4317 with OpenTelemetry:Protocol=grpc) to export
// request traces and runtime/ASP.NET Core metrics. Empty (default) keeps the
// app free of telemetry dependencies.
var otelEndpoint = builder.Configuration["OpenTelemetry:Endpoint"];
if (!string.IsNullOrWhiteSpace(otelEndpoint))
{
    var otelServiceName = builder.Configuration["OpenTelemetry:ServiceName"] ?? "audiogrpc-server";
    var otelUseGrpc = string.Equals(builder.Configuration["OpenTelemetry:Protocol"], "grpc",
        StringComparison.OrdinalIgnoreCase);

    builder.Services.AddOpenTelemetry()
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

// ── Blazor (host the WASM client) ──────────────────────────
builder.Services.AddRazorComponents()
    .AddInteractiveWebAssemblyComponents();

// ── Prerender support (Home.razor is statically rendered) ───
// The server-side copies of the client services only need to be
// constructible: the prerendered join screen never invokes them (the
// interactive WASM circuit uses the client-side registrations and
// channel). JS interop during prerender is guarded (BL0016), so the
// missing browser environment degrades instead of throwing.
var prerenderChannel = GrpcChannel.ForAddress("http://localhost");
builder.Services.AddSingleton(prerenderChannel);
builder.Services.AddScoped(_ => new Signaling.SignalingClient(prerenderChannel));
builder.Services.AddScoped(_ => new AudioStream.AudioStreamClient(prerenderChannel));
builder.Services.AddScoped<GrpcSignalingService>();
builder.Services.AddScoped<WebRTCService>();
builder.Services.AddScoped<GrpcAudioStreamService>();

// ── CORS (for gRPC-Web from browser) ───────────────────────
// AudioGrpc:CorsOrigins — comma-separated list of allowed origins.
// Empty (the default) allows any origin, which is fine for development;
// set explicit origins in production, e.g. "https://calls.example.com".
var corsOrigins = (builder.Configuration["AudioGrpc:CorsOrigins"] ?? string.Empty)
    .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
    {
        if (corsOrigins.Length > 0)
            policy.WithOrigins(corsOrigins);
        else
            policy.AllowAnyOrigin();

        // Scoped down from AllowAny*: the browser client only needs these
        // methods/headers, and gRPC-Web status must be exposed to JS.
        policy.WithMethods("GET", "POST", "OPTIONS")
              .WithHeaders("accept", "authorization", "content-type",
                           "grpc-timeout", "grpc-accept-encoding",
                           "user-agent", "x-grpc-web", "x-requested-with")
              .WithExposedHeaders("grpc-status", "grpc-message");
    });
});

var app = builder.Build();

// ── Middleware Pipeline ─────────────────────────────────────
app.UseCors();

// ── Security response headers ───────────────────────────────
app.Use(async (context, next) =>
{
    context.Response.OnStarting(() =>
    {
        var headers = context.Response.Headers;
        headers["X-Content-Type-Options"] = "nosniff";
        headers["X-Frame-Options"] = "DENY";
        headers["Referrer-Policy"] = "strict-origin-when-cross-origin";
        // Blazor WebAssembly needs 'wasm-unsafe-eval' (WASM compile/eval),
        // blob: media (MSE audio playback) and same-origin connections.
        headers["Content-Security-Policy"] =
            "default-src 'self'; " +
            "script-src 'self' 'wasm-unsafe-eval'; " +
            "style-src 'self' 'unsafe-inline'; " +
            "img-src 'self' data:; " +
            "font-src 'self'; " +
            "connect-src 'self'; " +
            "media-src 'self' blob:; " +
            "worker-src 'self' blob:; " +
            "frame-ancestors 'none'; " +
            "base-uri 'self'";
        return Task.CompletedTask;
    });
    await next();
});

// Enable gRPC-Web
app.UseGrpcWeb(new GrpcWebOptions { DefaultEnabled = true });

app.UseRateLimiter();

// Map gRPC services
app.MapGrpcService<SignalingServiceImpl>().RequireRateLimiting("audio-grpc");
app.MapGrpcService<AudioStreamServiceImpl>().RequireRateLimiting("audio-grpc");
app.MapGrpcHealthChecksService();

// Serve static web assets (app wwwroot + _framework WASM bundle).
// MapStaticAssets (.NET 9+) replaces UseStaticFiles for static web assets and
// works in all environments; UseStaticFiles alone does not serve the
// _framework assets produced by the Blazor WebAssembly client in Production.
app.MapStaticAssets();
app.MapRazorComponents<AudioGrpc.Server.Components.App>()
   .AddInteractiveWebAssemblyRenderMode()
   .AddAdditionalAssemblies(typeof(AudioGrpc.Client._Imports).Assembly);

// ── JWT session token endpoint (optional per-session auth) ──
// When AudioGrpc:Jwt:SigningKey is set, the AuthTokenInterceptor requires a
// valid session JWT on every gRPC call; browsers obtain one here. The client
// auto-detects this endpoint (404/503 = not in JWT mode) and needs no extra
// configuration beyond the shared signing key.
var jwtSigningKey = builder.Configuration["AudioGrpc:Jwt:SigningKey"] ?? string.Empty;
if (!string.IsNullOrWhiteSpace(jwtSigningKey))
{
    var jwtLifetimeHours = builder.Configuration.GetValue("AudioGrpc:Jwt:LifetimeHours", 8);

    app.MapPost("/auth/token", () =>
    {
        var (token, expiresAtUtc) = JwtSession.Issue(
            jwtSigningKey, DateTimeOffset.UtcNow, TimeSpan.FromHours(jwtLifetimeHours));
        return Results.Json(new { token, expiresAtUtc });
    });

    app.Logger.LogInformation("JWT session auth enabled (token lifetime {Hours}h)", jwtLifetimeHours);
}

// ── HTTP health check endpoint ─────────────────────────────
// HTTP counterpart of the grpc.health.v1.Health service mapped above, for
// plain HTTP probes. NOTE: must not be "/" — MapRazorComponents already
// maps the root, and a duplicate "/" endpoint causes
// AmbiguousMatchException (500).
app.MapGet("/health", () => Results.Ok(new
{
    status = "ok",
    service = "AudioGrpc",
    users = app.Services.GetRequiredService<CallStateManager>().GetAllUsers().Count
}));

app.Run();

// Exposed for WebApplicationFactory<Program> in the integration tests.
public partial class Program { }
