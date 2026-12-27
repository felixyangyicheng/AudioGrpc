using AudioGrpc.Server.Services;
using AudioGrpc.Shared.Protos;
using Grpc.AspNetCore.Web;
using Microsoft.AspNetCore.RateLimiting;
using Microsoft.Extensions.Diagnostics.HealthChecks;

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
    options.AddFixedWindowLimiter("audio-grpc", o =>
    {
        o.PermitLimit = rateLimitPermits;
        o.Window = TimeSpan.FromSeconds(rateLimitWindowSeconds);
    });
});

// ── Blazor (host the WASM client) ──────────────────────────
builder.Services.AddRazorComponents()
    .AddInteractiveWebAssemblyComponents();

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

        policy.AllowAnyMethod()
              .AllowAnyHeader();
    });
});

var app = builder.Build();

// ── Middleware Pipeline ─────────────────────────────────────
app.UseCors();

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
