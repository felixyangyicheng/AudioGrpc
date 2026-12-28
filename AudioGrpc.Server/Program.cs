using AudioGrpc.Server.Extensions;

var builder = WebApplication.CreateBuilder(args);

// ── Blazor (host the WASM client) ──────────────────────────
builder.Services.AddRazorComponents()
    .AddInteractiveWebAssemblyComponents();

// ── AudioGrpc services (gRPC, state, rate limiting, telemetry,
//    CORS, prerender copies) — see Extensions/.
builder.Services.AddAudioGrpcServices(builder.Configuration);

var app = builder.Build();

// ── AudioGrpc pipeline (security headers, gRPC-Web, endpoints,
//    health, JWT token endpoint) — see Extensions/.
app.UseAudioGrpcPipeline();

app.Run();

// Exposed for WebApplicationFactory<Program> in the integration tests.
public partial class Program { }