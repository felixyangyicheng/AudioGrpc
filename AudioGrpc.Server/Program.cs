using AudioGrpc.Server.Services;
using AudioGrpc.Shared.Protos;
using Grpc.AspNetCore.Web;

var builder = WebApplication.CreateBuilder(args);

// ── gRPC ────────────────────────────────────────────────────
builder.Services.AddGrpc();
builder.Services.AddSingleton<CallStateManager>();

// ── Blazor (host the WASM client) ──────────────────────────
builder.Services.AddRazorComponents()
    .AddInteractiveWebAssemblyComponents();

// ── CORS (for gRPC-Web from browser) ───────────────────────
builder.Services.AddCors(options =>
{
    options.AddDefaultPolicy(policy =>
    {
        policy.AllowAnyOrigin()
              .AllowAnyMethod()
              .AllowAnyHeader();
    });
});

var app = builder.Build();

// ── Middleware Pipeline ─────────────────────────────────────
app.UseCors();

// Enable gRPC-Web
app.UseGrpcWeb(new GrpcWebOptions { DefaultEnabled = true });

// Map gRPC services
app.MapGrpcService<SignalingServiceImpl>();
app.MapGrpcService<AudioStreamServiceImpl>();

// Serve Blazor static assets + fallback
app.UseStaticFiles();
app.MapRazorComponents<AudioGrpc.Server.Components.App>()
   .AddInteractiveWebAssemblyRenderMode()
   .AddAdditionalAssemblies(typeof(AudioGrpc.Client._Imports).Assembly);

// ── Optional: gRPC health check endpoint ───────────────────
app.MapGet("/", () => "AudioGrpc server is running. Use a gRPC client or Blazor frontend.");

app.Run();
