using Microsoft.AspNetCore.Components.Web;
using Microsoft.AspNetCore.Components.WebAssembly.Hosting;
using AudioGrpc.Client.Services;
using Grpc.Net.Client.Web;
using Grpc.Net.Client;
using AudioGrpc.Shared.Protos;

var builder = WebAssemblyHostBuilder.CreateDefault(args);

// NOTE: no RootComponents.Add<App>("#app") here — in a hosted Blazor Web App
// the server's App.razor (mapped via MapRazorComponents) is the root component.
// blazor.web.js hydrates the server-rendered circuit on the client.

// ── gRPC-Web Client (connects back to the server) ─────────
// In production, the server URL would come from configuration.
// For development, we use the relative path via the base address.
var baseUrl = builder.HostEnvironment.BaseAddress;

// One shared channel for all generated gRPC clients.
// GrpcChannelOptions accepts EITHER an HttpClient OR an HttpHandler —
// setting both throws "Only one HTTP caller can be specified".
var httpClient = new HttpClient(
    new GrpcWebHandler(GrpcWebMode.GrpcWeb, new HttpClientHandler()))
{
    BaseAddress = new Uri(baseUrl)
};

// Shared-secret auth: when AudioGrpc:AuthToken is set (wwwroot/appsettings.json),
// send it as a bearer token. Empty (default) = auth disabled on both sides.
var authToken = builder.Configuration["AudioGrpc:AuthToken"] ?? string.Empty;
if (!string.IsNullOrEmpty(authToken))
{
    httpClient.DefaultRequestHeaders.TryAddWithoutValidation("authorization", $"Bearer {authToken}");
}

var grpcChannel = GrpcChannel.ForAddress(baseUrl, new GrpcChannelOptions
{
    HttpClient = httpClient
});

builder.Services.AddScoped(_ => new Signaling.SignalingClient(grpcChannel));
builder.Services.AddScoped(_ => new AudioStream.AudioStreamClient(grpcChannel));

// ── Application Services ───────────────────────────────────
builder.Services.AddScoped<GrpcSignalingService>();
builder.Services.AddScoped<WebRTCService>();
builder.Services.AddScoped<GrpcAudioStreamService>();

await builder.Build().RunAsync();