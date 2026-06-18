using Microsoft.AspNetCore.Components.Web;
using Microsoft.AspNetCore.Components.WebAssembly.Hosting;
using AudioGrpc.Client.Services;
using Grpc.Net.Client.Web;
using Grpc.Net.Client;
using AudioGrpc.Shared.Protos;
using AudioGrpc.Client;

var builder = WebAssemblyHostBuilder.CreateDefault(args);
builder.RootComponents.Add<App>("#app");

// ── gRPC-Web Client (connects back to the server) ─────────
// In production, the server URL would come from configuration.
// For development, we use the relative path via the base address.
var baseUrl = builder.HostEnvironment.BaseAddress;

builder.Services.AddScoped(services =>
{
    var httpClient = new HttpClient { BaseAddress = new Uri(baseUrl) };
    var channel = GrpcChannel.ForAddress(baseUrl, new GrpcChannelOptions
    {
        HttpClient = httpClient,
        HttpHandler = new GrpcWebHandler(GrpcWebMode.GrpcWeb, new HttpClientHandler())
    });
    return new Signaling.SignalingClient(channel);
});

builder.Services.AddScoped(services =>
{
    var httpClient = new HttpClient { BaseAddress = new Uri(baseUrl) };
    var channel = GrpcChannel.ForAddress(baseUrl, new GrpcChannelOptions
    {
        HttpClient = httpClient,
        HttpHandler = new GrpcWebHandler(GrpcWebMode.GrpcWeb, new HttpClientHandler())
    });
    return new AudioStream.AudioStreamClient(channel);
});

// ── Application Services ───────────────────────────────────
builder.Services.AddScoped<GrpcSignalingService>();
builder.Services.AddScoped<WebRTCService>();
builder.Services.AddScoped<GrpcAudioStreamService>();

await builder.Build().RunAsync();
