using AudioGrpc.Server.Services;
using Grpc.AspNetCore.Web;

namespace AudioGrpc.Server.Extensions;

/// <summary>
/// Composes the AudioGrpc request pipeline: security headers, CORS, gRPC-Web,
/// rate limiting, the gRPC/health/asset/component endpoints and the optional
/// JWT session-token endpoint.
/// </summary>
public static class AudioGrpcApplicationExtensions
{
    public static WebApplication UseAudioGrpcPipeline(this WebApplication app)
    {
        app.UseCors();
        UseSecurityHeaders(app);

        // Enable gRPC-Web (the browser client's transport).
        app.UseGrpcWeb(new GrpcWebOptions { DefaultEnabled = true });

        app.UseRateLimiter();

        // Map gRPC services (rate-limited per IP; health checks stay open).
        app.MapGrpcService<SignalingServiceImpl>().RequireRateLimiting("audio-grpc");
        app.MapGrpcService<AudioStreamServiceImpl>().RequireRateLimiting("audio-grpc");
        app.MapGrpcHealthChecksService();

        // Serve static web assets (app wwwroot + _framework WASM bundle).
        // MapStaticAssets (.NET 9+) replaces UseStaticFiles for static web
        // assets and works in all environments; UseStaticFiles alone does not
        // serve the _framework assets produced by the Blazor WebAssembly
        // client in Production.
        app.MapStaticAssets();
        app.MapRazorComponents<AudioGrpc.Server.Components.App>()
           .AddInteractiveWebAssemblyRenderMode()
           .AddAdditionalAssemblies(typeof(AudioGrpc.Client._Imports).Assembly);

        MapAuthAndHealth(app);

        return app;
    }

    // ── Security response headers ────────────────────────────
    private static void UseSecurityHeaders(WebApplication app)
    {
        app.Use(async (context, next) =>
        {
            context.Response.OnStarting(() =>
            {
                var headers = context.Response.Headers;
                headers["X-Content-Type-Options"] = "nosniff";
                headers["X-Frame-Options"] = "DENY";
                headers["Referrer-Policy"] = "strict-origin-when-cross-origin";
                // Blazor WebAssembly needs 'wasm-unsafe-eval' (WASM
                // compile/eval), blob: media (MSE audio playback) and
                // same-origin connections.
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
    }

    // ── JWT session tokens + HTTP health ─────────────────────
    private static void MapAuthAndHealth(WebApplication app)
    {
        // When AudioGrpc:Jwt:SigningKey is set, the AuthTokenInterceptor
        // requires a valid session JWT on every gRPC call; browsers obtain
        // one here. The client auto-detects this endpoint (404/503 = not in
        // JWT mode) and needs no extra configuration beyond the shared
        // signing key.
        var jwtSigningKey = app.Configuration["AudioGrpc:Jwt:SigningKey"] ?? string.Empty;
        if (!string.IsNullOrWhiteSpace(jwtSigningKey))
        {
            var jwtLifetimeHours = app.Configuration.GetValue("AudioGrpc:Jwt:LifetimeHours", 8.0);
            var sharedAuthToken = app.Configuration["AudioGrpc:AuthToken"] ?? string.Empty;

            if (string.IsNullOrWhiteSpace(sharedAuthToken))
            {
                // The endpoint is open by design (browsers fetch it with no
                // configuration), but that means anyone can mint a session
                // token. Warn loudly so operators know to set AuthToken.
                app.Logger.LogWarning(
                    "JWT session auth is enabled but AudioGrpc:AuthToken is not set — " +
                    "POST /auth/token is open to anyone. Set AudioGrpc:AuthToken to require it.");
            }

            app.MapPost("/auth/token", (HttpContext context) =>
            {
                if (!string.IsNullOrWhiteSpace(sharedAuthToken))
                {
                    var header = context.Request.Headers.Authorization.ToString();
                    if (header != $"Bearer {sharedAuthToken}")
                    {
                        return Results.Unauthorized();
                    }
                }

                var (token, expiresAtUtc) = JwtSession.Issue(
                    jwtSigningKey, DateTimeOffset.UtcNow, TimeSpan.FromHours(jwtLifetimeHours));
                return Results.Json(new { token, expiresAtUtc });
            });

            app.Logger.LogInformation("JWT session auth enabled (token lifetime {Hours}h)", jwtLifetimeHours);
        }

        // HTTP counterpart of the grpc.health.v1.Health service, for plain
        // HTTP probes. NOTE: must not be "/" — MapRazorComponents already
        // maps the root, and a duplicate "/" endpoint causes
        // AmbiguousMatchException (500).
        app.MapGet("/health", async () => Results.Ok(new
        {
            status = "ok",
            service = "AudioGrpc",
            users = (await app.Services.GetRequiredService<CallStateManager>().GetAllUsersAsync()).Count
        }));
    }
}
