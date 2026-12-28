using System.Text.Json.Serialization;

namespace AudioGrpc.Client.Services;

/// <summary>
/// Fetches and maintains a JWT session token from the server's
/// <c>POST /auth/token</c> endpoint and keeps it on the shared HttpClient's
/// authorization header, so every gRPC call carries a fresh token.
///
/// No-op when the server is not in JWT mode (the endpoint 404s/503s) — the
/// shared AuthToken or open mode then applies. Token refresh runs at half the
/// remaining lifetime; a failed refresh retries after 30 s. Calls that race
/// an expiry fail with Unauthenticated and the existing reconnect loops
/// retry them once the header is refreshed.
/// </summary>
public class SessionTokenProvider
{
    private static readonly TimeSpan FailureRetryDelay = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan MinRefreshInterval = TimeSpan.FromSeconds(60);

    // The gRPC client whose authorization header is kept fresh ...
    private readonly HttpClient _grpcHttp;
    // ... and a plain client for the token endpoint (the gRPC client's
    // GrpcWebHandler would frame/parse non-gRPC traffic).
    private readonly HttpClient _tokenHttp;
    // Shared bearer token (if configured) — sent to /auth/token when the
    // server requires it. Kept separate from the JWT header on _grpcHttp.
    private readonly string _sharedAuthToken;
    private readonly ILogger<SessionTokenProvider> _logger;
    private DateTimeOffset _nextRefreshUtc = DateTimeOffset.UtcNow;

    public SessionTokenProvider(HttpClient grpcHttp, ILogger<SessionTokenProvider> logger, string sharedAuthToken = "")
    {
        _grpcHttp = grpcHttp;
        _tokenHttp = new HttpClient { BaseAddress = grpcHttp.BaseAddress };
        _sharedAuthToken = sharedAuthToken;
        if (!string.IsNullOrEmpty(sharedAuthToken))
        {
            _tokenHttp.DefaultRequestHeaders.TryAddWithoutValidation("authorization", $"Bearer {sharedAuthToken}");
        }
        _logger = logger;
    }

    /// <summary>
    /// Fetches the first token (awaited once at startup) and starts the
    /// background refresh loop. Safe to call when the server is down or not
    /// in JWT mode — failures are logged and retried by the loop.
    /// </summary>
    public async Task WarmUpAsync()
    {
        await RefreshAsync();
        _ = RefreshLoopAsync();
    }

    private async Task RefreshLoopAsync()
    {
        while (true)
        {
            var delay = _nextRefreshUtc - DateTimeOffset.UtcNow;
            if (delay > TimeSpan.Zero)
            {
                await Task.Delay(delay);
            }
            await RefreshAsync();
        }
    }

    private async Task RefreshAsync()
    {
        try
        {
            var response = await _tokenHttp.PostAsync("/auth/token", null);

            if (!response.IsSuccessStatusCode)
            {
                // 404/400 = server not in JWT mode (stay on the current auth
                // mode permanently); 5xx = server trouble, retry later.
                if ((int)response.StatusCode >= 500)
                {
                    _nextRefreshUtc = DateTimeOffset.UtcNow.Add(FailureRetryDelay);
                    _logger.LogDebug("Session token endpoint returned {Status}; retrying later",
                        (int)response.StatusCode);
                }
                return;
            }

            var payload = await response.Content.ReadFromJsonAsync<TokenPayload>();
            if (payload is null || string.IsNullOrEmpty(payload.Token)) return;

            _grpcHttp.DefaultRequestHeaders.Remove("authorization");
            _grpcHttp.DefaultRequestHeaders.TryAddWithoutValidation("authorization", $"Bearer {payload.Token}");

            var remaining = payload.ExpiresAtUtc - DateTimeOffset.UtcNow;
            var interval = remaining / 2;
            if (interval < MinRefreshInterval) interval = MinRefreshInterval;
            _nextRefreshUtc = DateTimeOffset.UtcNow.Add(interval);

            _logger.LogInformation("Session token refreshed; next refresh in {Interval}", interval);
        }
        catch (Exception ex)
        {
            _logger.LogDebug(ex, "Session token refresh failed; retrying in {Delay}", FailureRetryDelay);
            _nextRefreshUtc = DateTimeOffset.UtcNow.Add(FailureRetryDelay);
        }
    }

    private sealed record TokenPayload(
        [property: JsonPropertyName("token")] string Token,
        [property: JsonPropertyName("expiresAtUtc")] DateTimeOffset ExpiresAtUtc);
}
