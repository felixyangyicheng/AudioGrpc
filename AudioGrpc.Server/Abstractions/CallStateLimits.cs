namespace AudioGrpc.Server.Abstractions;

/// <summary>
/// Shared call-state limits. Kept in one place so the in-memory and Redis
/// stores (and tests) agree on expiry behaviour.
/// </summary>
public static class CallStateLimits
{
    /// <summary>Pending offers older than this are treated as expired (never answered).</summary>
    public static readonly TimeSpan OfferTtl = TimeSpan.FromSeconds(120);

    /// <summary>
    /// Users with no signaling activity for this long are swept by
    /// <see cref="AudioGrpc.Server.Services.CallStateMaintenanceService"/>. A
    /// swept client recovers on its own: its event stream is completed, it
    /// reconnects and re-joins with a fresh user id.
    /// </summary>
    public static readonly TimeSpan UserTtl = TimeSpan.FromMinutes(5);

    /// <summary>Safety-net TTL for active call records (removed on EndCall).</summary>
    public static readonly TimeSpan CallTtl = TimeSpan.FromHours(24);
}