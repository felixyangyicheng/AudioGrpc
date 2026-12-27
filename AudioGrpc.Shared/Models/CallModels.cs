using AudioGrpc.Shared.Protos;

namespace AudioGrpc.Shared.Models;

/// <summary>
/// Represents a connected user.
/// </summary>
public class User
{
    public string UserId { get; set; } = string.Empty;
    public string Username { get; set; } = string.Empty;

    /// <summary>
    /// Last signaling activity. Used by the server-side stale-user sweep;
    /// clients that were swept recover by re-joining automatically.
    /// </summary>
    public DateTime LastSeenUtc { get; set; } = DateTime.UtcNow;
}

/// <summary>
/// Represents a pending or active call.
/// </summary>
public class CallOffer
{
    public string CallId { get; set; } = Guid.NewGuid().ToString("N");
    public string CallerId { get; set; } = string.Empty;
    public string CalleeId { get; set; } = string.Empty;
    public Protos.CallMode Mode { get; set; }
    public DateTime CreatedAt { get; set; } = DateTime.UtcNow;
}

/// <summary>
/// Represents an active call session.
/// </summary>
public class UserCall
{
    public string CallId { get; set; } = string.Empty;
    public List<string> UserIds { get; set; } = new();
    public Protos.CallMode Mode { get; set; }
    public DateTime StartedAt { get; set; } = DateTime.UtcNow;
}
