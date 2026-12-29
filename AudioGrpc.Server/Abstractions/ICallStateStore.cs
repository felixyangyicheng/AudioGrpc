using AudioGrpc.Shared.Models;
using AudioGrpc.Shared.Protos;

namespace AudioGrpc.Server.Abstractions;

/// <summary>
/// Shared call state: users, pending offers and active calls. Two
/// implementations exist — <c>InMemoryCallStateStore</c> (single instance)
/// and <c>RedisCallStateStore</c> (multiple instances share one Redis).
/// All operations are asynchronous because the Redis implementation is I/O
/// bound.
/// </summary>
public interface ICallStateStore
{
    // ── Users ────────────────────────────────────────────────
    Task<User> AddUserAsync(string userId, string username);
    Task<User?> GetUserAsync(string userId);
    Task<List<User>> GetAllUsersAsync();
    Task TouchUserAsync(string userId);
    Task RemoveUserAsync(string userId);

    /// <summary>Removes users idle longer than <see cref="CallStateLimits.UserTtl"/>;
    /// returns the removed user ids (idempotent across instances).</summary>
    Task<List<string>> SweepStaleUsersAsync();

    // ── Call offers ──────────────────────────────────────────
    Task<CallOffer> CreateOfferAsync(string callerId, string calleeId, CallMode mode);
    Task<CallOffer?> GetOfferAsync(string callId);
    Task<CallOffer?> RemoveOfferAsync(string callId);

    // ── Active calls ─────────────────────────────────────────
    Task<UserCall> CreateUserCallAsync(string callId, List<string> userIds, CallMode mode);
    Task<UserCall?> GetUserCallAsync(string callId);
    Task<UserCall?> RemoveUserCallAsync(string callId);

    /// <summary>Finds the active call (if any) that contains <paramref name="userId"/>.</summary>
    Task<UserCall?> GetActiveCallForUserAsync(string userId);

    /// <summary>Finds the pending offer (if any) created by <paramref name="userId"/>.</summary>
    Task<CallOffer?> GetPendingOfferForUserAsync(string userId);

    /// <summary>Finds every pending offer targeting <paramref name="userId"/>
    /// as the callee (several callers may ring the same user at once). Used
    /// to cancel a leaving callee's offers so callers are not orphaned.</summary>
    Task<List<CallOffer>> GetPendingOffersForCalleeAsync(string userId);
}