using System.Linq;
using AudioGrpc.Server.Abstractions;
using AudioGrpc.Shared.Models;
using AudioGrpc.Shared.Protos;

namespace AudioGrpc.Server.Services;

/// <summary>
/// Facade over the shared call-state store (<see cref="ICallStateStore"/>)
/// and the realtime bus (<see cref="IRealtimeBus"/>). Single-instance
/// deployments use the in-memory implementations; multi-instance deployments
/// point <c>AudioGrpc:Redis</c> at a shared Redis and both implementations
/// swap underneath this facade — the gRPC services never know the difference.
/// </summary>
public class CallStateManager
{
    private readonly ICallStateStore _store;
    private readonly IRealtimeBus _bus;

    public CallStateManager(ICallStateStore store, IRealtimeBus bus)
    {
        _store = store;
        _bus = bus;
    }

    /// <summary>The realtime bus (event subscriptions for EventStream).</summary>
    public IRealtimeBus Bus => _bus;

    // ── Users ────────────────────────────────────────────────

    public Task<User> AddUserAsync(string userId, string username) =>
        _store.AddUserAsync(userId, username);

    public Task<User?> GetUserAsync(string userId) =>
        _store.GetUserAsync(userId);

    public Task<List<User>> GetAllUsersAsync() =>
        _store.GetAllUsersAsync();

    /// <summary>Records activity for a user; keeps them alive in the stale-user sweep.</summary>
    public Task TouchAsync(string userId) =>
        _store.TouchUserAsync(userId);

    public async Task RemoveUserAsync(string userId)
    {
        await _store.RemoveUserAsync(userId);
        // End the user's event stream(s) so the client self-heals promptly
        // (no-op on Redis — the heartbeat detects the removal there within
        // one interval).
        await _bus.CompleteUserAsync(userId);
    }

    /// <summary>Removes users idle longer than the user TTL.</summary>
    public Task<List<string>> SweepStaleUsersAsync() =>
        _store.SweepStaleUsersAsync();

    // ── Call offers ──────────────────────────────────────────

    public Task<CallOffer> CreateOfferAsync(string callerId, string calleeId, CallMode mode) =>
        _store.CreateOfferAsync(callerId, calleeId, mode);

    public Task<CallOffer?> GetOfferAsync(string callId) =>
        _store.GetOfferAsync(callId);

    public Task<CallOffer?> RemoveOfferAsync(string callId) =>
        _store.RemoveOfferAsync(callId);

    // ── Active calls ─────────────────────────────────────────

    public Task<UserCall> CreateCallAsync(string callId, List<string> userIds, CallMode mode) =>
        _store.CreateUserCallAsync(callId, userIds, mode);

    public Task<UserCall?> GetCallAsync(string callId) =>
        _store.GetUserCallAsync(callId);

    public Task<UserCall?> RemoveCallAsync(string callId) =>
        _store.RemoveUserCallAsync(callId);

    public Task<UserCall?> GetActiveCallForUserAsync(string userId) =>
        _store.GetActiveCallForUserAsync(userId);

    public Task<CallOffer?> GetPendingOfferForUserAsync(string userId) =>
        _store.GetPendingOfferForUserAsync(userId);

    public Task<List<CallOffer>> GetPendingOffersForCalleeAsync(string userId) =>
        _store.GetPendingOffersForCalleeAsync(userId);

    // ── Server-push events ───────────────────────────────────

    public Task PushEventAsync(string userId, ServerEvent evt) =>
        _bus.PublishUserEventAsync(userId, evt);

    public static ServerEvent BuildUserListEvent(List<User> users)
    {
        var evt = new ServerEvent { UserListUpdate = new UserListUpdate() };
        evt.UserListUpdate.Users.AddRange(
            users.Select(u => new UserInfo { UserId = u.UserId, Username = u.Username }));
        return evt;
    }

    public async Task BroadcastUserListAsync()
    {
        var users = await _store.GetAllUsersAsync();
        var evt = BuildUserListEvent(users);
        await _bus.PublishUserEventsAsync(users.Select(u => u.UserId).ToList(), evt);
    }
}