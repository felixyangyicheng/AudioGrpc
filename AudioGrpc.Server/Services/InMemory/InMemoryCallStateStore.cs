using System.Collections.Concurrent;
using AudioGrpc.Server.Abstractions;
using AudioGrpc.Shared.Models;
using AudioGrpc.Shared.Protos;

namespace AudioGrpc.Server.Services.InMemory;

/// <summary>
/// Single-instance call state: concurrent dictionaries with TTL sweeps,
/// exactly the semantics the original in-process CallStateManager had.
/// </summary>
public class InMemoryCallStateStore : ICallStateStore
{
    private readonly ConcurrentDictionary<string, User> _users = new();
    private readonly ConcurrentDictionary<string, CallOffer> _pendingOffers = new();
    private readonly ConcurrentDictionary<string, UserCall> _activeCalls = new();
    private readonly TimeProvider _time;

    public InMemoryCallStateStore(TimeProvider time)
    {
        _time = time;
    }

    // ── Users ────────────────────────────────────────────────

    public Task<User> AddUserAsync(string userId, string username)
    {
        var user = new User
        {
            UserId = userId,
            Username = username,
            LastSeenUtc = _time.GetUtcNow().UtcDateTime
        };
        _users.TryAdd(userId, user);
        return Task.FromResult(user);
    }

    public Task<User?> GetUserAsync(string userId) =>
        Task.FromResult(_users.TryGetValue(userId, out var u) ? u : null);

    public Task<List<User>> GetAllUsersAsync() =>
        Task.FromResult(_users.Values.ToList());

    public Task TouchUserAsync(string userId)
    {
        if (_users.TryGetValue(userId, out var u))
            u.LastSeenUtc = _time.GetUtcNow().UtcDateTime;
        return Task.CompletedTask;
    }

    public Task RemoveUserAsync(string userId)
    {
        _users.TryRemove(userId, out _);
        return Task.CompletedTask;
    }

    public Task<List<string>> SweepStaleUsersAsync()
    {
        var cutoff = _time.GetUtcNow().UtcDateTime - CallStateLimits.UserTtl;
        var removed = new List<string>();
        foreach (var (id, user) in _users)
        {
            if (user.LastSeenUtc < cutoff)
            {
                _users.TryRemove(id, out _);
                removed.Add(id);
            }
        }
        return Task.FromResult(removed);
    }

    // ── Call offers ──────────────────────────────────────────

    public Task<CallOffer> CreateOfferAsync(string callerId, string calleeId, CallMode mode)
    {
        var offer = new CallOffer
        {
            CallId = Guid.NewGuid().ToString("N"),
            CallerId = callerId,
            CalleeId = calleeId,
            Mode = mode,
            CreatedAt = _time.GetUtcNow().UtcDateTime
        };
        _pendingOffers[offer.CallId] = offer;
        return Task.FromResult(offer);
    }

    public Task<CallOffer?> GetOfferAsync(string callId)
    {
        if (!_pendingOffers.TryGetValue(callId, out var o)) return Task.FromResult<CallOffer?>(null);

        // Expire offers that were never answered/declined so the dictionary
        // cannot grow without bound.
        if (_time.GetUtcNow().UtcDateTime - o.CreatedAt > CallStateLimits.OfferTtl)
        {
            _pendingOffers.TryRemove(callId, out _);
            return Task.FromResult<CallOffer?>(null);
        }
        return Task.FromResult<CallOffer?>(o);
    }

    public Task<CallOffer?> RemoveOfferAsync(string callId)
    {
        _pendingOffers.TryRemove(callId, out var o);
        return Task.FromResult(o);
    }

    // ── Active calls ─────────────────────────────────────────

    public Task<UserCall> CreateUserCallAsync(string callId, List<string> userIds, CallMode mode)
    {
        var call = new UserCall
        {
            CallId = callId,
            UserIds = userIds,
            Mode = mode,
            StartedAt = _time.GetUtcNow().UtcDateTime
        };
        _activeCalls[callId] = call;
        return Task.FromResult(call);
    }

    public Task<UserCall?> GetUserCallAsync(string callId) =>
        Task.FromResult(_activeCalls.TryGetValue(callId, out var c) ? c : null);

    public Task<UserCall?> RemoveUserCallAsync(string callId)
    {
        _activeCalls.TryRemove(callId, out var c);
        return Task.FromResult(c);
    }

    public Task<UserCall?> GetActiveCallForUserAsync(string userId) =>
        Task.FromResult(_activeCalls.Values.FirstOrDefault(c => c.UserIds.Contains(userId)));

    public Task<CallOffer?> GetPendingOfferForUserAsync(string userId)
    {
        var now = _time.GetUtcNow().UtcDateTime;
        var offer = _pendingOffers.Values.FirstOrDefault(o =>
            o.CallerId == userId && now - o.CreatedAt <= CallStateLimits.OfferTtl);
        return Task.FromResult(offer);
    }

    public Task<List<CallOffer>> GetPendingOffersForCalleeAsync(string userId)
    {
        var now = _time.GetUtcNow().UtcDateTime;
        var offers = _pendingOffers.Values
            .Where(o => o.CalleeId == userId && now - o.CreatedAt <= CallStateLimits.OfferTtl)
            .ToList();
        return Task.FromResult(offers);
    }
}