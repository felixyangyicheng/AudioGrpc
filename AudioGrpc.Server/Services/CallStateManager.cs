using System.Collections.Concurrent;
using System.Threading.Channels;
using AudioGrpc.Shared.Models;
using AudioGrpc.Shared.Protos;

namespace AudioGrpc.Server.Services;

/// <summary>
/// In-memory state for users, pending offers, and active calls.
/// </summary>
public class CallStateManager
{
    private readonly ConcurrentDictionary<string, User> _users = new();
    private readonly ConcurrentDictionary<string, CallOffer> _pendingOffers = new();
    private readonly ConcurrentDictionary<string, UserCall> _activeCalls = new();

    // Event streams keyed by userId — for server->client push
    private readonly ConcurrentDictionary<string, Channel<ServerEvent>> _eventChannels = new();

    // ── Users ────────────────────────────────────────────────

    public User AddUser(string userId, string username)
    {
        var user = new User { UserId = userId, Username = username };
        _users.TryAdd(userId, user);
        return user;
    }

    public void RemoveUser(string userId)
    {
        _users.TryRemove(userId, out _);
        _eventChannels.TryRemove(userId, out _);
    }

    public User? GetUser(string userId) =>
        _users.TryGetValue(userId, out var u) ? u : null;

    public List<User> GetAllUsers() => _users.Values.ToList();

    // ── Call Offers ──────────────────────────────────────────

    public CallOffer CreateOffer(string callerId, string calleeId, CallMode mode)
    {
        var offer = new CallOffer
        {
            CallId = Guid.NewGuid().ToString("N"),
            CallerId = callerId,
            CalleeId = calleeId,
            Mode = mode,
            CreatedAt = DateTime.UtcNow
        };
        _pendingOffers[offer.CallId] = offer;
        return offer;
    }

    public CallOffer? GetOffer(string callId) =>
        _pendingOffers.TryGetValue(callId, out var o) ? o : null;

    public CallOffer? RemoveOffer(string callId)
    {
        _pendingOffers.TryRemove(callId, out var o);
        return o;
    }

    // ── Active Calls ─────────────────────────────────────────

    public UserCall CreateCall(string callId, List<string> userIds, CallMode mode)
    {
        var call = new UserCall
        {
            CallId = callId,
            UserIds = userIds,
            Mode = mode,
            StartedAt = DateTime.UtcNow
        };
        _activeCalls[callId] = call;
        return call;
    }

    public UserCall? GetCall(string callId) =>
        _activeCalls.TryGetValue(callId, out var c) ? c : null;

    public UserCall? RemoveCall(string callId)
    {
        _activeCalls.TryRemove(callId, out var c);
        return c;
    }

    // ── Event Channels (server push) ────────────────────────

    public Channel<ServerEvent> GetOrCreateEventChannel(string userId)
    {
        return _eventChannels.GetOrAdd(userId, _ =>
            Channel.CreateUnbounded<ServerEvent>(
                new UnboundedChannelOptions { SingleReader = true, SingleWriter = false }));
    }

    public async Task PushEvent(string userId, ServerEvent evt)
    {
        if (_eventChannels.TryGetValue(userId, out var ch))
        {
            await ch.Writer.WriteAsync(evt);
        }
    }

    public async Task BroadcastUserList()
    {
        var users = GetAllUsers();
        var evt = new ServerEvent
        {
            UserListUpdate = new UserListUpdate()
        };
        evt.UserListUpdate.Users.AddRange(
            users.Select(u => new UserInfo { UserId = u.UserId, Username = u.Username }));

        foreach (var uid in _users.Keys)
        {
            await PushEvent(uid, evt);
        }
    }
}
