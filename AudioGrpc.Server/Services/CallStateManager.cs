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
    /// <summary>Pending offers older than this are treated as expired (never answered).</summary>
    public static readonly TimeSpan OfferTtl = TimeSpan.FromSeconds(120);

    /// <summary>
    /// Users with no signaling activity for this long are swept by
    /// <see cref="CallStateMaintenanceService"/>. A swept client recovers on
    /// its own: its event stream is completed, it reconnects and re-joins
    /// with a fresh user id (see GrpcSignalingService.TryRejoinAsync).
    /// </summary>
    public static readonly TimeSpan UserTtl = TimeSpan.FromMinutes(5);

    private readonly ConcurrentDictionary<string, User> _users = new();
    private readonly ConcurrentDictionary<string, CallOffer> _pendingOffers = new();
    private readonly ConcurrentDictionary<string, UserCall> _activeCalls = new();

    // Event streams keyed by userId — for server->client push.
    // Bounded with DropOldest so a stalled or slow client cannot grow the
    // queue without limit; user-list updates are redundant (newest wins).
    private readonly ConcurrentDictionary<string, Channel<ServerEvent>> _eventChannels = new();

    private readonly ILogger<CallStateManager> _logger;
    private readonly TimeProvider _time;

    public CallStateManager(ILogger<CallStateManager> logger, TimeProvider timeProvider)
    {
        _logger = logger;
        _time = timeProvider;
    }

    // ── Users ────────────────────────────────────────────────

    public User AddUser(string userId, string username)
    {
        var user = new User { UserId = userId, Username = username, LastSeenUtc = _time.GetUtcNow().UtcDateTime };
        _users.TryAdd(userId, user);
        return user;
    }

    /// <summary>Records activity for a user; keeps them alive in the stale-user sweep.</summary>
    public void Touch(string userId)
    {
        if (_users.TryGetValue(userId, out var u))
            u.LastSeenUtc = _time.GetUtcNow().UtcDateTime;
    }

    public void RemoveUser(string userId)
    {
        _users.TryRemove(userId, out _);
        if (_eventChannels.TryRemove(userId, out var ch))
        {
            // Complete the writer so the client's EventStream finishes
            // promptly instead of hanging until its own timeout.
            ch.Writer.TryComplete();
        }
    }

    public User? GetUser(string userId) =>
        _users.TryGetValue(userId, out var u) ? u : null;

    public List<User> GetAllUsers() => _users.Values.ToList();

    /// <summary>
    /// Removes users not seen for longer than <see cref="UserTtl"/>.
    /// Returns the removed user ids (empty when nothing changed).
    /// </summary>
    public List<string> SweepStaleUsers()
    {
        var cutoff = _time.GetUtcNow().UtcDateTime - UserTtl;
        var removed = new List<string>();
        foreach (var (id, user) in _users)
        {
            if (user.LastSeenUtc < cutoff)
            {
                RemoveUser(id);
                removed.Add(id);
            }
        }
        return removed;
    }

    // ── Call Offers ──────────────────────────────────────────

    public CallOffer CreateOffer(string callerId, string calleeId, CallMode mode)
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
        return offer;
    }

    public CallOffer? GetOffer(string callId)
    {
        if (!_pendingOffers.TryGetValue(callId, out var o)) return null;

        // Expire offers that were never answered/declined so the dictionary
        // cannot grow without bound.
        if (_time.GetUtcNow().UtcDateTime - o.CreatedAt > OfferTtl)
        {
            _pendingOffers.TryRemove(callId, out _);
            _logger.LogDebug("Offer {CallId} expired", callId);
            return null;
        }
        return o;
    }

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
            StartedAt = _time.GetUtcNow().UtcDateTime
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
            Channel.CreateBounded<ServerEvent>(new BoundedChannelOptions(256)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.DropOldest
            }));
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
            try
            {
                await PushEvent(uid, evt);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to broadcast user list to {UserId}", uid);
            }
        }
    }
}
