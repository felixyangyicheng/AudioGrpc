using AudioGrpc.Server.Abstractions;
using AudioGrpc.Shared.Models;
using AudioGrpc.Shared.Protos;
using StackExchange.Redis;

namespace AudioGrpc.Server.Services.Redis;

/// <summary>
/// Multi-instance call state on Redis.
///
/// Keys:
///   ag:users            ZSET  member = userId, score = last-seen unix ms
///   ag:user:{id}        HASH  { username, lastSeen }  (TTL safety net)
///   ag:offer:{callId}   HASH  { callerId, calleeId, mode }  (TTL = OfferTtl)
///   ag:call:{callId}    HASH  { userIds, mode, startedAt }  (TTL safety net)
///
/// The ZSET is authoritative for membership and the stale sweep (every
/// instance may sweep — the operations are idempotent). Redis key expiry is
/// a safety net for offers/calls; the offer TTL gives the same
/// "never-answered offers disappear" semantics as the in-memory store.
/// </summary>
public class RedisCallStateStore : ICallStateStore
{
    private const string UsersZSet = "ag:users";
    private const string UserKeyPrefix = "ag:user:";
    private const string OfferKeyPrefix = "ag:offer:";
    private const string CallKeyPrefix = "ag:call:";

    private readonly ConnectionMultiplexer _redis;
    private readonly TimeProvider _time;
    private readonly ILogger<RedisCallStateStore> _logger;
    private readonly TimeSpan _offerTtl;
    private readonly TimeSpan _userTtl;
    private readonly TimeSpan _callTtl;

    public RedisCallStateStore(TimeProvider time, ILogger<RedisCallStateStore> logger, string connectionString,
        TimeSpan? offerTtl = null, TimeSpan? userTtl = null, TimeSpan? callTtl = null)
    {
        _redis = RedisConnection.Create(connectionString, logger);
        _time = time;
        _logger = logger;
        _offerTtl = offerTtl ?? CallStateLimits.OfferTtl;
        _userTtl = userTtl ?? CallStateLimits.UserTtl;
        _callTtl = callTtl ?? CallStateLimits.CallTtl;
    }

    private IDatabase Db => _redis.GetDatabase();

    private static long ToUnixMs(DateTime dateTime) =>
        new DateTimeOffset(dateTime).ToUnixTimeMilliseconds();

    // ── Users ────────────────────────────────────────────────

    public async Task<User> AddUserAsync(string userId, string username)
    {
        var now = _time.GetUtcNow().UtcDateTime;
        var db = Db;

        await db.SortedSetAddAsync(UsersZSet, userId, ToUnixMs(now));
        await db.HashSetAsync(UserKeyPrefix + userId,
            new HashEntry[]
            {
                new("username", username),
                new("lastSeen", ToUnixMs(now))
            });
        await db.KeyExpireAsync(UserKeyPrefix + userId, _userTtl * 3);

        return new User { UserId = userId, Username = username, LastSeenUtc = now };
    }

    public async Task<User?> GetUserAsync(string userId)
    {
        var entries = await Db.HashGetAsync(UserKeyPrefix + userId, new RedisValue[] { "username", "lastSeen" });
        if (entries[0].IsNull) return null;

        return new User
        {
            UserId = userId,
            Username = entries[0]!,
            LastSeenUtc = DateTimeOffset.FromUnixTimeMilliseconds((long)entries[1]).UtcDateTime
        };
    }

    public async Task<List<User>> GetAllUsersAsync()
    {
        var db = Db;
        var members = await db.SortedSetRangeByScoreAsync(UsersZSet, 0, double.PositiveInfinity);
        if (members.Length == 0) return new List<User>();

        // Batch the per-user hash reads (one round trip).
        var batch = db.CreateBatch();
        var reads = members
            .Select(m => batch.HashGetAsync(UserKeyPrefix + m!, new RedisValue[] { "username", "lastSeen" }))
            .ToArray();
        batch.Execute();
        await Task.WhenAll(reads);

        var users = new List<User>(members.Length);
        for (int i = 0; i < members.Length; i++)
        {
            var entries = await reads[i];
            if (entries[0].IsNull) continue; // hash expired; the sweep removes the ZSET member
            users.Add(new User
            {
                UserId = members[i]!,
                Username = entries[0]!,
                LastSeenUtc = DateTimeOffset.FromUnixTimeMilliseconds((long)entries[1]).UtcDateTime
            });
        }
        return users;
    }

    public async Task TouchUserAsync(string userId)
    {
        var db = Db;
        var now = _time.GetUtcNow().UtcDateTime;

        // No-op for unknown users (the service layer reports NotFound there).
        var exists = await db.KeyExistsAsync(UserKeyPrefix + userId);
        if (!exists) return;

        await db.SortedSetAddAsync(UsersZSet, userId, ToUnixMs(now));
        await db.HashSetAsync(UserKeyPrefix + userId, new HashEntry[]
        {
            new("lastSeen", ToUnixMs(now))
        });
        await db.KeyExpireAsync(UserKeyPrefix + userId, _userTtl * 3);
    }

    public async Task RemoveUserAsync(string userId)
    {
        var db = Db;
        await db.SortedSetRemoveAsync(UsersZSet, userId);
        await db.KeyDeleteAsync(UserKeyPrefix + userId);
    }

    public async Task<List<string>> SweepStaleUsersAsync()
    {
        var db = Db;
        var cutoff = _time.GetUtcNow().UtcDateTime - _userTtl;
        var stale = await db.SortedSetRangeByScoreAsync(UsersZSet, 0, ToUnixMs(cutoff));
        if (stale.Length == 0) return new List<string>();

        var batch = db.CreateBatch();
        var removals = stale
            .Select(m => new Task[]
            {
                batch.SortedSetRemoveAsync(UsersZSet, m!),
                batch.KeyDeleteAsync(UserKeyPrefix + m!)
            })
            .SelectMany(x => x)
            .ToArray();
        batch.Execute();
        await Task.WhenAll(removals);

        return stale.Select(m => m!.ToString()).ToList();
    }

    // ── Call offers ──────────────────────────────────────────

    public async Task<CallOffer> CreateOfferAsync(string callerId, string calleeId, CallMode mode)
    {
        var callId = Guid.NewGuid().ToString("N");
        var db = Db;

        await db.HashSetAsync(OfferKeyPrefix + callId,
            new HashEntry[]
            {
                new("callerId", callerId),
                new("calleeId", calleeId),
                new("mode", (int)mode),
                new("createdAt", ToUnixMs(_time.GetUtcNow().UtcDateTime))
            });
        // Redis expiry gives the same "unanswered offers disappear" semantics
        // as the in-memory store's manual TTL check.
        await db.KeyExpireAsync(OfferKeyPrefix + callId, _offerTtl);

        // Per-caller index so GetPendingOfferForUserAsync is a single hash read.
        await db.HashSetAsync("ag:offerbycaller:" + callerId, "callId", callId);
        await db.KeyExpireAsync("ag:offerbycaller:" + callerId, _offerTtl);

        // Per-callee index (hash field per callId — several callers may ring
        // the same user) so GetPendingOffersForCalleeAsync can find and cancel
        // a leaving callee's offers.
        await db.HashSetAsync("ag:offertocallee:" + calleeId, callId,
            ToUnixMs(_time.GetUtcNow().UtcDateTime));
        await db.KeyExpireAsync("ag:offertocallee:" + calleeId, _offerTtl);

        return new CallOffer
        {
            CallId = callId,
            CallerId = callerId,
            CalleeId = calleeId,
            Mode = mode,
            CreatedAt = _time.GetUtcNow().UtcDateTime
        };
    }

    public async Task<CallOffer?> GetOfferAsync(string callId)
    {
        var entries = await Db.HashGetAsync(OfferKeyPrefix + callId,
            new RedisValue[] { "callerId", "calleeId", "mode" });
        if (entries[0].IsNull) return null;

        return new CallOffer
        {
            CallId = callId,
            CallerId = entries[0]!,
            CalleeId = entries[1]!,
            Mode = (CallMode)(int)entries[2]
        };
    }

    public async Task<CallOffer?> RemoveOfferAsync(string callId)
    {
        var db = Db;
        var offer = await GetOfferAsync(callId);
        await db.KeyDeleteAsync(OfferKeyPrefix + callId);
        if (offer != null)
        {
            await db.KeyDeleteAsync("ag:offerbycaller:" + offer.CallerId);
            await db.HashDeleteAsync("ag:offertocallee:" + offer.CalleeId, callId);
        }
        return offer;
    }

    // ── Active calls ─────────────────────────────────────────

    public async Task<UserCall> CreateUserCallAsync(string callId, List<string> userIds, CallMode mode)
    {
        var db = Db;
        var now = _time.GetUtcNow().UtcDateTime;

        await db.HashSetAsync(CallKeyPrefix + callId,
            new HashEntry[]
            {
                new("userIds", string.Join(',', userIds)),
                new("mode", (int)mode),
                new("startedAt", ToUnixMs(now))
            });
        await db.KeyExpireAsync(CallKeyPrefix + callId, _callTtl);

        // Per-user index so GetActiveCallForUserAsync is a single hash read.
        foreach (var uid in userIds)
        {
            await db.HashSetAsync("ag:usercall:" + uid, "callId", callId);
            await db.KeyExpireAsync("ag:usercall:" + uid, _callTtl);
        }

        return new UserCall { CallId = callId, UserIds = userIds, Mode = mode, StartedAt = now };
    }

    public async Task<UserCall?> GetUserCallAsync(string callId)
    {
        var entries = await Db.HashGetAsync(CallKeyPrefix + callId,
            new RedisValue[] { "userIds", "mode", "startedAt" });
        if (entries[0].IsNull) return null;

        return new UserCall
        {
            CallId = callId,
            UserIds = entries[0]!.ToString().Split(',', StringSplitOptions.RemoveEmptyEntries).ToList(),
            Mode = (CallMode)(int)entries[1],
            StartedAt = DateTimeOffset.FromUnixTimeMilliseconds((long)entries[2]).UtcDateTime
        };
    }

    public async Task<UserCall?> RemoveUserCallAsync(string callId)
    {
        var db = Db;
        var call = await GetUserCallAsync(callId);
        await db.KeyDeleteAsync(CallKeyPrefix + callId);
        if (call != null)
        {
            foreach (var uid in call.UserIds)
                await db.KeyDeleteAsync("ag:usercall:" + uid);
        }
        return call;
    }

    public async Task<UserCall?> GetActiveCallForUserAsync(string userId)
    {
        var callId = await Db.HashGetAsync("ag:usercall:" + userId, "callId");
        if (callId.IsNull) return null;
        return await GetUserCallAsync(callId!);
    }

    public async Task<CallOffer?> GetPendingOfferForUserAsync(string userId)
    {
        var callId = await Db.HashGetAsync("ag:offerbycaller:" + userId, "callId");
        if (callId.IsNull) return null;
        return await GetOfferAsync(callId!);
    }

    public async Task<List<CallOffer>> GetPendingOffersForCalleeAsync(string userId)
    {
        var db = Db;
        var key = "ag:offertocallee:" + userId;
        var entries = await db.HashGetAllAsync(key);
        if (entries.Length == 0) return new List<CallOffer>();

        var result = new List<CallOffer>(entries.Length);
        var stale = new List<RedisValue>(entries.Length);
        foreach (var entry in entries)
        {
            var offer = await GetOfferAsync(entry.Name.ToString());
            if (offer != null) result.Add(offer);
            else stale.Add(entry.Name); // offer expired or was answered/declined
        }

        // Prune index fields whose offer is gone so the index cannot grow stale.
        if (stale.Count > 0)
            await db.HashDeleteAsync(key, stale.ToArray());

        return result;
    }
}
