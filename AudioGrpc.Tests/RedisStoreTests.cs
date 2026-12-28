using AudioGrpc.Server.Services.Redis;
using AudioGrpc.Shared.Protos;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;
using Xunit;

namespace AudioGrpc.Tests;

/// <summary>
/// Skips the test when no Redis is reachable at localhost:6379. CI provides
/// one as a service container; local runs execute only when Redis is up
/// (e.g. via docker-compose).
/// </summary>
public sealed class RedisFactAttribute : FactAttribute
{
    public RedisFactAttribute()
    {
        if (!RedisProbe.IsAvailable)
            Skip = "Redis not available at localhost:6379";
    }
}

public static class RedisProbe
{
    public static readonly bool IsAvailable = Probe();

    private static bool Probe()
    {
        try
        {
            using var mux = ConnectionMultiplexer.Connect(new ConfigurationOptions
            {
                EndPoints = { "localhost:6379" },
                AbortOnConnectFail = false,
                ConnectTimeout = 1500
            });
            return mux.IsConnected;
        }
        catch
        {
            return false;
        }
    }
}

/// <summary>
/// Integration tests for the Redis-backed state store and realtime bus —
/// the multi-instance path. Two bus instances talking through one Redis
/// prove cross-instance delivery end to end.
/// </summary>
public class RedisStoreTests : IAsyncLifetime
{
    private const string Connection = "localhost:6379";

    private ConnectionMultiplexer _redis = null!;
    private IDatabase _db = null!;

    public async Task InitializeAsync()
    {
        _redis = await ConnectionMultiplexer.ConnectAsync(new ConfigurationOptions
        {
            EndPoints = { Connection },
            AbortOnConnectFail = false,
            ConnectTimeout = 2000
        });
        _db = _redis.GetDatabase();
        await FlushAsync();
    }

    public async Task DisposeAsync()
    {
        await FlushAsync();
        await _redis.CloseAsync();
    }

    private async Task FlushAsync()
    {
        var server = _redis.GetServer(_redis.GetEndPoints().First());
        var keys = server.Keys(pattern: "ag:*").ToArray();
        if (keys.Length > 0) await _db.KeyDeleteAsync(keys);
    }

    private static RedisCallStateStore CreateStore(FakeTimeProvider time, TimeSpan? offerTtl = null) =>
        new(time, NullLogger<RedisCallStateStore>.Instance, Connection,
            offerTtl: offerTtl ?? AudioGrpc.Server.Abstractions.CallStateLimits.OfferTtl);

    // ── Store: user lifecycle ────────────────────────────────

    [RedisFact]
    public async Task Store_UserLifecycleAndSweep()
    {
        var time = new FakeTimeProvider();
        var store = CreateStore(time);

        var alice = await store.AddUserAsync("u1", "alice");
        await store.AddUserAsync("u2", "bob");

        Assert.Equal("alice", (await store.GetUserAsync("u1"))!.Username);
        var all = await store.GetAllUsersAsync();
        Assert.Equal(2, all.Count);
        Assert.Contains(all, u => u.UserId == "u1" && u.Username == "alice");

        // Touch updates last-seen (fake clock).
        var firstSeen = (await store.GetUserAsync("u1"))!.LastSeenUtc;
        time.Advance(TimeSpan.FromMinutes(1));
        await store.TouchUserAsync("u1");
        Assert.True((await store.GetUserAsync("u1"))!.LastSeenUtc > firstSeen);

        // Sweep removes only users idle past the TTL.
        time.Advance(AudioGrpc.Server.Abstractions.CallStateLimits.UserTtl + TimeSpan.FromSeconds(1));
        await store.TouchUserAsync("u2"); // hmm — touch uses fake clock — u2 fresh again
        var removed = await store.SweepStaleUsersAsync();

        Assert.Equal(new[] { "u1" }, removed);
        Assert.Null(await store.GetUserAsync("u1"));
        Assert.NotNull(await store.GetUserAsync("u2"));

        await store.RemoveUserAsync("u2");
        Assert.Null(await store.GetUserAsync("u2"));
        Assert.Empty(await store.GetAllUsersAsync());
    }

    [RedisFact]
    public async Task Store_TouchUnknownUserIsNoOp()
    {
        var store = CreateStore(new FakeTimeProvider());
        await store.TouchUserAsync("ghost"); // must not throw or create
        Assert.Null(await store.GetUserAsync("ghost"));
    }

    [RedisFact]
    public async Task Store_OfferLifecycleAndExpiry()
    {
        // 1-second TTL so expiry is observable without waiting minutes.
        var store = CreateStore(new FakeTimeProvider(), offerTtl: TimeSpan.FromSeconds(1));

        var offer = await store.CreateOfferAsync("u1", "u2", CallMode.Webrtc);
        var got = await store.GetOfferAsync(offer.CallId);
        Assert.NotNull(got);
        Assert.Equal("u1", got!.CallerId);
        Assert.Equal(CallMode.Webrtc, got.Mode);

        await Task.Delay(1300); // real-time Redis expiry
        Assert.Null(await store.GetOfferAsync(offer.CallId));

        var removed = await store.RemoveOfferAsync(offer.CallId);
        Assert.Null(removed); // already expired
    }

    [RedisFact]
    public async Task Store_CallLifecycle()
    {
        var store = CreateStore(new FakeTimeProvider());

        var call = await store.CreateUserCallAsync("c1", new List<string> { "u1", "u2" }, CallMode.GrpcAudio);
        var got = await store.GetUserCallAsync("c1");
        Assert.NotNull(got);
        Assert.Equal(new[] { "u1", "u2" }, got!.UserIds);
        Assert.Equal(CallMode.GrpcAudio, got.Mode);

        var removed = await store.RemoveUserCallAsync("c1");
        Assert.NotNull(removed);
        Assert.Null(await store.GetUserCallAsync("c1"));
        Assert.Null(await store.RemoveUserCallAsync("c1"));
    }

    // ── Bus: cross-instance delivery ─────────────────────────

    [RedisFact]
    public async Task Bus_EventPublishedOnOneInstanceArrivesOnAnother()
    {
        await using var bus1 = new RedisRealtimeBus(NullLogger<RedisRealtimeBus>.Instance, Connection);
        await using var bus2 = new RedisRealtimeBus(NullLogger<RedisRealtimeBus>.Instance, Connection);

        var received = new TaskCompletionSource<ServerEvent>(TaskCreationOptions.RunContinuationsAsynchronously);
        var sub = bus2.SubscribeUser("u1", evt => { received.TrySetResult(evt); return Task.CompletedTask; },
            CancellationToken.None);
        await sub.Ready;
        // Give the SUBSCRIBE round trip a moment to propagate to the Redis server.
        await Task.Delay(200);

        var evt = new ServerEvent { UserListUpdate = new UserListUpdate() };
        evt.UserListUpdate.Users.Add(new UserInfo { UserId = "u1", Username = "alice" });
        await bus1.PublishUserEventAsync("u1", evt);

        var completed = await Task.WhenAny(received.Task, Task.Delay(5000));
        Assert.Same(received.Task, completed);
        Assert.Equal("alice", received.Task.Result.UserListUpdate.Users[0].Username);

        await sub.DisposeAsync();
    }

    [RedisFact]
    public async Task Bus_AudioPublishedOnOneInstanceArrivesOnAnother()
    {
        await using var bus1 = new RedisRealtimeBus(NullLogger<RedisRealtimeBus>.Instance, Connection);
        await using var bus2 = new RedisRealtimeBus(NullLogger<RedisRealtimeBus>.Instance, Connection);

        var received = new TaskCompletionSource<AudioChunk>(TaskCreationOptions.RunContinuationsAsynchronously);
        var sub = bus2.SubscribeCallAudio("call-1",
            chunk => { received.TrySetResult(chunk); return Task.CompletedTask; }, CancellationToken.None);
        await sub.Ready;
        await Task.Delay(200);

        var chunk = new AudioChunk { CallId = "call-1", FromUserId = "u1", SequenceNumber = 42 };
        await bus1.PublishCallAudioAsync("call-1", chunk);

        var completed = await Task.WhenAny(received.Task, Task.Delay(5000));
        Assert.Same(received.Task, completed);
        Assert.Equal(42, received.Task.Result.SequenceNumber);

        await sub.DisposeAsync();
    }

    [RedisFact]
    public async Task Bus_DisposedSubscriptionStopsDelivery()
    {
        await using var bus1 = new RedisRealtimeBus(NullLogger<RedisRealtimeBus>.Instance, Connection);
        await using var bus2 = new RedisRealtimeBus(NullLogger<RedisRealtimeBus>.Instance, Connection);

        var count = 0;
        var sub = bus2.SubscribeUser("u1", _ => { Interlocked.Increment(ref count); return Task.CompletedTask; },
            CancellationToken.None);
        await sub.Ready;
        await Task.Delay(200);

        await bus1.PublishUserEventAsync("u1", new ServerEvent());
        await Task.Delay(300);
        Assert.Equal(1, count);

        await sub.DisposeAsync();
        await Task.Delay(300);
        await bus1.PublishUserEventAsync("u1", new ServerEvent());
        await Task.Delay(300);
        Assert.Equal(1, count); // no more deliveries after dispose
    }
}

