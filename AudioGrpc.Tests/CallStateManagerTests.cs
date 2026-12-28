using AudioGrpc.Server.Abstractions;
using AudioGrpc.Server.Services;
using AudioGrpc.Server.Services.InMemory;
using AudioGrpc.Shared.Protos;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AudioGrpc.Tests;

/// <summary>
/// Unit tests for the <see cref="CallStateManager"/> facade over the
/// in-memory store: user lifecycle, TTL sweeps, offer expiry and call
/// records. Time is controlled with <see cref="FakeTimeProvider"/> — no sleeps.
/// Realtime-bus behaviour (bounded channels, delivery) lives in
/// <see cref="RealtimeBusTests"/>.
/// </summary>
public class CallStateManagerTests
{
    private static (CallStateManager state, FakeTimeProvider time) CreateState()
    {
        var time = new FakeTimeProvider();
        var state = new CallStateManager(
            new InMemoryCallStateStore(time),
            new InMemoryRealtimeBus());
        return (state, time);
    }

    // ── User lifecycle ───────────────────────────────────────

    [Fact]
    public async Task AddUser_StoredAndRetrievable()
    {
        var (state, _) = CreateState();

        var user = await state.AddUserAsync("u1", "alice");

        Assert.Equal("u1", user.UserId);
        Assert.Same(user, await state.GetUserAsync("u1"));
        Assert.Contains(await state.GetAllUsersAsync(), u => u.UserId == "u1");
    }

    [Fact]
    public async Task AddUser_DuplicateIdKeepsFirst()
    {
        var (state, _) = CreateState();
        await state.AddUserAsync("u1", "alice");

        await state.AddUserAsync("u1", "bob");

        Assert.Equal("alice", (await state.GetUserAsync("u1"))!.Username);
    }

    [Fact]
    public async Task GetUser_UnknownReturnsNull()
    {
        var (state, _) = CreateState();
        Assert.Null(await state.GetUserAsync("nobody"));
    }

    [Fact]
    public async Task Touch_UpdatesLastSeen()
    {
        var (state, time) = CreateState();
        await state.AddUserAsync("u1", "alice");
        var firstSeen = (await state.GetUserAsync("u1"))!.LastSeenUtc;

        time.Advance(TimeSpan.FromMinutes(1));
        await state.TouchAsync("u1");

        Assert.True((await state.GetUserAsync("u1"))!.LastSeenUtc > firstSeen);
    }

    [Fact]
    public async Task Touch_UnknownUserIsNoOp()
    {
        var (state, _) = CreateState();
        await state.TouchAsync("nobody"); // must not throw
    }

    [Fact]
    public async Task RemoveUser_DeletesUser()
    {
        var (state, _) = CreateState();
        await state.AddUserAsync("u1", "alice");

        await state.RemoveUserAsync("u1");

        Assert.Null(await state.GetUserAsync("u1"));
    }

    // ── Stale-user sweep ─────────────────────────────────────

    [Fact]
    public async Task Sweep_RemovesUsersIdleLongerThanTtl()
    {
        var (state, time) = CreateState();
        await state.AddUserAsync("u1", "alice");
        await state.AddUserAsync("u2", "bob");

        time.Advance(CallStateLimits.UserTtl + TimeSpan.FromSeconds(1));
        var removed = await state.SweepStaleUsersAsync();

        Assert.Equal(new[] { "u1", "u2" }, removed.OrderBy(x => x, StringComparer.Ordinal));
        Assert.Empty(await state.GetAllUsersAsync());
    }

    [Fact]
    public async Task Sweep_KeepsRecentlyTouchedUsers()
    {
        var (state, time) = CreateState();
        await state.AddUserAsync("u1", "alice");

        time.Advance(CallStateLimits.UserTtl);
        await state.TouchAsync("u1"); // activity resets the TTL clock
        time.Advance(CallStateLimits.UserTtl - TimeSpan.FromSeconds(30));

        var removed = await state.SweepStaleUsersAsync();

        Assert.Empty(removed);
        Assert.NotNull(await state.GetUserAsync("u1"));
    }

    [Fact]
    public async Task Sweep_KeepsUserExactlyAtTtlBoundary()
    {
        var (state, time) = CreateState();
        await state.AddUserAsync("u1", "alice");

        time.Advance(CallStateLimits.UserTtl); // LastSeenUtc == cutoff

        Assert.Empty(await state.SweepStaleUsersAsync());
    }

    [Fact]
    public async Task Sweep_MixedIdleAndActive_OnlyRemovesIdle()
    {
        var (state, time) = CreateState();
        await state.AddUserAsync("idle", "x");
        await state.AddUserAsync("active", "y");

        time.Advance(CallStateLimits.UserTtl + TimeSpan.FromSeconds(1));
        await state.TouchAsync("active");
        time.Advance(TimeSpan.FromSeconds(1));

        var removed = await state.SweepStaleUsersAsync();

        Assert.Equal(new[] { "idle" }, removed);
        Assert.NotNull(await state.GetUserAsync("active"));
    }

    // ── Call offers ──────────────────────────────────────────

    [Fact]
    public async Task Offer_CreatedAndRetrievable()
    {
        var (state, _) = CreateState();

        var offer = await state.CreateOfferAsync("u1", "u2", CallMode.Webrtc);

        var got = await state.GetOfferAsync(offer.CallId);
        Assert.NotNull(got);
        Assert.Equal("u1", got!.CallerId);
        Assert.Equal("u2", got.CalleeId);
        Assert.Equal(CallMode.Webrtc, got.Mode);
    }

    [Fact]
    public async Task Offer_ValidWithinTtl()
    {
        var (state, time) = CreateState();
        var offer = await state.CreateOfferAsync("u1", "u2", CallMode.GrpcAudio);

        time.Advance(CallStateLimits.OfferTtl - TimeSpan.FromSeconds(1));

        Assert.NotNull(await state.GetOfferAsync(offer.CallId));
    }

    [Fact]
    public async Task Offer_ExpiredAfterTtl()
    {
        var (state, time) = CreateState();
        var offer = await state.CreateOfferAsync("u1", "u2", CallMode.Webrtc);

        time.Advance(CallStateLimits.OfferTtl + TimeSpan.FromSeconds(1));

        Assert.Null(await state.GetOfferAsync(offer.CallId));
    }

    [Fact]
    public async Task RemoveOffer_ReturnsAndDeletes()
    {
        var (state, _) = CreateState();
        var offer = await state.CreateOfferAsync("u1", "u2", CallMode.Webrtc);

        var removed = await state.RemoveOfferAsync(offer.CallId);

        Assert.Same(offer, removed);
        Assert.Null(await state.GetOfferAsync(offer.CallId));
    }

    // ── Active calls ─────────────────────────────────────────

    [Fact]
    public async Task Call_CreateGetRemove()
    {
        var (state, _) = CreateState();

        var call = await state.CreateCallAsync("c1", new List<string> { "u1", "u2" }, CallMode.Webrtc);

        Assert.Same(call, await state.GetCallAsync("c1"));
        Assert.Equal(new[] { "u1", "u2" }, call.UserIds);

        var removed = await state.RemoveCallAsync("c1");

        Assert.Same(call, removed);
        Assert.Null(await state.GetCallAsync("c1"));
        Assert.Null(await state.RemoveCallAsync("c1"));
    }
}