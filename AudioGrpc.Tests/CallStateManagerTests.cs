using System.Threading.Channels;
using AudioGrpc.Server.Services;
using AudioGrpc.Shared.Protos;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AudioGrpc.Tests;

/// <summary>
/// Unit tests for <see cref="CallStateManager"/>: user lifecycle, TTL sweeps,
/// offer expiry, call records and the bounded server-push event channels.
/// Time is controlled with <see cref="FakeTimeProvider"/> — no sleeps.
/// </summary>
public class CallStateManagerTests
{
    private static (CallStateManager state, FakeTimeProvider time) CreateState()
    {
        var time = new FakeTimeProvider();
        var state = new CallStateManager(NullLogger<CallStateManager>.Instance, time);
        return (state, time);
    }

    // ── User lifecycle ───────────────────────────────────────

    [Fact]
    public void AddUser_StoredAndRetrievable()
    {
        var (state, _) = CreateState();

        var user = state.AddUser("u1", "alice");

        Assert.Equal("u1", user.UserId);
        Assert.Same(user, state.GetUser("u1"));
        Assert.Contains(state.GetAllUsers(), u => u.UserId == "u1");
    }

    [Fact]
    public void AddUser_DuplicateIdKeepsFirst()
    {
        var (state, _) = CreateState();
        state.AddUser("u1", "alice");

        state.AddUser("u1", "bob");

        Assert.Equal("alice", state.GetUser("u1")!.Username);
    }

    [Fact]
    public void GetUser_UnknownReturnsNull()
    {
        var (state, _) = CreateState();
        Assert.Null(state.GetUser("nobody"));
    }

    [Fact]
    public void Touch_UpdatesLastSeen()
    {
        var (state, time) = CreateState();
        state.AddUser("u1", "alice");
        var firstSeen = state.GetUser("u1")!.LastSeenUtc;

        time.Advance(TimeSpan.FromMinutes(1));
        state.Touch("u1");

        Assert.True(state.GetUser("u1")!.LastSeenUtc > firstSeen);
    }

    [Fact]
    public void Touch_UnknownUserIsNoOp()
    {
        var (state, _) = CreateState();
        state.Touch("nobody"); // must not throw
    }

    [Fact]
    public void RemoveUser_DeletesUserAndCompletesChannel()
    {
        var (state, _) = CreateState();
        state.AddUser("u1", "alice");
        var channel = state.GetOrCreateEventChannel("u1");

        state.RemoveUser("u1");

        Assert.Null(state.GetUser("u1"));
        // The completed writer makes the client's EventStream finish promptly.
        Assert.True(channel.Reader.Completion.IsCompleted);
    }

    // ── Stale-user sweep ─────────────────────────────────────

    [Fact]
    public void Sweep_RemovesUsersIdleLongerThanTtl()
    {
        var (state, time) = CreateState();
        state.AddUser("u1", "alice");
        state.AddUser("u2", "bob");

        time.Advance(CallStateManager.UserTtl + TimeSpan.FromSeconds(1));
        var removed = state.SweepStaleUsers();

        Assert.Equal(new[] { "u1", "u2" }, removed.OrderBy(x => x, StringComparer.Ordinal));
        Assert.Empty(state.GetAllUsers());
    }

    [Fact]
    public void Sweep_KeepsRecentlyTouchedUsers()
    {
        var (state, time) = CreateState();
        state.AddUser("u1", "alice");

        time.Advance(CallStateManager.UserTtl);
        state.Touch("u1"); // activity resets the TTL clock
        time.Advance(CallStateManager.UserTtl - TimeSpan.FromSeconds(30));

        var removed = state.SweepStaleUsers();

        Assert.Empty(removed);
        Assert.NotNull(state.GetUser("u1"));
    }

    [Fact]
    public void Sweep_KeepsUserExactlyAtTtlBoundary()
    {
        var (state, time) = CreateState();
        state.AddUser("u1", "alice");

        time.Advance(CallStateManager.UserTtl); // LastSeenUtc == cutoff

        Assert.Empty(state.SweepStaleUsers());
    }

    [Fact]
    public void Sweep_MixedIdleAndActive_OnlyRemovesIdle()
    {
        var (state, time) = CreateState();
        state.AddUser("idle", "x");
        state.AddUser("active", "y");

        time.Advance(CallStateManager.UserTtl + TimeSpan.FromSeconds(1));
        state.Touch("active");
        time.Advance(TimeSpan.FromSeconds(1));

        var removed = state.SweepStaleUsers();

        Assert.Equal(new[] { "idle" }, removed);
        Assert.NotNull(state.GetUser("active"));
    }

    // ── Call offers ──────────────────────────────────────────

    [Fact]
    public void Offer_CreatedAndRetrievable()
    {
        var (state, _) = CreateState();

        var offer = state.CreateOffer("u1", "u2", CallMode.Webrtc);

        var got = state.GetOffer(offer.CallId);
        Assert.NotNull(got);
        Assert.Equal("u1", got!.CallerId);
        Assert.Equal("u2", got.CalleeId);
        Assert.Equal(CallMode.Webrtc, got.Mode);
    }

    [Fact]
    public void Offer_ValidWithinTtl()
    {
        var (state, time) = CreateState();
        var offer = state.CreateOffer("u1", "u2", CallMode.GrpcAudio);

        time.Advance(CallStateManager.OfferTtl - TimeSpan.FromSeconds(1));

        Assert.NotNull(state.GetOffer(offer.CallId));
    }

    [Fact]
    public void Offer_ExpiredAfterTtl()
    {
        var (state, time) = CreateState();
        var offer = state.CreateOffer("u1", "u2", CallMode.Webrtc);

        time.Advance(CallStateManager.OfferTtl + TimeSpan.FromSeconds(1));

        Assert.Null(state.GetOffer(offer.CallId));
    }

    [Fact]
    public void RemoveOffer_ReturnsAndDeletes()
    {
        var (state, _) = CreateState();
        var offer = state.CreateOffer("u1", "u2", CallMode.Webrtc);

        var removed = state.RemoveOffer(offer.CallId);

        Assert.Same(offer, removed);
        Assert.Null(state.GetOffer(offer.CallId));
    }

    // ── Active calls ─────────────────────────────────────────

    [Fact]
    public void Call_CreateGetRemove()
    {
        var (state, _) = CreateState();

        var call = state.CreateCall("c1", new List<string> { "u1", "u2" }, CallMode.Webrtc);

        Assert.Same(call, state.GetCall("c1"));
        Assert.Equal(new[] { "u1", "u2" }, call.UserIds);

        var removed = state.RemoveCall("c1");

        Assert.Same(call, removed);
        Assert.Null(state.GetCall("c1"));
        Assert.Null(state.RemoveCall("c1"));
    }

    // ── Event channels (server push) ─────────────────────────

    [Fact]
    public void EventChannel_SameInstancePerUser()
    {
        var (state, _) = CreateState();

        Assert.Same(state.GetOrCreateEventChannel("u1"), state.GetOrCreateEventChannel("u1"));
    }

    [Fact]
    public void EventChannel_DropsOldestWhenFull()
    {
        var (state, _) = CreateState();
        var channel = state.GetOrCreateEventChannel("u1");

        for (int i = 0; i < 300; i++)
        {
            var evt = new ServerEvent { UserListUpdate = new UserListUpdate() };
            evt.UserListUpdate.Users.Add(new UserInfo { UserId = "u" + i, Username = "user" + i });
            // DropOldest never fails: the oldest buffered item is evicted.
            Assert.True(channel.Writer.TryWrite(evt));
        }

        var received = new List<ServerEvent>();
        while (channel.Reader.TryRead(out var e)) received.Add(e);

        // 300 written into a 256-slot channel: the 44 oldest are gone.
        Assert.Equal(256, received.Count);
        Assert.Equal("user44", received[0].UserListUpdate.Users[0].Username);
        Assert.Equal("user299", received[^1].UserListUpdate.Users[0].Username);
    }

    [Fact]
    public async Task PushEvent_DeliversToUserChannel()
    {
        var (state, _) = CreateState();
        var channel = state.GetOrCreateEventChannel("u1");
        var evt = new ServerEvent { UserListUpdate = new UserListUpdate() };

        await state.PushEvent("u1", evt);

        Assert.True(channel.Reader.TryRead(out var received));
        Assert.Same(evt, received);
    }

    [Fact]
    public async Task PushEvent_UnknownUserIsNoOp()
    {
        var (state, _) = CreateState();
        await state.PushEvent("nobody", new ServerEvent()); // must not throw
    }

    [Fact]
    public async Task BroadcastUserList_EveryUserReceivesAllUsers()
    {
        var (state, _) = CreateState();
        state.AddUser("u1", "alice");
        state.AddUser("u2", "bob");
        var ch1 = state.GetOrCreateEventChannel("u1");
        var ch2 = state.GetOrCreateEventChannel("u2");

        await state.BroadcastUserList();

        Assert.True(ch1.Reader.TryRead(out var e1));
        Assert.True(ch2.Reader.TryRead(out var e2));
        Assert.Equal(new[] { "alice", "bob" },
            e1.UserListUpdate.Users.Select(u => u.Username).OrderBy(x => x, StringComparer.Ordinal));
        Assert.Equal(new[] { "alice", "bob" },
            e2.UserListUpdate.Users.Select(u => u.Username).OrderBy(x => x, StringComparer.Ordinal));
    }

    [Fact]
    public async Task BroadcastUserList_StalledClientDoesNotBlockOthers()
    {
        var (state, _) = CreateState();
        state.AddUser("u1", "alice");
        state.AddUser("u2", "bob");
        var ch1 = state.GetOrCreateEventChannel("u1");
        var ch2 = state.GetOrCreateEventChannel("u2");

        // Fill u1's channel past capacity without reading (stalled client).
        for (int i = 0; i < 300; i++)
        {
            await state.PushEvent("u1", new ServerEvent());
        }

        await state.BroadcastUserList();

        // u2 (healthy) still receives the latest broadcast.
        Assert.True(ch2.Reader.TryRead(out var e));
        Assert.Equal(2, e.UserListUpdate.Users.Count);
    }
}