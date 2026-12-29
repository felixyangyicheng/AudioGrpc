using AudioGrpc.Server.Services;
using AudioGrpc.Server.Services.InMemory;
using AudioGrpc.Shared.Protos;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AudioGrpc.Tests;

/// <summary>
/// Unit tests for <see cref="SignalingServiceImpl"/> that need deterministic
/// time (FakeTimeProvider) — e.g. the SendSignal liveness touch of both the
/// sender and the receiver.
/// </summary>
public class SignalingServiceTests
{
    private static (SignalingServiceImpl service, CallStateManager state, FakeTimeProvider time) Create()
    {
        var time = new FakeTimeProvider();
        var store = new InMemoryCallStateStore(time);
        var bus = new InMemoryRealtimeBus();
        var state = new CallStateManager(store, bus);
        var service = new SignalingServiceImpl(state, bus, NullLogger<SignalingServiceImpl>.Instance);
        return (service, state, time);
    }

    [Fact]
    public async Task SendSignal_TouchesBothSenderAndReceiver()
    {
        var (service, state, time) = Create();

        await state.AddUserAsync("alice", "alice");
        await state.AddUserAsync("bob", "bob");
        await state.CreateCallAsync("call-1", new List<string> { "alice", "bob" }, CallMode.Webrtc);

        // Record the receiver's initial last-seen (copy the value — the store
        // hands back the same mutable User object), then move time forward so
        // a touch is observable.
        var bobBeforeLastSeen = (await state.GetUserAsync("bob"))!.LastSeenUtc;
        time.Advance(TimeSpan.FromHours(1));

        // SendSignal does not dereference its ServerCallContext, so null is safe.
        await service.SendSignal(new SignalRequest
        {
            CallId = "call-1",
            FromUserId = "alice",
            ToUserId = "bob",
            Data = new SignalData { Type = "offer", Payload = "{}" }
        }, null!);

        var bobAfter = (await state.GetUserAsync("bob"))!;
        var aliceAfter = (await state.GetUserAsync("alice"))!;
        var now = time.GetUtcNow().UtcDateTime;

        // The receiver was kept alive: last-seen moved from the stale value to
        // now (it would still equal bobBeforeLastSeen otherwise).
        Assert.True(bobAfter.LastSeenUtc > bobBeforeLastSeen);
        Assert.Equal(now, bobAfter.LastSeenUtc);
        // The sender is refreshed too.
        Assert.Equal(now, aliceAfter.LastSeenUtc);
    }
}