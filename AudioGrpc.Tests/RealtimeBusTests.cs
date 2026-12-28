using AudioGrpc.Server.Services.InMemory;
using AudioGrpc.Shared.Protos;
using Xunit;

namespace AudioGrpc.Tests;

/// <summary>
/// Unit tests for the in-process realtime bus: bounded per-user event
/// delivery (DropOldest), call-audio fan-out and subscription teardown.
/// </summary>
public class RealtimeBusTests
{
    private static ServerEvent UserListEvent(string username)
    {
        var evt = new ServerEvent { UserListUpdate = new UserListUpdate() };
        evt.UserListUpdate.Users.Add(new UserInfo { UserId = "u", Username = username });
        return evt;
    }

    /// <summary>Waits until <paramref name="condition"/> holds (bounded poll).</summary>
    private static async Task WaitForAsync(Func<bool> condition, int timeoutMs = 3000)
    {
        var deadline = DateTime.UtcNow.AddMilliseconds(timeoutMs);
        while (!condition() && DateTime.UtcNow < deadline)
            await Task.Delay(10);
        Assert.True(condition(), "condition not met in time");
    }

    // ── User events ──────────────────────────────────────────

    [Fact]
    public async Task SubscribeUser_DeliversPublishedEvents()
    {
        var bus = new InMemoryRealtimeBus();
        var received = new List<ServerEvent>();
        var sub = bus.SubscribeUser("u1", e => { received.Add(e); return Task.CompletedTask; }, CancellationToken.None);
        await sub.Ready;

        var evt = UserListEvent("alice");
        await bus.PublishUserEventAsync("u1", evt);

        await WaitForAsync(() => received.Count == 1);
        Assert.Same(evt, received[0]);
        await sub.DisposeAsync();
    }

    [Fact]
    public async Task PublishUserEvent_UnknownUserIsNoOp()
    {
        var bus = new InMemoryRealtimeBus();
        await bus.PublishUserEventAsync("nobody", new ServerEvent()); // must not throw
    }

    [Fact]
    public async Task SubscribeUser_StalledHandler_DropsOldestBeyondCapacity()
    {
        var bus = new InMemoryRealtimeBus();

        // The handler signals once it is blocked, so the drop accounting
        // below is deterministic: exactly one event is in flight while 299
        // more are published into the 256-slot channel.
        var handlerBlocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var received = new List<ServerEvent>();
        var sub = bus.SubscribeUser("u1", async e =>
        {
            handlerBlocked.TrySetResult();
            await gate.Task;
            received.Add(e);
        }, CancellationToken.None);
        await sub.Ready;

        await bus.PublishUserEventAsync("u1", UserListEvent("user0"));
        await handlerBlocked.Task; // the reader picked up user0 and is now blocked

        for (int i = 1; i < 300; i++)
            await bus.PublishUserEventAsync("u1", UserListEvent("user" + i));

        // 299 more published: the first 256 fill the buffer (user1..user256),
        // the remaining 43 evict user1..user43, leaving user44..user299.
        gate.SetResult();

        // 1 in flight + 256 buffered = 257 delivered.
        await WaitForAsync(() => received.Count == 257);

        Assert.Equal(257, received.Count);
        Assert.Equal("user0", received[0].UserListUpdate.Users[0].Username);   // in flight before the drops
        Assert.Equal("user44", received[1].UserListUpdate.Users[0].Username);  // first survivor
        Assert.Equal("user299", received[^1].UserListUpdate.Users[0].Username);

        await sub.DisposeAsync();
    }

    [Fact]
    public async Task CompleteUser_EndsSubscription()
    {
        var bus = new InMemoryRealtimeBus();
        var sub = bus.SubscribeUser("u1", e => Task.CompletedTask, CancellationToken.None);
        await sub.Ready;

        await bus.CompleteUserAsync("u1");

        // The completed channel ends the reader loop, which completes the
        // subscription — the caller's EventStream finishes and self-heals.
        var completed = await Task.WhenAny(sub.Completion, Task.Delay(2000));
        Assert.Same(sub.Completion, completed);

        await sub.DisposeAsync();
    }

    [Fact]
    public async Task Resubscribe_ReplacesHandlerWithoutLosingBufferedEvents()
    {
        var bus = new InMemoryRealtimeBus();

        // First subscriber: gated handler, so published events stay buffered.
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = new List<ServerEvent>();
        var sub1 = bus.SubscribeUser("u1", async e => { await gate.Task; first.Add(e); }, CancellationToken.None);
        await sub1.Ready;

        await bus.PublishUserEventAsync("u1", UserListEvent("a"));
        await Task.Delay(50); // the old reader picks up 'a' and blocks on the gate
        await bus.PublishUserEventAsync("u1", UserListEvent("b"));

        // Re-subscribe (e.g. EventStream reconnect): the channel — and its
        // buffered events — are kept.
        var second = new List<ServerEvent>();
        var sub2 = bus.SubscribeUser("u1", e => { second.Add(e); return Task.CompletedTask; }, CancellationToken.None);
        await sub2.Ready;

        gate.SetResult();
        await WaitForAsync(() => second.Count >= 1 && first.Count >= 1);

        // The buffered event reaches the NEW subscriber; the in-flight event
        // ('a', already being processed by the old handler) completes there.
        Assert.Contains(second, e => e.UserListUpdate.Users[0].Username == "b");
        Assert.Contains(first, e => e.UserListUpdate.Users[0].Username == "a");

        await sub1.DisposeAsync();
        await sub2.DisposeAsync();
    }

    // ── Call audio ───────────────────────────────────────────

    [Fact]
    public async Task SubscribeCallAudio_FansOutToAllHandlers()
    {
        var bus = new InMemoryRealtimeBus();
        var a = new List<AudioChunk>();
        var b = new List<AudioChunk>();
        var subA = bus.SubscribeCallAudio("call-1", c => { a.Add(c); return Task.CompletedTask; }, CancellationToken.None);
        var subB = bus.SubscribeCallAudio("call-1", c => { b.Add(c); return Task.CompletedTask; }, CancellationToken.None);
        await subA.Ready;
        await subB.Ready;

        var chunk = new AudioChunk { CallId = "call-1", FromUserId = "u1", SequenceNumber = 1 };
        await bus.PublishCallAudioAsync("call-1", chunk);

        await WaitForAsync(() => a.Count == 1 && b.Count == 1);
        Assert.Same(chunk, a[0]);
        Assert.Same(chunk, b[0]);

        await subA.DisposeAsync();
        await subB.DisposeAsync();
    }

    [Fact]
    public async Task PublishCallAudio_NoSubscribersIsNoOp()
    {
        var bus = new InMemoryRealtimeBus();
        await bus.PublishCallAudioAsync("nobody", new AudioChunk()); // must not throw
    }

    [Fact]
    public async Task DisposeCallAudio_StopsDelivery()
    {
        var bus = new InMemoryRealtimeBus();
        var received = new List<AudioChunk>();
        var sub = bus.SubscribeCallAudio("call-1", c => { received.Add(c); return Task.CompletedTask; }, CancellationToken.None);
        await sub.Ready;

        await sub.DisposeAsync();
        await bus.PublishCallAudioAsync("call-1", new AudioChunk { SequenceNumber = 1 });

        await Task.Delay(50);
        Assert.Empty(received);
    }
}
