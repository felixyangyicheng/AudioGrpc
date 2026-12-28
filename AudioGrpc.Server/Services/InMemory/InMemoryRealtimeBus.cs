using System.Collections.Concurrent;
using System.Threading.Channels;
using AudioGrpc.Server.Abstractions;
using AudioGrpc.Shared.Protos;

namespace AudioGrpc.Server.Services.InMemory;

/// <summary>
/// Single-instance realtime bus: bounded per-user channels (DropOldest — a
/// stalled client cannot grow the queue and user-list updates are redundant)
/// plus an in-process handler list for call audio.
/// </summary>
public class InMemoryRealtimeBus : IRealtimeBus
{
    private const int ChannelCapacity = 256;

    private readonly ConcurrentDictionary<string, UserSubscriptionState> _userSubscriptions = new();
    private readonly ConcurrentDictionary<string, List<Func<AudioChunk, Task>>> _callHandlers = new();

    // ── User events ──────────────────────────────────────────

    public Task PublishUserEventAsync(string userId, ServerEvent evt)
    {
        if (_userSubscriptions.TryGetValue(userId, out var state))
        {
            // DropOldest never fails: the oldest buffered event is evicted.
            state.Channel.Writer.TryWrite(evt);
        }
        return Task.CompletedTask;
    }

    public Task CompleteUserAsync(string userId)
    {
        if (_userSubscriptions.TryGetValue(userId, out var state))
        {
            // Completing the writer ends the reader loop, which completes the
            // subscription — the client's EventStream finishes and its
            // self-heal re-joins.
            state.Channel.Writer.TryComplete();
        }
        return Task.CompletedTask;
    }

    public UserSubscription SubscribeUser(string userId, Func<ServerEvent, Task> handler, CancellationToken cancellationToken)
    {
        // Replace any previous subscription for this user (e.g. an EventStream
        // reconnecting after a network blip): the old reader loop observes its
        // own cancellation and exits.
        var state = _userSubscriptions.AddOrUpdate(
            userId,
            _ => new UserSubscriptionState(userId, handler, cancellationToken),
            (_, old) =>
            {
                old.Cts.Cancel();
                // Keep the existing channel so events published while the
                // client reconnects are buffered, not lost — unless it was
                // already completed (e.g. by a prior DisposeAsync), in which
                // case writes would be dropped and a new reader would end
                // immediately; start a fresh channel instead.
                var reusable = !old.Channel.Reader.Completion.IsCompleted;
                return new UserSubscriptionState(userId, handler, cancellationToken,
                    reusable ? old.Channel : null);
            });

        state.Start();
        return state;
    }

    private sealed class UserSubscriptionState : UserSubscription
    {
        private readonly string _userId;
        private readonly Func<ServerEvent, Task> _handler;
        private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        // Fully qualified: the property name shadows the Channel type here.
        public Channel<ServerEvent> Channel { get; } = System.Threading.Channels.Channel.CreateBounded<ServerEvent>(
            new BoundedChannelOptions(ChannelCapacity)
            {
                SingleReader = true,
                SingleWriter = false,
                FullMode = BoundedChannelFullMode.DropOldest
            });

        public CancellationTokenSource Cts { get; }

        // In-memory channels buffer from the moment of creation, so a
        // subscriber is "ready" immediately.
        public Task Ready { get; } = Task.CompletedTask;

        public Task Completion => _completion.Task;

        public UserSubscriptionState(string userId, Func<ServerEvent, Task> handler, CancellationToken ownerToken,
            Channel<ServerEvent>? existingChannel = null)
        {
            _userId = userId;
            _handler = handler;
            Cts = CancellationTokenSource.CreateLinkedTokenSource(ownerToken);
            if (existingChannel != null) Channel = existingChannel;
        }

        public void Start() => _ = RunAsync();

        private async Task RunAsync()
        {
            try
            {
                await foreach (var evt in Channel.Reader.ReadAllAsync(Cts.Token))
                {
                    await _handler(evt);
                }
            }
            catch (OperationCanceledException)
            {
                // Token fired or subscription replaced — normal teardown.
            }
            catch (Exception)
            {
                // Handler failure (typically the client's stream is gone):
                // tear the subscription down so the caller's EventStream ends.
            }
            finally
            {
                _completion.TrySetResult();
            }
        }

        public async ValueTask DisposeAsync()
        {
            Cts.Cancel();
            try { await _completion.Task; } catch { /* already completed */ }
            Channel.Writer.TryComplete();
        }
    }

    // ── Shutdown ─────────────────────────────────────────────

    public async ValueTask DisposeAsync()
    {
        foreach (var state in _userSubscriptions.Values)
        {
            state.Cts.Cancel();
            try { await state.Completion; } catch { /* already completed */ }
            state.Channel.Writer.TryComplete();
        }
        _userSubscriptions.Clear();
        _callHandlers.Clear();
    }

    // ── Call audio ───────────────────────────────────────────

    public async Task PublishCallAudioAsync(string callId, AudioChunk chunk)
    {
        if (_callHandlers.TryGetValue(callId, out var handlers))
        {
            foreach (var handler in handlers.ToArray())
            {
                try
                {
                    await handler(chunk);
                }
                catch
                {
                    // Delivery failures are logged by the handler's owner.
                }
            }
        }
    }

    public AudioSubscription SubscribeCallAudio(string callId, Func<AudioChunk, Task> handler, CancellationToken cancellationToken)
    {
        var list = _callHandlers.GetOrAdd(callId, _ => new List<Func<AudioChunk, Task>>());
        lock (list) { list.Add(handler); }

        return new InMemoryAudioSubscription(callId, handler, list, cancellationToken);
    }

    private sealed class InMemoryAudioSubscription : AudioSubscription
    {
        private readonly string _callId;
        private readonly Func<AudioChunk, Task> _handler;
        private readonly List<Func<AudioChunk, Task>> _list;
        private readonly CancellationTokenRegistration _registration;
        private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task Ready { get; } = Task.CompletedTask;

        public Task Completion => _completion.Task;

        public InMemoryAudioSubscription(string callId, Func<AudioChunk, Task> handler,
            List<Func<AudioChunk, Task>> list, CancellationToken cancellationToken)
        {
            _callId = callId;
            _handler = handler;
            _list = list;
            _registration = cancellationToken.Register(() => _completion.TrySetResult());
        }

        public ValueTask DisposeAsync()
        {
            lock (_list) { _list.Remove(_handler); }
            _registration.Dispose();
            _completion.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }
}
