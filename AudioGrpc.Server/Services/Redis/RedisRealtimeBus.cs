using System.Collections.Concurrent;
using AudioGrpc.Server.Abstractions;
using AudioGrpc.Shared.Protos;
using Google.Protobuf;
using StackExchange.Redis;

namespace AudioGrpc.Server.Services.Redis;

/// <summary>
/// Multi-instance realtime bus on Redis pub/sub.
///
/// Channels:
///   ag:events:{userId}        serialized ServerEvent per user
///   ag:call:{callId}:audio    serialized AudioChunk per call
///
/// Each instance keeps one Redis subscription per user/call ("hub"),
/// ref-counted by live subscription handles, so re-subscribes and disconnects
/// never race the SUBSCRIBE/UNSUBSCRIBE round trips. Every instance holding a
/// participant of a call subscribes to its audio channel; each instance's
/// delivery writes to its own local writers (skipping the sender via
/// chunk.FromUserId). Cross-instance audio is fire-and-forget per hop —
/// audio is loss-tolerant and pub/sub has no per-consumer backpressure.
/// </summary>
public class RedisRealtimeBus : IRealtimeBus
{
    private readonly ConnectionMultiplexer _redis;
    private readonly ISubscriber _subscriber;
    private readonly ILogger<RedisRealtimeBus> _logger;

    private readonly ConcurrentDictionary<string, UserHub> _userHubs = new();
    private readonly ConcurrentDictionary<string, AudioHub> _audioHubs = new();

    public RedisRealtimeBus(ILogger<RedisRealtimeBus> logger, string connectionString)
    {
        _redis = RedisConnection.Create(connectionString, logger);
        _subscriber = _redis.GetSubscriber();
        _logger = logger;
    }

    internal ISubscriber Subscriber => _subscriber;
    internal ILogger Logger => _logger;

    internal static RedisChannel UserChannel(string userId) =>
        new($"ag:events:{userId}", RedisChannel.PatternMode.Literal);

    internal static RedisChannel CallChannel(string callId) =>
        new($"ag:call:{callId}:audio", RedisChannel.PatternMode.Literal);

    // ── Publishing ───────────────────────────────────────────

    public async Task PublishUserEventAsync(string userId, ServerEvent evt)
    {
        await _subscriber.PublishAsync(UserChannel(userId), (RedisValue)evt.ToByteArray());
    }

    public async Task PublishCallAudioAsync(string callId, AudioChunk chunk)
    {
        await _subscriber.PublishAsync(CallChannel(callId), (RedisValue)chunk.ToByteArray());
    }

    /// <summary>No-op: on Redis the removed user is detected by the next
    /// heartbeat (NotFound) within one interval — the event stream stays open
    /// until then, which is harmless because every RPC re-checks the session.
    /// </summary>
    public Task CompleteUserAsync(string userId) => Task.CompletedTask;

    // ── User events ──────────────────────────────────────────

    public UserSubscription SubscribeUser(string userId, Func<ServerEvent, Task> handler, CancellationToken cancellationToken)
    {
        var hub = _userHubs.GetOrAdd(userId, _ => new UserHub(this, userId));
        var handle = new UserSubscriptionHandle(hub, handler, cancellationToken);
        hub.Attach(handle);
        return handle;
    }

    private sealed class UserHub
    {
        private readonly RedisRealtimeBus _bus;
        private readonly string _userId;
        private readonly List<UserSubscriptionHandle> _handles = new();
        private readonly SemaphoreSlim _connectGate = new(1, 1);
        private bool _redisSubscribed;

        public UserHub(RedisRealtimeBus bus, string userId)
        {
            _bus = bus;
            _userId = userId;
        }

        public void Attach(UserSubscriptionHandle handle)
        {
            lock (_handles) { _handles.Add(handle); }
            _ = EnsureSubscribedAsync();
        }

        public void Detach(UserSubscriptionHandle handle)
        {
            bool last;
            lock (_handles)
            {
                _handles.Remove(handle);
                last = _handles.Count == 0;
            }
            if (last) _ = UnsubscribeAsync();
        }

        public bool IsAttached(UserSubscriptionHandle handle)
        {
            lock (_handles) { return _handles.Contains(handle); }
        }

        private async Task EnsureSubscribedAsync()
        {
            await _connectGate.WaitAsync();
            try
            {
                if (_redisSubscribed) return;
                await _bus.Subscriber.SubscribeAsync(UserChannel(_userId),
                    async (channel, message) => await OnMessageAsync(channel, message));
                _redisSubscribed = true;
                UserSubscriptionHandle[] targets;
                lock (_handles) { targets = _handles.ToArray(); }
                foreach (var h in targets) h.MarkReady();
            }
            catch (Exception ex)
            {
                _bus.Logger.LogWarning(ex, "Redis subscribe failed for user {UserId}", _userId);
            }
            finally
            {
                _connectGate.Release();
            }
        }

        private async Task UnsubscribeAsync()
        {
            await _connectGate.WaitAsync();
            try
            {
                if (!_redisSubscribed) return;
                await _bus.Subscriber.UnsubscribeAsync(UserChannel(_userId));
                _redisSubscribed = false;
            }
            catch (Exception ex)
            {
                _bus.Logger.LogDebug(ex, "Redis unsubscribe failed for user {UserId}", _userId);
            }
            finally
            {
                _connectGate.Release();
            }
        }

        private async Task OnMessageAsync(RedisChannel channel, RedisValue message)
        {
            ServerEvent evt;
            try
            {
                evt = ServerEvent.Parser.ParseFrom((byte[])message!);
            }
            catch (Exception ex)
            {
                _bus.Logger.LogWarning(ex, "Bad user event payload for {UserId}", _userId);
                return;
            }

            UserSubscriptionHandle[] targets;
            lock (_handles) { targets = _handles.ToArray(); }

            foreach (var handle in targets)
            {
                try
                {
                    await handle.DeliverAsync(evt);
                }
                catch (Exception ex)
                {
                    // Handler failure (the client's stream is gone): end this
                    // subscription so the caller's EventStream finishes and
                    // its self-heal re-joins.
                    _bus.Logger.LogWarning(ex,
                        "User event delivery failed for {UserId}; ending the stream", _userId);
                    handle.TearDown();
                }
            }
        }

        public async Task ShutdownAsync()
        {
            UserSubscriptionHandle[] handles;
            lock (_handles) { handles = _handles.ToArray(); }
            foreach (var handle in handles) handle.TearDown();

            await _connectGate.WaitAsync();
            try
            {
                if (_redisSubscribed)
                {
                    await _bus.Subscriber.UnsubscribeAsync(UserChannel(_userId));
                    _redisSubscribed = false;
                }
            }
            catch (Exception ex)
            {
                _bus.Logger.LogDebug(ex, "Redis unsubscribe failed for user {UserId}", _userId);
            }
            finally
            {
                _connectGate.Release();
            }
        }
    }

    private sealed class UserSubscriptionHandle : UserSubscription
    {
        private readonly UserHub _hub;
        private readonly CancellationTokenSource _cts;
        private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly CancellationTokenRegistration _ownerRegistration;
        private Func<ServerEvent, Task> _handler;

        public Task Ready => _ready.Task;
        public Task Completion => _completion.Task;

        public UserSubscriptionHandle(UserHub hub, Func<ServerEvent, Task> handler, CancellationToken ownerToken)
        {
            _hub = hub;
            _handler = handler;
            _cts = CancellationTokenSource.CreateLinkedTokenSource(ownerToken);
            _ownerRegistration = _cts.Token.Register(TearDown);
        }

        public Task DeliverAsync(ServerEvent evt) => _handler(evt);

        public void MarkReady() => _ready.TrySetResult();

        public void TearDown()
        {
            _completion.TrySetResult();
            _cts.Cancel();
            if (_hub.IsAttached(this)) _hub.Detach(this);
        }

        public ValueTask DisposeAsync()
        {
            TearDown();
            _ownerRegistration.Dispose();
            _cts.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    // ── Call audio ───────────────────────────────────────────

    public AudioSubscription SubscribeCallAudio(string callId, Func<AudioChunk, Task> handler, CancellationToken cancellationToken)
    {
        var hub = _audioHubs.GetOrAdd(callId, _ => new AudioHub(this, callId));
        var handle = new AudioSubscriptionHandle(hub, handler, cancellationToken);
        hub.Attach(handle);
        return handle;
    }

    private sealed class AudioHub
    {
        private readonly RedisRealtimeBus _bus;
        private readonly string _callId;
        private readonly List<AudioSubscriptionHandle> _handles = new();
        private readonly SemaphoreSlim _connectGate = new(1, 1);
        private bool _redisSubscribed;

        public AudioHub(RedisRealtimeBus bus, string callId)
        {
            _bus = bus;
            _callId = callId;
        }

        public void Attach(AudioSubscriptionHandle handle)
        {
            lock (_handles) { _handles.Add(handle); }
            _ = EnsureSubscribedAsync();
        }

        public void Detach(AudioSubscriptionHandle handle)
        {
            bool last;
            lock (_handles)
            {
                _handles.Remove(handle);
                last = _handles.Count == 0;
            }
            if (last) _ = UnsubscribeAsync();
        }

        public bool IsAttached(AudioSubscriptionHandle handle)
        {
            lock (_handles) { return _handles.Contains(handle); }
        }

        private async Task EnsureSubscribedAsync()
        {
            await _connectGate.WaitAsync();
            try
            {
                if (_redisSubscribed) return;
                await _bus.Subscriber.SubscribeAsync(CallChannel(_callId),
                    async (channel, message) => await OnMessageAsync(channel, message));
                _redisSubscribed = true;
                AudioSubscriptionHandle[] targets;
                lock (_handles) { targets = _handles.ToArray(); }
                foreach (var h in targets) h.MarkReady();
            }
            catch (Exception ex)
            {
                _bus.Logger.LogWarning(ex, "Redis subscribe failed for call {CallId}", _callId);
            }
            finally
            {
                _connectGate.Release();
            }
        }

        private async Task UnsubscribeAsync()
        {
            await _connectGate.WaitAsync();
            try
            {
                if (!_redisSubscribed) return;
                await _bus.Subscriber.UnsubscribeAsync(CallChannel(_callId));
                _redisSubscribed = false;
            }
            catch (Exception ex)
            {
                _bus.Logger.LogDebug(ex, "Redis unsubscribe failed for call {CallId}", _callId);
            }
            finally
            {
                _connectGate.Release();
            }
        }

        private async Task OnMessageAsync(RedisChannel channel, RedisValue message)
        {
            AudioChunk chunk;
            try
            {
                chunk = AudioChunk.Parser.ParseFrom((byte[])message!);
            }
            catch (Exception ex)
            {
                _bus.Logger.LogWarning(ex, "Bad audio payload for call {CallId}", _callId);
                return;
            }

            AudioSubscriptionHandle[] targets;
            lock (_handles) { targets = _handles.ToArray(); }

            foreach (var handle in targets)
            {
                try
                {
                    await handle.DeliverAsync(chunk);
                }
                catch (Exception ex)
                {
                    // A single bad chunk must not kill the call's relay; the
                    // writer owner removes dead participants itself.
                    _bus.Logger.LogWarning(ex, "Audio delivery failed for call {CallId}", _callId);
                }
            }
        }

        public async Task ShutdownAsync()
        {
            AudioSubscriptionHandle[] handles;
            lock (_handles) { handles = _handles.ToArray(); }
            foreach (var handle in handles) handle.TearDown();

            await _connectGate.WaitAsync();
            try
            {
                if (_redisSubscribed)
                {
                    await _bus.Subscriber.UnsubscribeAsync(CallChannel(_callId));
                    _redisSubscribed = false;
                }
            }
            catch (Exception ex)
            {
                _bus.Logger.LogDebug(ex, "Redis unsubscribe failed for call {CallId}", _callId);
            }
            finally
            {
                _connectGate.Release();
            }
        }
    }

    private sealed class AudioSubscriptionHandle : AudioSubscription
    {
        private readonly AudioHub _hub;
        private readonly CancellationTokenSource _cts;
        private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _completion = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly CancellationTokenRegistration _ownerRegistration;
        private readonly Func<AudioChunk, Task> _handler;

        public Task Ready => _ready.Task;
        public Task Completion => _completion.Task;

        public AudioSubscriptionHandle(AudioHub hub, Func<AudioChunk, Task> handler, CancellationToken ownerToken)
        {
            _hub = hub;
            _handler = handler;
            _cts = CancellationTokenSource.CreateLinkedTokenSource(ownerToken);
            _ownerRegistration = _cts.Token.Register(TearDown);
        }

        public Task DeliverAsync(AudioChunk chunk) => _handler(chunk);

        public void MarkReady() => _ready.TrySetResult();

        public void TearDown()
        {
            _completion.TrySetResult();
            _cts.Cancel();
            if (_hub.IsAttached(this)) _hub.Detach(this);
        }

        public ValueTask DisposeAsync()
        {
            TearDown();
            _ownerRegistration.Dispose();
            _cts.Dispose();
            return ValueTask.CompletedTask;
        }
    }

    // ── Shutdown ─────────────────────────────────────────────

    public async ValueTask DisposeAsync()
    {
        foreach (var hub in _userHubs.Values) await hub.ShutdownAsync();
        foreach (var hub in _audioHubs.Values) await hub.ShutdownAsync();
        _userHubs.Clear();
        _audioHubs.Clear();
        await _redis.CloseAsync();
    }
}
