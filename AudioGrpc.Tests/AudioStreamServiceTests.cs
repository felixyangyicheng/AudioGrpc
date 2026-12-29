using System.Collections.Concurrent;
using AudioGrpc.Server.Abstractions;
using AudioGrpc.Server.Services;
using AudioGrpc.Server.Services.InMemory;
using AudioGrpc.Shared.Protos;
using Grpc.Core;
using Google.Protobuf;
using Microsoft.Extensions.Logging.Abstractions;
using Xunit;

namespace AudioGrpc.Tests;

/// <summary>
/// Unit tests for the audio relay (<see cref="AudioStreamServiceImpl"/>):
/// chunk forwarding between local participants, sender self-skip, the
/// empty-registration-probe handling, and cleanup after stream end.
/// </summary>
public sealed class AudioStreamServiceTests
{
    private sealed class FakeStreamReader : IAsyncStreamReader<AudioChunk>
    {
        private readonly Queue<AudioChunk> _chunks;

        public FakeStreamReader(IEnumerable<AudioChunk> chunks)
        {
            _chunks = new Queue<AudioChunk>(chunks);
        }

        public AudioChunk Current { get; private set; } = new();

        public Task<bool> MoveNext(CancellationToken cancellationToken)
        {
            if (_chunks.Count == 0) return Task.FromResult(false);
            Current = _chunks.Dequeue();
            return Task.FromResult(true);
        }
    }

    private sealed class FakeStreamWriter : IServerStreamWriter<AudioChunk>
    {
        public List<AudioChunk> Written { get; } = new();

        public Task WriteAsync(AudioChunk message)
        {
            lock (Written) { Written.Add(message); }
            return Task.CompletedTask;
        }

        public Task WriteAsync(AudioChunk message, CancellationToken cancellationToken) => WriteAsync(message);

        public WriteOptions? WriteOptions { get; set; } = new WriteOptions();
    }

    /// <summary>A writer whose every WriteAsync blocks until the given gate
    /// task completes, modelling a slow / backpressured participant.</summary>
    private sealed class GatedStreamWriter : IServerStreamWriter<AudioChunk>
    {
        private readonly Task _gate;

        public GatedStreamWriter(Task gate) => _gate = gate;

        public List<AudioChunk> Written { get; } = new();

        public async Task WriteAsync(AudioChunk message)
        {
            await _gate;
            lock (Written) { Written.Add(message); }
        }

        public Task WriteAsync(AudioChunk message, CancellationToken cancellationToken) => WriteAsync(message);

        public WriteOptions? WriteOptions { get; set; } = new WriteOptions();
    }

    private sealed class FakeCallContext : ServerCallContext
    {
        protected override string MethodCore => "/AudioStream/StreamAudio";
        protected override string HostCore => "localhost";
        protected override string PeerCore => "localhost";
        protected override DateTime DeadlineCore => DateTime.MaxValue;
        protected override Metadata RequestHeadersCore => new Metadata();
        protected override CancellationToken CancellationTokenCore => CancellationToken.None;
        protected override Metadata ResponseTrailersCore => new Metadata();
        protected override Status StatusCore { get; set; } = Status.DefaultSuccess;
        protected override WriteOptions? WriteOptionsCore { get; set; } = new WriteOptions();
        protected override AuthContext AuthContextCore => new AuthContext("peerIdentityPropertyName", new Dictionary<string, List<AuthProperty>>());
        protected override IDictionary<object, object> UserStateCore => new Dictionary<object, object>();
        protected override Task WriteResponseHeadersAsyncCore(Metadata headers) => Task.CompletedTask;
        protected override ContextPropagationToken CreatePropagationTokenCore(ContextPropagationOptions? options) => null!;
    }

    private static AudioStreamServiceImpl CreateService(out InMemoryRealtimeBus bus)
    {
        var time = new FakeTimeProvider();
        var store = new InMemoryCallStateStore(time);
        bus = new InMemoryRealtimeBus();
        var state = new CallStateManager(store, bus);
        return new AudioStreamServiceImpl(state, bus, NullLogger<AudioStreamServiceImpl>.Instance);
    }

    private static AudioChunk Probe(string callId, string fromUserId) =>
        new AudioChunk
        {
            CallId = callId,
            FromUserId = fromUserId,
            AudioData = ByteString.Empty,
            SequenceNumber = 0,
            TimestampMs = 0
        };

    private static AudioChunk Chunk(string callId, string fromUserId, byte[]? audio = null) =>
        new AudioChunk
        {
            CallId = callId,
            FromUserId = fromUserId,
            AudioData = audio is null ? ByteString.CopyFrom(new byte[] { 1, 2, 3 }) : ByteString.CopyFrom(audio),
            SequenceNumber = 1,
            TimestampMs = 1000
        };

    /// <summary>
    /// Pre-registers a writer in the service's _localParticipants so that
    /// chunks published by another participant's StreamAudio call are
    /// forwarded to this writer without any concurrency race.
    /// </summary>
    private static void PreRegisterParticipant(AudioStreamServiceImpl service, string callId, string userId, IServerStreamWriter<AudioChunk> writer)
    {
        var field = typeof(AudioStreamServiceImpl)
            .GetField("_localParticipants", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        var dict = (ConcurrentDictionary<string, ConcurrentDictionary<string, IAsyncStreamWriter<AudioChunk>>>)field!.GetValue(service)!;
        var participants = dict.GetOrAdd(callId, _ => new ConcurrentDictionary<string, IAsyncStreamWriter<AudioChunk>>());
        participants[userId] = writer;
    }

    /// <summary>Polls <paramref name="condition"/> until it holds or the
    /// timeout elapses, then asserts it held.</summary>
    private static async Task WaitUntilAsync(Func<bool> condition, TimeSpan timeout)
    {
        var sw = System.Diagnostics.Stopwatch.StartNew();
        while (!condition() && sw.Elapsed < timeout)
            await Task.Delay(10);
        Assert.True(condition(), "Condition was not met within the timeout.");
    }

    [Fact]
    public async Task StreamAudio_ForwardsChunksToOtherParticipants()
    {
        var service = CreateService(out var bus);
        var callId = "call-1";

        // Pre-register Bob so Alice's chunks are forwarded to him.
        var writerB = new FakeStreamWriter();
        PreRegisterParticipant(service, callId, "bob", writerB);

        // Alice streams one real chunk.
        var readerA = new FakeStreamReader(new[] { Chunk(callId, "alice") });
        var writerA = new FakeStreamWriter();

        await service.StreamAudio(readerA, writerA, new FakeCallContext());

        // Bob should receive Alice's chunk exactly once (the first-chunk
        // double-publish bug is fixed).
        Assert.Single(writerB.Written);
        Assert.Equal("alice", writerB.Written[0].FromUserId);
        Assert.NotEmpty(writerB.Written[0].AudioData);

        // Alice should NOT receive her own chunk (self-skip).
        Assert.DoesNotContain(writerA.Written, c => c.FromUserId == "alice" && c.AudioData.Length > 0);
    }

    [Fact]
    public async Task StreamAudio_SlowParticipantDoesNotBlockOthers()
    {
        var service = CreateService(out var bus);
        var callId = "call-1";

        // Bob receives instantly; Carol's writer blocks on a gate, modelling a
        // slow / backpressured participant.
        var carolGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writerBob = new FakeStreamWriter();
        var writerCarol = new GatedStreamWriter(carolGate.Task);
        PreRegisterParticipant(service, callId, "bob", writerBob);
        PreRegisterParticipant(service, callId, "carol", writerCarol);

        var readerA = new FakeStreamReader(new[] { Chunk(callId, "alice") });
        var writerA = new FakeStreamWriter();

        var aliceTask = service.StreamAudio(readerA, writerA, new FakeCallContext());

        // The fan-out is parallel: Bob gets the chunk even though Carol's
        // write is still blocked. (Sequential delivery could leave Bob stuck
        // behind Carol depending on iteration order.)
        await WaitUntilAsync(() => writerBob.Written.Count > 0, TimeSpan.FromSeconds(5));
        Assert.False(aliceTask.IsCompleted); // Carol's write is still in flight.
        Assert.Empty(writerCarol.Written);

        // Release Carol; the stream then completes and she gets the chunk.
        carolGate.TrySetResult();
        await aliceTask;

        Assert.Single(writerCarol.Written);
        Assert.Equal("alice", writerCarol.Written[0].FromUserId);
    }

    [Fact]
    public async Task StreamAudio_SkipsEmptyRegistrationProbe()
    {
        var service = CreateService(out var bus);
        var callId = "call-1";

        // Pre-register Bob.
        var writerB = new FakeStreamWriter();
        PreRegisterParticipant(service, callId, "bob", writerB);

        // Alice streams a probe (empty) followed by a real chunk.
        var readerA = new FakeStreamReader(new[] { Probe(callId, "alice"), Chunk(callId, "alice") });
        var writerA = new FakeStreamWriter();

        await service.StreamAudio(readerA, writerA, new FakeCallContext());

        // Bob receives exactly Alice's real chunk. The empty registration
        // probe is skipped entirely (never forwarded).
        Assert.Single(writerB.Written, c => c.AudioData.Length > 0);
        Assert.DoesNotContain(writerB.Written, c => c.AudioData.Length == 0);
        Assert.All(writerB.Written, c => Assert.Equal("alice", c.FromUserId));
    }

    [Fact]
    public async Task StreamAudio_CleansUpParticipantsAndSubscription()
    {
        var service = CreateService(out var bus);
        var callId = "call-1";

        var readerA = new FakeStreamReader(new[] { Chunk(callId, "alice") });
        var writerA = new FakeStreamWriter();

        await service.StreamAudio(readerA, writerA, new FakeCallContext());

        // After the stream ends, the participant registry and subscription are gone.
        var participantsField = typeof(AudioStreamServiceImpl)
            .GetField("_localParticipants", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);
        var subscriptionsField = typeof(AudioStreamServiceImpl)
            .GetField("_audioSubscriptions", System.Reflection.BindingFlags.NonPublic | System.Reflection.BindingFlags.Instance);

        var participants = (ConcurrentDictionary<string, ConcurrentDictionary<string, IAsyncStreamWriter<AudioChunk>>>)participantsField!.GetValue(service)!;
        var subscriptions = (ConcurrentDictionary<string, AudioSubscription>)subscriptionsField!.GetValue(service)!;

        Assert.False(participants.ContainsKey(callId));
        Assert.False(subscriptions.ContainsKey(callId));
    }
}