using System.Collections.Concurrent;
using AudioGrpc.Server.Abstractions;
using AudioGrpc.Shared.Protos;
using Grpc.Core;
using static AudioGrpc.Shared.Protos.AudioStream;

namespace AudioGrpc.Server.Services;

/// <summary>
/// Client-to-client audio relay. Chunks are published on the realtime bus
/// (<see cref="IRealtimeBus.PublishCallAudioAsync"/>); every instance holding
/// a participant of the call receives them and writes to its own local
/// writers, so participants on different server instances still hear each
/// other. The sender's own local writer is skipped via chunk.FromUserId.
/// </summary>
public class AudioStreamServiceImpl : AudioStreamBase
{
    private readonly CallStateManager _state;
    private readonly IRealtimeBus _bus;
    private readonly ILogger<AudioStreamServiceImpl> _logger;

    // Local participants per call, this instance only. The relay registry is
    // instance-local: cross-instance delivery happens through the bus.
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, IAsyncStreamWriter<AudioChunk>>> _localParticipants = new();

    // One audio-relay subscription per call per instance, ref-counted by the
    // local participant count (Ensure/Release below).
    private readonly ConcurrentDictionary<string, AudioSubscription> _audioSubscriptions = new();
    private readonly SemaphoreSlim _subscriptionGate = new(1, 1);

    public AudioStreamServiceImpl(CallStateManager state, IRealtimeBus bus, ILogger<AudioStreamServiceImpl> logger)
    {
        _state = state;
        _bus = bus;
        _logger = logger;
    }

    public override async Task StreamAudio(IAsyncStreamReader<AudioChunk> requestStream, IServerStreamWriter<AudioChunk> responseStream, ServerCallContext context)
    {
        if (!await requestStream.MoveNext(context.CancellationToken))
        {
            return;
        }

        var firstChunk = requestStream.Current;
        var callId = firstChunk.CallId;
        var userId = firstChunk.FromUserId;

        _logger.LogInformation("AudioStream started: user {UserId} in call {CallId}", userId, callId);

        var participants = _localParticipants.GetOrAdd(callId,
            _ => new ConcurrentDictionary<string, IAsyncStreamWriter<AudioChunk>>());
        participants[userId] = responseStream;
        await _state.TouchAsync(userId);
        await EnsureAudioSubscriptionAsync(callId);

        try
        {
            // The client opens the stream with an empty registration probe
            // chunk (no audio data); skip forwarding it. Real chunks follow.
            if (firstChunk.AudioData.Length > 0)
            {
                await _bus.PublishCallAudioAsync(callId, firstChunk);
            }

            // MoveNext advances before each read, so this forwards every
            // chunk after the first exactly once (the first was published
            // above, or skipped when it was the empty registration probe).
            while (await requestStream.MoveNext(context.CancellationToken))
            {
                await _bus.PublishCallAudioAsync(callId, requestStream.Current);
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("AudioStream cancelled for user {UserId} in call {CallId}", userId, callId);
        }
        finally
        {
            participants.TryRemove(userId, out _);

            if (participants.IsEmpty)
            {
                // Only remove the entry if it is still the same instance.
                if (_localParticipants.TryGetValue(callId, out var existing) && ReferenceEquals(existing, participants))
                {
                    _localParticipants.TryRemove(callId, out _);
                }

                await ReleaseAudioSubscriptionAsync(callId);
            }

            _logger.LogInformation("AudioStream ended: user {UserId} in call {CallId}", userId, callId);
        }
    }

    /// <summary>Idempotent per call: the first local participant subscribes
    /// the instance to the call's audio channel; later ones just reuse it.</summary>
    private async Task EnsureAudioSubscriptionAsync(string callId)
    {
        await _subscriptionGate.WaitAsync();
        try
        {
            if (_audioSubscriptions.ContainsKey(callId)) return;

            var subscription = _bus.SubscribeCallAudio(callId, async chunk =>
            {
                if (!_localParticipants.TryGetValue(chunk.CallId, out var participants)) return;

                // Fan out to every other participant concurrently: one slow
                // writer (per-stream backpressure) must not hold up delivery
                // to the rest. Each write handles its own failure, so the
                // WhenAll aggregate never throws.
                List<Task>? writes = null;
                foreach (var (uid, writer) in participants)
                {
                    // Skip the sender's own local writer — their other
                    // instances already got the chunk via the bus.
                    if (uid == chunk.FromUserId) continue;

                    writes ??= new List<Task>(participants.Count);
                    writes.Add(ForwardToParticipantAsync(participants, uid, writer, chunk));
                }
                if (writes != null)
                    await Task.WhenAll(writes);
            }, CancellationToken.None);

            // Gate publishing on the subscription being live so the first
            // chunks are not lost to the SUBSCRIBE round trip (in-memory
            // subscriptions are ready immediately).
            await subscription.Ready;

            _audioSubscriptions[callId] = subscription;
        }
        finally
        {
            _subscriptionGate.Release();
        }
    }

    /// <summary>Writes one chunk to a single participant; drops that
    /// participant from the call when the write fails (their stream is gone).
    /// Exceptions are handled here so a failing participant never aborts the
    /// fan-out to the others.</summary>
    private async Task ForwardToParticipantAsync(
        ConcurrentDictionary<string, IAsyncStreamWriter<AudioChunk>> participants,
        string userId, IAsyncStreamWriter<AudioChunk> writer, AudioChunk chunk)
    {
        try
        {
            await writer.WriteAsync(chunk);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex,
                "Failed to forward audio chunk to {UserId} in call {CallId}; dropping participant",
                userId, chunk.CallId);
            participants.TryRemove(userId, out _);
        }
    }

    /// <summary>Called when the last local participant of a call leaves.</summary>
    private async Task ReleaseAudioSubscriptionAsync(string callId)
    {
        await _subscriptionGate.WaitAsync();
        try
        {
            if (_audioSubscriptions.TryRemove(callId, out var subscription))
            {
                await subscription.DisposeAsync();
            }
        }
        finally
        {
            _subscriptionGate.Release();
        }
    }
}