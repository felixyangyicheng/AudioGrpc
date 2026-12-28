using System.Collections.Concurrent;
using Grpc.Core;
using AudioGrpc.Shared.Protos;
using static AudioGrpc.Shared.Protos.AudioStream;

namespace AudioGrpc.Server.Services;

/// <summary>
/// gRPC audio streaming service — relays audio chunks between call participants.
/// Registered as a singleton (see Program.cs) so the stream registry lives in
/// the service instead of a static field; it is thread-safe across calls.
/// </summary>
public class AudioStreamServiceImpl : AudioStreamBase
{
    private readonly CallStateManager _state;
    private readonly ILogger<AudioStreamServiceImpl> _logger;

    // Active audio streams: callId -> (userId -> response writer).
    // Concurrent dictionaries avoid a global lock on the per-chunk hot path.
    private readonly ConcurrentDictionary<string, ConcurrentDictionary<string, IAsyncStreamWriter<AudioChunk>>> _streams = new();

    public AudioStreamServiceImpl(CallStateManager state, ILogger<AudioStreamServiceImpl> logger)
    {
        _state = state;
        _logger = logger;
    }

    public override async Task StreamAudio(
        IAsyncStreamReader<AudioChunk> requestStream,
        IServerStreamWriter<AudioChunk> responseStream,
        ServerCallContext context)
    {
        // First chunk should contain call_id and from_user_id to register
        if (!await requestStream.MoveNext(context.CancellationToken))
            return;

        var firstChunk = requestStream.Current;
        var callId = firstChunk.CallId;
        var userId = firstChunk.FromUserId;

        _logger.LogInformation("AudioStream: user {UserId} joining call {CallId}", userId, callId);

        // Register this user's stream writer
        var participants = _streams.GetOrAdd(callId,
            _ => new ConcurrentDictionary<string, IAsyncStreamWriter<AudioChunk>>());
        participants[userId] = responseStream;
        _state.Touch(userId);

        try
        {
            // Forward the first chunk to the other participants — unless it is
            // the empty stream-registration probe the client sends on connect.
            if (firstChunk.AudioData.Length > 0)
            {
                await ForwardAudioChunk(firstChunk, callId, userId);
            }

            // Process subsequent chunks
            do
            {
                var chunk = requestStream.Current;
                await ForwardAudioChunk(chunk, callId, userId);
            }
            while (await requestStream.MoveNext(context.CancellationToken));
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("AudioStream cancelled for user {UserId} in call {CallId}", userId, callId);
        }
        finally
        {
            participants.TryRemove(userId, out _);

            // Drop the call entry when the last participant leaves — remove
            // only this exact dictionary instance so a concurrent re-join is
            // not lost.
            if (participants.IsEmpty)
            {
                ((ICollection<KeyValuePair<string, ConcurrentDictionary<string, IAsyncStreamWriter<AudioChunk>>>>)_streams)
                    .Remove(new KeyValuePair<string, ConcurrentDictionary<string, IAsyncStreamWriter<AudioChunk>>>(callId, participants));
            }

            _logger.LogInformation("AudioStream: user {UserId} left call {CallId}", userId, callId);
        }
    }

    private async Task ForwardAudioChunk(AudioChunk chunk, string fromUserId, string callId)
    {
        if (!_streams.TryGetValue(callId, out var participants))
            return;

        // Await the writes instead of fire-and-forget: the sender gets natural
        // backpressure (a slow receiver slows the relay instead of piling up
        // unbounded tasks) and write failures surface immediately. Chunks are
        // small (~100 ms of audio) so the added latency is bounded.
        foreach (var (uid, writer) in participants)
        {
            if (uid == fromUserId) continue;

            try
            {
                await writer.WriteAsync(chunk);
            }
            catch (Exception ex)
            {
                _logger.LogWarning(ex, "Failed to forward audio chunk to {UserId} in call {CallId}; dropping participant", uid, callId);
                participants.TryRemove(uid, out _);
            }
        }
    }
}