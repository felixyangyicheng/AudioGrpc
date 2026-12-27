using Grpc.Core;
using AudioGrpc.Server.Services;
using AudioGrpc.Shared.Protos;
using static AudioGrpc.Shared.Protos.AudioStream;

namespace AudioGrpc.Server.Services;

/// <summary>
/// gRPC audio streaming service — relays audio chunks between call participants.
/// </summary>
public class AudioStreamServiceImpl : AudioStreamBase
{
    private readonly CallStateManager _state;
    private readonly ILogger<AudioStreamServiceImpl> _logger;

    // Active audio streams: callId -> (userId -> IServerStreamWriter)
    private static readonly Dictionary<string, Dictionary<string, IAsyncStreamWriter<AudioChunk>>> _streams = new();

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
        lock (_streams)
        {
            if (!_streams.ContainsKey(callId))
                _streams[callId] = new Dictionary<string, IAsyncStreamWriter<AudioChunk>>();
            _streams[callId][userId] = responseStream;
        }
        _state.Touch(userId);

        try
        {
            // Forward the first chunk to the other participants
            await ForwardAudioChunk(firstChunk, callId, userId);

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
            lock (_streams)
            {
                if (_streams.TryGetValue(callId, out var participants))
                {
                    participants.Remove(userId);
                    if (participants.Count == 0)
                        _streams.Remove(callId);
                }
            }
            _logger.LogInformation("AudioStream: user {UserId} left call {CallId}", userId, callId);
        }
    }

    private async Task ForwardAudioChunk(AudioChunk chunk, string fromUserId, string callId)
    {
        lock (_streams)
        {
            if (!_streams.TryGetValue(callId, out var participants))
                return;

            var tasks = new List<Task>();
            foreach (var (uid, writer) in participants)
            {
                if (uid != fromUserId)
                {
                    tasks.Add(writer.WriteAsync(chunk));
                }
            }

            if (tasks.Count > 0)
            {
                // Fire-and-forget is intentional: don't block the sender
                _ = Task.WhenAll(tasks).ContinueWith(t =>
                {
                    if (t.IsFaulted)
                        _logger.LogWarning(t.Exception, "Error forwarding audio chunk");
                });
            }
        }
    }
}
