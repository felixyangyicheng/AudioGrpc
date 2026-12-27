using Grpc.Core;
using AudioGrpc.Shared.Protos;
using static AudioGrpc.Shared.Protos.AudioStream;
using Microsoft.JSInterop;
using System.Runtime.CompilerServices;

namespace AudioGrpc.Client.Services;

/// <summary>
/// Manages the gRPC bidirectional audio streaming for a call.
/// Handles sending local audio chunks and receiving remote audio chunks.
/// </summary>
public class GrpcAudioStreamService : IAsyncDisposable
{
    private readonly AudioStreamClient _client;
    private readonly IJSRuntime _js;
    private readonly ILogger<GrpcAudioStreamService> _logger;

    private AsyncDuplexStreamingCall<AudioChunk, AudioChunk>? _stream;
    private CancellationTokenSource? _cts;
    private string _callId = string.Empty;
    private string _userId = string.Empty;
    private int _sequenceNumber;

    // Callback for when we receive remote audio
    public event Action<AudioChunk>? OnRemoteAudioChunk;

    public GrpcAudioStreamService(AudioStreamClient client, IJSRuntime js, ILogger<GrpcAudioStreamService> logger)
    {
        _client = client;
        _js = js;
        _logger = logger;
    }

    /// <summary>
    /// Start an audio stream for the given call.
    /// </summary>
    public async Task<bool> StartStream(string callId, string userId)
    {
        _callId = callId;
        _userId = userId;
        _sequenceNumber = 0;
        _cts = new CancellationTokenSource();

        try
        {
            _stream = _client.StreamAudio(cancellationToken: _cts.Token);

            // Start reading from the server in the background. No Task.Run —
            // the loop is async and yields at the first await; the extra
            // thread-pool hop only added latency.
            _ = ReceiveAudioLoop(_cts.Token);

            _logger.LogInformation("Audio stream started for call {CallId}", callId);
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Failed to start audio stream for call {CallId}", callId);
            return false;
        }
    }

    /// <summary>
    /// Send an audio chunk to the server (to be relayed to the other participant).
    /// </summary>
    public async Task SendAudioChunk(byte[] audioData, string mimeType, int sampleRate)
    {
        if (_stream == null) return;

        try
        {
            var chunk = new AudioChunk
            {
                CallId = _callId,
                FromUserId = _userId,
                AudioData = Google.Protobuf.ByteString.CopyFrom(audioData),
                SequenceNumber = Interlocked.Increment(ref _sequenceNumber),
                TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                MimeType = mimeType,
                SampleRate = sampleRate
            };

            await _stream.RequestStream.WriteAsync(chunk);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Error sending audio chunk");
        }
    }

    /// <summary>
    /// Called from JS when audio data is available from MediaRecorder.
    /// Converts the blob to byte[] and sends via gRPC.
    /// </summary>
    [JSInvokable]
    public async Task OnAudioData(byte[] data)
    {
        await SendAudioChunk(data, "audio/webm;codecs=opus", 48000);
    }

    private async Task ReceiveAudioLoop(CancellationToken ct)
    {
        try
        {
            if (_stream == null) return;

            await foreach (var chunk in _stream.ResponseStream.ReadAllAsync(ct))
            {
                OnRemoteAudioChunk?.Invoke(chunk);

                // Play the remote audio via JS. The byte[] is passed directly
                // (previously hand-encoded to base64 in C# — the interop
                // serializer does that anyway, costing an extra copy + string
                // allocation per chunk). JS streams the fragments through a
                // MediaSource SourceBuffer for gapless playback.
                await _js.InvokeVoidAsync("audioRecorder.playRemoteAudio",
                    chunk.AudioData.ToByteArray(), chunk.MimeType);
            }
        }
        catch (OperationCanceledException) { }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Audio receive loop error");
        }
    }

    /// <summary>
    /// Stop the audio stream.
    /// </summary>
    public async Task StopStream()
    {
        try
        {
            if (_stream != null)
            {
                await _stream.RequestStream.CompleteAsync();
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Error stopping audio stream");
        }

        _cts?.Cancel();
        _stream = null;

        // JS interop can fail (disposed circuit, missing element) — guard it
        // so cleanup always completes (BL0016).
        try
        {
            await _js.InvokeVoidAsync("audioRecorder.stopRecording");
            await _js.InvokeVoidAsync("audioRecorder.stopRemoteAudio");
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Error stopping audio recorder");
        }
    }

    public async ValueTask DisposeAsync()
    {
        // Always release the CTS, even if stopping the stream throws
        // (e.g. the JS interop call fails).
        try
        {
            await StopStream();
        }
        finally
        {
            _cts?.Cancel();
            _cts?.Dispose();
            _cts = null;
        }
    }
}
