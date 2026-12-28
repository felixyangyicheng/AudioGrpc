using Grpc.Core;
using AudioGrpc.Shared.Protos;
using static AudioGrpc.Shared.Protos.AudioStream;
using Microsoft.JSInterop;
using System.Runtime.CompilerServices;

namespace AudioGrpc.Client.Services;

/// <summary>
/// Manages the gRPC bidirectional audio streaming for a call.
/// Handles sending local audio chunks and receiving remote audio chunks.
///
/// A supervisor loop owns the stream lifecycle: when the duplex call breaks
/// (network blip, server restart, relay dropping this participant) the loop
/// reconnects with exponential backoff and re-registers, so audio recovers
/// without the user re-dialling. The same loop pattern the signaling client
/// uses for its event stream.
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
    private volatile bool _shouldRun;

    // Callback for when we receive remote audio
    public event Action<AudioChunk>? OnRemoteAudioChunk;

    private static readonly TimeSpan ReconnectInitialDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan ReconnectMaxDelay = TimeSpan.FromSeconds(15);

    public GrpcAudioStreamService(AudioStreamClient client, IJSRuntime js, ILogger<GrpcAudioStreamService> logger)
    {
        _client = client;
        _js = js;
        _logger = logger;
    }

    /// <summary>
    /// Start an audio stream for the given call. The supervisor loop keeps it
    /// alive; returns false only when the stream could not be created at all.
    /// </summary>
    public Task<bool> StartStream(string callId, string userId)
    {
        _callId = callId;
        _userId = userId;
        _sequenceNumber = 0;

        _cts?.Cancel();
        _cts?.Dispose();
        _cts = new CancellationTokenSource();
        _shouldRun = true;

        _stream = OpenStream();
        _ = RunSupervisorAsync(_cts.Token);

        _logger.LogInformation("Audio stream started for call {CallId}", callId);
        return Task.FromResult(true);
    }

    private AsyncDuplexStreamingCall<AudioChunk, AudioChunk> OpenStream()
        => _client.StreamAudio(cancellationToken: _cts?.Token ?? CancellationToken.None);

    /// <summary>
    /// Send an audio chunk to the server (to be relayed to the other participant).
    /// </summary>
    public async Task SendAudioChunk(byte[] audioData, string mimeType, int sampleRate)
    {
        var stream = _stream;
        if (stream == null || !_shouldRun) return;

        try
        {
            await stream.RequestStream.WriteAsync(BuildChunk(audioData, mimeType, sampleRate));
        }
        catch (Exception ex)
        {
            // The stream is likely broken. Do not tear it down here — the
            // supervisor owns the lifecycle and its read loop observes the
            // same failure and reconnects. Chunks are dropped while down.
            _logger.LogWarning(ex, "Error sending audio chunk");
        }
    }

    private AudioChunk BuildChunk(byte[] audioData, string mimeType = "audio/webm;codecs=opus", int sampleRate = 48000)
        => new()
        {
            CallId = _callId,
            FromUserId = _userId,
            AudioData = Google.Protobuf.ByteString.CopyFrom(audioData),
            SequenceNumber = Interlocked.Increment(ref _sequenceNumber),
            TimestampMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            MimeType = mimeType,
            SampleRate = sampleRate
        };

    /// <summary>
    /// Called from JS when audio data is available from MediaRecorder.
    /// </summary>
    [JSInvokable]
    public async Task OnAudioData(byte[] data)
    {
        await SendAudioChunk(data, "audio/webm;codecs=opus", 48000);
    }

    // ── Supervisor loop ──────────────────────────────────────

    private async Task RunSupervisorAsync(CancellationToken ct)
    {
        var delay = ReconnectInitialDelay;

        while (_shouldRun && !ct.IsCancellationRequested)
        {
            var stream = _stream;
            if (stream == null) break;

            try
            {
                // Registration probe: an empty chunk registers this user with
                // the relay immediately (and primes the request stream). The
                // JS playback side skips zero-length fragments.
                await stream.RequestStream.WriteAsync(BuildChunk(Array.Empty<byte>()), ct);

                await foreach (var chunk in stream.ResponseStream.ReadAllAsync(ct))
                {
                    delay = ReconnectInitialDelay; // healthy stream — reset backoff
                    await HandleRemoteChunkAsync(chunk);
                }

                // The stream completed without an error (server ended it).
                if (!_shouldRun || ct.IsCancellationRequested) break;
                _logger.LogWarning("Audio stream ended for call {CallId}; reconnecting in {Delay}", _callId, delay);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested || !_shouldRun)
            {
                break; // intentional shutdown
            }
            catch (Exception ex)
            {
                if (ct.IsCancellationRequested || !_shouldRun) break;
                _logger.LogWarning(ex, "Audio stream error for call {CallId}; reconnecting in {Delay}", _callId, delay);
            }

            // Unwind the broken stream's request side.
            try { await stream.RequestStream.CompleteAsync(); }
            catch { /* already faulted */ }

            try
            {
                await Task.Delay(delay, ct);
            }
            catch (OperationCanceledException)
            {
                break;
            }

            delay = TimeSpan.FromMilliseconds(
                Math.Min(delay.TotalMilliseconds * 2, ReconnectMaxDelay.TotalMilliseconds));

            // Re-register on a fresh duplex call.
            if (_shouldRun && !ct.IsCancellationRequested)
            {
                _stream = OpenStream();
            }
        }

        _logger.LogDebug("Audio stream supervisor exited for call {CallId}", _callId);
    }

    private async Task HandleRemoteChunkAsync(AudioChunk chunk)
    {
        OnRemoteAudioChunk?.Invoke(chunk);

        // Play the remote audio via JS. The byte[] is passed directly (the
        // interop serializer base64-encodes it anyway). JS streams fragments
        // through a MediaSource SourceBuffer for gapless playback.
        // Guarded: a JS-side failure must not kill the stream loop (which
        // would cause pointless reconnects).
        try
        {
            await _js.InvokeVoidAsync("audioRecorder.playRemoteAudio",
                chunk.AudioData.ToByteArray(), chunk.MimeType);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Failed to play remote audio chunk");
        }
    }

    /// <summary>
    /// Stop the audio stream (and its supervisor loop).
    /// </summary>
    public async Task StopStream()
    {
        var wasRunning = _shouldRun;
        _shouldRun = false;

        var stream = _stream;
        _stream = null;

        try
        {
            if (stream != null)
            {
                await stream.RequestStream.CompleteAsync();
            }
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Error stopping audio stream");
        }

        _cts?.Cancel();

        // Only touch JS when a stream actually ran — during server-side
        // prerendering this service is constructed and disposed per request
        // without ever starting, and interop there would just log noise.
        // JS interop can still fail (disposed circuit, missing element) —
        // guard it so cleanup always completes (BL0016).
        if (!wasRunning) return;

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