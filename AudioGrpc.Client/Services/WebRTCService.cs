using Microsoft.Extensions.Logging;
using Microsoft.JSInterop;

namespace AudioGrpc.Client.Services;

/// <summary>
/// C# bridge to the browser WebRTC API via JS interop.
/// Every interop call is guarded: a failing JS environment (unsupported
/// browser, blocked microphone, disposed circuit, missing peer connection)
/// logs a warning and degrades gracefully instead of throwing into the
/// caller (BL0016).
/// </summary>
public class WebRTCService
{
    private readonly IJSRuntime _js;
    private readonly ILogger<WebRTCService> _logger;

    public WebRTCService(IJSRuntime js, ILogger<WebRTCService> logger)
    {
        _js = js;
        _logger = logger;
    }

    private async Task<T?> InvokeGuardedAsync<T>(string identifier, params object?[] args)
        where T : class
    {
        try
        {
            return await _js.InvokeAsync<T>(identifier, args);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "JS interop {Identifier} failed", identifier);
            return null;
        }
    }

    private async Task InvokeGuardedVoidAsync(string identifier, params object?[] args)
    {
        try
        {
            await _js.InvokeVoidAsync(identifier, args);
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "JS interop {Identifier} failed", identifier);
        }
    }

    /// <summary>
    /// Request microphone access. Returns false when denied or unavailable.
    /// </summary>
    public async Task<bool> GetUserMedia()
    {
        try
        {
            return await _js.InvokeAsync<bool>("webrtcInterop.getUserMedia", new { audio = true });
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "JS interop webrtcInterop.getUserMedia failed");
            return false;
        }
    }

    /// <summary>
    /// Create an RTCPeerConnection for a call.
    /// </summary>
    public Task CreatePeerConnection(string callId)
        => InvokeGuardedVoidAsync("webrtcInterop.createPeerConnection", callId);

    /// <summary>
    /// Create an SDP offer as JSON string. Returns null on failure.
    /// </summary>
    public Task<string?> CreateOffer(string callId)
        => InvokeGuardedAsync<string>("webrtcInterop.createOffer", callId);

    /// <summary>
    /// Create an SDP answer as JSON string. Returns null on failure.
    /// </summary>
    public Task<string?> CreateAnswer(string callId)
        => InvokeGuardedAsync<string>("webrtcInterop.createAnswer", callId);

    /// <summary>
    /// Set remote SDP description from JSON.
    /// </summary>
    public Task SetRemoteDescription(string callId, string sdpJson)
        => InvokeGuardedVoidAsync("webrtcInterop.setRemoteDescription", callId, sdpJson);

    /// <summary>
    /// Add an ICE candidate from JSON.
    /// </summary>
    public Task AddIceCandidate(string callId, string candidateJson)
        => InvokeGuardedVoidAsync("webrtcInterop.addIceCandidate", callId, candidateJson);

    /// <summary>
    /// Close and cleanup a peer connection.
    /// </summary>
    public Task ClosePeerConnection(string callId)
        => InvokeGuardedVoidAsync("webrtcInterop.closePeerConnection", callId);

    /// <summary>
    /// Set up the ICE and track callbacks, passing a .NET object reference for callbacks.
    /// </summary>
    public Task SetupIceCallback<T>(string callId, DotNetObjectReference<T> dotNetRef) where T : class
        => InvokeGuardedVoidAsync("webrtcInterop.setupIceCallback", callId, dotNetRef);
}