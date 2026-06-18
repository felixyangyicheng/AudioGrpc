using Microsoft.JSInterop;

namespace AudioGrpc.Client.Services;

/// <summary>
/// C# bridge to the browser WebRTC API via JS interop.
/// Mirrors the existing AudioWebRTC WebRTCService.cs pattern.
/// </summary>
public class WebRTCService
{
    private readonly IJSRuntime _js;

    public WebRTCService(IJSRuntime js)
    {
        _js = js;
    }

    /// <summary>
    /// Request microphone access.
    /// </summary>
    public async Task<bool> GetUserMedia()
    {
        return await _js.InvokeAsync<bool>("webrtcInterop.getUserMedia", new { audio = true });
    }

    /// <summary>
    /// Create an RTCPeerConnection for a call.
    /// </summary>
    public async Task CreatePeerConnection(string callId)
    {
        await _js.InvokeVoidAsync("webrtcInterop.createPeerConnection", callId);
    }

    /// <summary>
    /// Create an SDP offer as JSON string.
    /// </summary>
    public async Task<string> CreateOffer(string callId)
    {
        return await _js.InvokeAsync<string>("webrtcInterop.createOffer", callId);
    }

    /// <summary>
    /// Create an SDP answer as JSON string.
    /// </summary>
    public async Task<string> CreateAnswer(string callId)
    {
        return await _js.InvokeAsync<string>("webrtcInterop.createAnswer", callId);
    }

    /// <summary>
    /// Set remote SDP description from JSON.
    /// </summary>
    public async Task SetRemoteDescription(string callId, string sdpJson)
    {
        await _js.InvokeVoidAsync("webrtcInterop.setRemoteDescription", callId, sdpJson);
    }

    /// <summary>
    /// Add an ICE candidate from JSON.
    /// </summary>
    public async Task AddIceCandidate(string callId, string candidateJson)
    {
        await _js.InvokeVoidAsync("webrtcInterop.addIceCandidate", callId, candidateJson);
    }

    /// <summary>
    /// Close and cleanup a peer connection.
    /// </summary>
    public async Task ClosePeerConnection(string callId)
    {
        await _js.InvokeVoidAsync("webrtcInterop.closePeerConnection", callId);
    }

    /// <summary>
    /// Set up the ICE and track callbacks, passing a .NET object reference for callbacks.
    /// </summary>
    public async Task SetupIceCallback<T>(string callId, DotNetObjectReference<T> dotNetRef) where T : class
    {
        await _js.InvokeVoidAsync("webrtcInterop.setupIceCallback", callId, dotNetRef);
    }
}
