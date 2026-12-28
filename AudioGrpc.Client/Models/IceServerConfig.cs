namespace AudioGrpc.Client.Models;

/// <summary>
/// One entry of the <c>AudioGrpc:IceServers</c> configuration
/// (wwwroot/appsettings.json). Mirrors the browser RTCIceServer shape:
/// <c>urls</c> may be a STUN or TURN URL list, with optional TURN
/// credentials. An empty/missing list falls back to the default STUN
/// servers in webrtcInterop.js.
/// </summary>
public class IceServerConfig
{
    public string[]? Urls { get; set; }
    public string? Username { get; set; }
    public string? Credential { get; set; }
}