using Grpc.Core;
using AudioGrpc.Shared.Protos;
using static AudioGrpc.Shared.Protos.Signaling;
using System.Runtime.CompilerServices;

namespace AudioGrpc.Client.Services;

/// <summary>
/// Wraps the gRPC Signaling client for use from Blazor components.
/// Manages connection lifecycle, event stream, and provides C# events.
/// </summary>
public class GrpcSignalingService : IAsyncDisposable
{
    private readonly SignalingClient _client;
    private readonly ILogger<GrpcSignalingService> _logger;

    private string _userId = string.Empty;
    private string _username = string.Empty;
    private CancellationTokenSource? _cts;

    // ── Events ──────────────────────────────────────────────
    public event Action<List<UserInfo>>? OnUserListUpdated;
    public event Action<IncomingCall>? OnIncomingCall;
    public event Action<CallResult>? OnCallResult;
    public event Action<SignalData>? OnSignalReceived;
    public event Action<CallEnded>? OnCallEnded;

    public string UserId => _userId;
    public bool IsConnected => !string.IsNullOrEmpty(_userId);

    public GrpcSignalingService(SignalingClient client, ILogger<GrpcSignalingService> logger)
    {
        _client = client;
        _logger = logger;
    }

    /// <summary>
    /// Join the signaling server.
    /// </summary>
    public async Task<JoinResponse> Join(string username)
    {
        var request = new JoinRequest { Username = username };
        var response = await _client.JoinAsync(request);

        _userId = response.UserId;
        _username = username;

        _logger.LogInformation("Joined as {Username} (id: {UserId})", username, _userId);

        // Start the event stream
        _ = StartEventStream();

        return response;
    }

    /// <summary>
    /// Leave the signaling server.
    /// </summary>
    public async Task Leave()
    {
        if (!IsConnected) return;

        try
        {
            await _client.LeaveAsync(new LeaveRequest { UserId = _userId });
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Error leaving");
        }

        _cts?.Cancel();
        _userId = string.Empty;
        _username = string.Empty;
    }

    /// <summary>
    /// Call another user.
    /// </summary>
    public async Task<CallResponse> CallUser(string calleeId, CallMode mode)
    {
        return await _client.CallUserAsync(new CallRequest
        {
            CallerId = _userId,
            CalleeId = calleeId,
            Mode = mode
        });
    }

    /// <summary>
    /// Answer an incoming call.
    /// </summary>
    public async Task AnswerCall(string callId, bool accept)
    {
        await _client.AnswerCallAsync(new AnswerCallRequest
        {
            CallId = callId,
            UserId = _userId,
            Accept = accept
        });
    }

    /// <summary>
    /// Decline an incoming call.
    /// </summary>
    public async Task DeclineCall(string callId)
    {
        await _client.DeclineCallAsync(new AnswerCallRequest
        {
            CallId = callId,
            UserId = _userId
        });
    }

    /// <summary>
    /// Send signaling data (SDP offer/answer or ICE candidate) to a peer.
    /// </summary>
    public async Task SendSignal(string callId, string toUserId, string type, string payload)
    {
        await _client.SendSignalAsync(new SignalRequest
        {
            CallId = callId,
            FromUserId = _userId,
            ToUserId = toUserId,
            Data = new SignalData { Type = type, Payload = payload }
        });
    }

    /// <summary>
    /// End an active call.
    /// </summary>
    public async Task EndCall(string callId)
    {
        await _client.EndCallAsync(new EndCallRequest
        {
            CallId = callId,
            UserId = _userId
        });
    }

    // ── Event Stream ────────────────────────────────────────

    private async Task StartEventStream()
    {
        _cts?.Cancel();
        _cts = new CancellationTokenSource();

        try
        {
            var request = new EventStreamRequest { UserId = _userId };
            using var stream = _client.EventStream(request, cancellationToken: _cts.Token);

            await foreach (var evt in stream.ResponseStream.ReadAllAsync(_cts.Token))
            {
                HandleEvent(evt);
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("Event stream cancelled");
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Event stream error");
        }
    }

    private void HandleEvent(ServerEvent evt)
    {
        switch (evt.EventCase)
        {
            case ServerEvent.EventOneofCase.UserListUpdate:
                OnUserListUpdated?.Invoke(evt.UserListUpdate.Users.ToList());
                break;

            case ServerEvent.EventOneofCase.IncomingCall:
                OnIncomingCall?.Invoke(evt.IncomingCall);
                break;

            case ServerEvent.EventOneofCase.CallResult:
                OnCallResult?.Invoke(evt.CallResult);
                break;

            case ServerEvent.EventOneofCase.SignalReceived:
                OnSignalReceived?.Invoke(evt.SignalReceived);
                break;

            case ServerEvent.EventOneofCase.CallEnded:
                OnCallEnded?.Invoke(evt.CallEnded);
                break;
        }
    }

    public async ValueTask DisposeAsync()
    {
        _cts?.Cancel();
        _cts?.Dispose();
        await Leave();
    }
}
