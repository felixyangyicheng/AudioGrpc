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
    private CancellationTokenSource? _heartbeatCts;
    // Guards TryRejoinAsync so the heartbeat and the event-stream self-heal
    // cannot both re-join at the same time (which would register two user
    // ids for one tab).
    private int _rejoining;

    // ── Events ──────────────────────────────────────────────
    public event Action<List<UserInfo>>? OnUserListUpdated;
    public event Action<IncomingCall>? OnIncomingCall;
    public event Action<CallResult>? OnCallResult;
    public event Action<SignalData>? OnSignalReceived;
    public event Action<CallEnded>? OnCallEnded;
    public event Action<AudioStreamReady>? OnAudioStreamReady;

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

        // Keep the session alive against the server's stale-user sweep
        StartHeartbeat();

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
        _heartbeatCts?.Cancel();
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

    // ── Heartbeat ───────────────────────────────────────────
    // Periodic liveness ping. Without it, an idle-but-open tab is swept after
    // CallStateManager.UserTtl and churns through sweep/re-join cycles (new
    // user id, full user-list broadcast) every few minutes. The interval is
    // well below the server's UserTtl (5 min).
    private static readonly TimeSpan HeartbeatInterval = TimeSpan.FromSeconds(60);

    private void StartHeartbeat()
    {
        _heartbeatCts?.Cancel();
        _heartbeatCts = new CancellationTokenSource();
        _ = HeartbeatLoopAsync(_heartbeatCts.Token);
    }

    private async Task HeartbeatLoopAsync(CancellationToken ct)
    {
        using var timer = new PeriodicTimer(HeartbeatInterval);
        try
        {
            while (await timer.WaitForNextTickAsync(ct))
            {
                if (string.IsNullOrEmpty(_userId)) continue;

                try
                {
                    await _client.HeartbeatAsync(new HeartbeatRequest { UserId = _userId });
                }
                catch (RpcException rex) when (rex.StatusCode == StatusCode.NotFound)
                {
                    // Server forgot this session (sweep or restart). Re-join
                    // directly: on Redis-backed multi-instance deployments the
                    // event stream is not torn down locally, so the heartbeat
                    // is the only detector. The guard prevents a duplicate
                    // join if the event-stream self-heal races us.
                    _logger.LogWarning("Heartbeat: session gone for {UserId}; re-joining", _userId);
                    await TryRejoinAsync();
                }
                catch (Exception ex)
                {
                    // Transient network errors: the next tick retries.
                    _logger.LogDebug(ex, "Heartbeat failed");
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Intentional shutdown (Leave/Dispose).
        }
    }

    private static readonly TimeSpan ReconnectInitialDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan ReconnectMaxDelay = TimeSpan.FromSeconds(15);
    // A stream that ends this quickly without delivering anything means the
    // server no longer knows this session (e.g. the user was swept as stale);
    // re-join instead of retrying forever.
    private static readonly TimeSpan SessionGoneThreshold = TimeSpan.FromSeconds(10);

    private async Task StartEventStream()
    {
        _cts?.Cancel();
        _cts = new CancellationTokenSource();
        var ct = _cts.Token;

        var delay = ReconnectInitialDelay;

        try
        {
            while (!ct.IsCancellationRequested && !string.IsNullOrEmpty(_userId))
            {
                var attemptStart = DateTime.UtcNow;
                var receivedAny = false;
                var streamEndedCleanly = false;

                try
                {
                    var request = new EventStreamRequest { UserId = _userId };
                    using var stream = _client.EventStream(request, cancellationToken: ct);

                    await foreach (var evt in stream.ResponseStream.ReadAllAsync(ct))
                    {
                        receivedAny = true;
                        delay = ReconnectInitialDelay; // healthy stream — reset backoff
                        HandleEvent(evt);
                    }

                    streamEndedCleanly = true;
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    break; // intentional shutdown (Leave/Dispose)
                }
                catch (Exception ex)
                {
                    if (ct.IsCancellationRequested || string.IsNullOrEmpty(_userId)) break;
                    _logger.LogWarning(ex, "Event stream error; reconnecting in {Delay}", delay);
                }

                if (ct.IsCancellationRequested || string.IsNullOrEmpty(_userId)) break;

                // Stream ended without an error (server returned). If nothing
                // arrived and it ended almost immediately, the server dropped
                // our session — re-join with a fresh user id.
                if (streamEndedCleanly && !receivedAny &&
                    DateTime.UtcNow - attemptStart < SessionGoneThreshold)
                {
                    _logger.LogWarning("Event stream session gone for {UserId}; re-joining", _userId);
                    var rejoined = await TryRejoinAsync();
                    if (!rejoined) break;
                    continue;
                }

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
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "Event stream loop fatal error");
        }
    }

    /// <summary>
    /// Re-acquire a user id after the server dropped our session.
    /// Returns false when re-joining fails or we were cancelled in the meantime.
    /// </summary>
    private async Task<bool> TryRejoinAsync()
    {
        // Only one re-join at a time (heartbeat and event-stream self-heal
        // may both detect the gone session).
        if (Interlocked.CompareExchange(ref _rejoining, 1, 0) != 0) return true;

        try
        {
            var response = await _client.JoinAsync(new JoinRequest { Username = _username });
            _userId = response.UserId;
            OnUserListUpdated?.Invoke(response.Users.ToList());
            return true;
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Re-join failed");
            return false;
        }
        finally
        {
            Interlocked.Exchange(ref _rejoining, 0);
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

            case ServerEvent.EventOneofCase.AudioStreamReady:
                OnAudioStreamReady?.Invoke(evt.AudioStreamReady);
                break;
        }
    }

    public async ValueTask DisposeAsync()
    {
        // Leave() cancels the event stream and sends the Leave RPC; dispose
        // the CTS afterwards so the reconnect loop observes cancellation
        // before the token source is gone.
        try
        {
            await Leave();
        }
        catch (Exception ex)
        {
            _logger.LogWarning(ex, "Error during dispose Leave");
        }
        finally
        {
            _cts?.Cancel();
            _cts?.Dispose();
            _cts = null;

            _heartbeatCts?.Cancel();
            _heartbeatCts?.Dispose();
            _heartbeatCts = null;
        }
    }
}
