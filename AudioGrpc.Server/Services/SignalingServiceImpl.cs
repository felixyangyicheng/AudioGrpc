using Grpc.Core;
using AudioGrpc.Server.Services;
using AudioGrpc.Shared.Models;
using AudioGrpc.Shared.Protos;
using static AudioGrpc.Shared.Protos.Signaling;

namespace AudioGrpc.Server.Services;

/// <summary>
/// gRPC signaling service — handles user presence, call setup, and SDP/ICE relay.
/// </summary>
public class SignalingServiceImpl : SignalingBase
{
    private readonly CallStateManager _state;
    private readonly ILogger<SignalingServiceImpl> _logger;

    public SignalingServiceImpl(CallStateManager state, ILogger<SignalingServiceImpl> logger)
    {
        _state = state;
        _logger = logger;
    }

    /// <summary>Maximum accepted username length (matches the client input).</summary>
    public const int MaxUsernameLength = 32;

    /// <summary>
    /// Trims and validates a username; raises InvalidArgument when empty,
    /// too long, or containing control characters.
    /// </summary>
    private static string ValidateUsername(string username)
    {
        var trimmed = (username ?? string.Empty).Trim();

        if (trimmed.Length == 0)
            throw new RpcException(new Status(StatusCode.InvalidArgument, "Username is required."));

        if (trimmed.Length > MaxUsernameLength)
            throw new RpcException(new Status(StatusCode.InvalidArgument,
                $"Username must be at most {MaxUsernameLength} characters."));

        if (trimmed.Any(char.IsControl))
            throw new RpcException(new Status(StatusCode.InvalidArgument,
                "Username must not contain control characters."));

        return trimmed;
    }

    public override Task<JoinResponse> Join(JoinRequest request, ServerCallContext context)
    {
        var username = ValidateUsername(request.Username);

        var userId = Guid.NewGuid().ToString("N");
        _state.AddUser(userId, username);

        var response = new JoinResponse { UserId = userId };
        response.Users.AddRange(_state.GetAllUsers().Select(u => new UserInfo
        {
            UserId = u.UserId,
            Username = u.Username
        }));

        _logger.LogInformation("User {Username} joined with id {UserId}", username, userId);

        // Notify others
        _ = _state.BroadcastUserList();

        return Task.FromResult(response);
    }

    public override async Task<Empty> Leave(LeaveRequest request, ServerCallContext context)
    {
        var user = _state.GetUser(request.UserId);
        if (user != null)
        {
            _state.RemoveUser(request.UserId);
            _logger.LogInformation("User {Username} left", user.Username);
            await _state.BroadcastUserList();
        }
        return new Empty();
    }

    public override Task<Empty> Heartbeat(HeartbeatRequest request, ServerCallContext context)
    {
        if (_state.GetUser(request.UserId) == null)
        {
            // Session gone (swept or server restarted). The client's event
            // stream self-heal re-joins; NotFound tells it promptly.
            throw new RpcException(new Status(StatusCode.NotFound,
                $"User {request.UserId} is no longer registered."));
        }

        _state.Touch(request.UserId);
        return Task.FromResult(new Empty());
    }

    public override async Task<CallResponse> CallUser(CallRequest request, ServerCallContext context)
    {
        var caller = _state.GetUser(request.CallerId);
        var callee = _state.GetUser(request.CalleeId);
        _state.Touch(request.CallerId);

        if (caller == null || callee == null)
        {
            return new CallResponse
            {
                Accepted = false,
                Message = "User not found"
            };
        }

        var mode = request.Mode;

        var offer = _state.CreateOffer(request.CallerId, request.CalleeId, mode);

        _logger.LogInformation("Call from {Caller} to {Callee} (mode: {Mode})",
            caller.Username, callee.Username, mode);

        // Push incoming call event to callee
        await _state.PushEvent(request.CalleeId, new ServerEvent
        {
            IncomingCall = new IncomingCall
            {
                CallId = offer.CallId,
                Mode = request.Mode,
                Caller = new UserInfo { UserId = caller.UserId, Username = caller.Username }
            }
        });

        return new CallResponse
        {
            Accepted = true,
            CallId = offer.CallId,
            Message = $"Calling {callee.Username}..."
        };
    }

    public override async Task<Empty> AnswerCall(AnswerCallRequest request, ServerCallContext context)
    {
        _state.Touch(request.UserId);
        var offer = _state.GetOffer(request.CallId);
        if (offer == null)
        {
            _logger.LogWarning("AnswerCall: offer {CallId} not found", request.CallId);
            return new Empty();
        }

        var caller = _state.GetUser(offer.CallerId);
        var callee = _state.GetUser(offer.CalleeId);

        if (caller == null || callee == null)
            return new Empty();

        _state.RemoveOffer(request.CallId);
        _state.CreateCall(request.CallId, new List<string> { offer.CallerId, offer.CalleeId }, offer.Mode);

        _logger.LogInformation("Call {CallId} accepted by {Callee}", request.CallId, callee.Username);

        // Notify caller that call was accepted
        await _state.PushEvent(offer.CallerId, new ServerEvent
        {
            CallResult = new CallResult
            {
                CallId = request.CallId,
                Success = true,
                Message = "Call accepted",
                RemoteUser = new UserInfo { UserId = callee.UserId, Username = callee.Username },
                Mode = offer.Mode
            }
        });

        return new Empty();
    }

    public override async Task<Empty> DeclineCall(AnswerCallRequest request, ServerCallContext context)
    {
        _state.Touch(request.UserId);
        var offer = _state.RemoveOffer(request.CallId);
        if (offer == null)
            return new Empty();

        var caller = _state.GetUser(offer.CallerId);
        var callee = _state.GetUser(offer.CalleeId);

        if (caller == null)
            return new Empty();

        _logger.LogInformation("Call {CallId} declined by {UserId}", request.CallId, request.UserId);

        await _state.PushEvent(offer.CallerId, new ServerEvent
        {
            CallResult = new CallResult
            {
                CallId = request.CallId,
                Success = false,
                Message = "Call declined",
                RemoteUser = callee != null
                    ? new UserInfo { UserId = callee.UserId, Username = callee.Username }
                    : null
            }
        });

        return new Empty();
    }

    public override async Task<Empty> SendSignal(SignalRequest request, ServerCallContext context)
    {
        _state.Touch(request.FromUserId);
        _logger.LogDebug("Signal: {Type} from {From} to {To} (call {CallId})",
            request.Data.Type, request.FromUserId, request.ToUserId, request.CallId);

        await _state.PushEvent(request.ToUserId, new ServerEvent
        {
            SignalReceived = new SignalData
            {
                Type = request.Data.Type,
                Payload = request.Data.Payload
            }
        });

        return new Empty();
    }

    public override async Task<Empty> EndCall(EndCallRequest request, ServerCallContext context)
    {
        _state.Touch(request.UserId);
        var call = _state.RemoveCall(request.CallId);
        if (call == null)
            return new Empty();

        _logger.LogInformation("Call {CallId} ended by {UserId}", request.CallId, request.UserId);

        foreach (var uid in call.UserIds.Where(u => u != request.UserId))
        {
            await _state.PushEvent(uid, new ServerEvent
            {
                CallEnded = new CallEnded
                {
                    CallId = request.CallId,
                    ByUserId = request.UserId
                }
            });
        }

        return new Empty();
    }

    public override async Task EventStream(EventStreamRequest request, IServerStreamWriter<ServerEvent> responseStream, ServerCallContext context)
    {
        // The client passes the user_id it received from Join — no username
        // lookup needed (duplicate usernames / multiple tabs were ambiguous).
        var user = _state.GetUser(request.UserId);
        if (user == null)
        {
            _logger.LogWarning("EventStream: user {UserId} not found", request.UserId);
            return;
        }
        _state.Touch(request.UserId);

        var channel = _state.GetOrCreateEventChannel(user.UserId);
        var reader = channel.Reader;

        // Push the current user list immediately: fresh subscribers (and
        // clients that reconnect after a network blip while keeping their
        // user id) get the current membership without waiting for the next
        // join/leave. Doubles as a "stream ready" handshake.
        var initial = new ServerEvent { UserListUpdate = new UserListUpdate() };
        initial.UserListUpdate.Users.AddRange(
            _state.GetAllUsers().Select(u => new UserInfo { UserId = u.UserId, Username = u.Username }));
        await _state.PushEvent(user.UserId, initial);

        try
        {
            await foreach (var evt in reader.ReadAllAsync(context.CancellationToken))
            {
                await responseStream.WriteAsync(evt);
            }
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("EventStream cancelled for {UserId}", request.UserId);
        }
    }
}
