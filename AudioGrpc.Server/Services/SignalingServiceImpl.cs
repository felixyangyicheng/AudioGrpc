using AudioGrpc.Server.Abstractions;
using Grpc.Core;
using AudioGrpc.Shared.Models;
using AudioGrpc.Shared.Protos;
using static AudioGrpc.Shared.Protos.Signaling;

namespace AudioGrpc.Server.Services;

/// <summary>
/// gRPC signaling service — handles user presence, call setup, and SDP/ICE relay.
/// All state goes through the <see cref="CallStateManager"/> facade, so the
/// service behaves identically on in-memory (single instance) and Redis
/// (multi instance) backends.
/// </summary>
public class SignalingServiceImpl : SignalingBase
{
    private readonly CallStateManager _state;
    private readonly IRealtimeBus _bus;
    private readonly ILogger<SignalingServiceImpl> _logger;

    public SignalingServiceImpl(CallStateManager state, IRealtimeBus bus, ILogger<SignalingServiceImpl> logger)
    {
        _state = state;
        _bus = bus;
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

    public override async Task<JoinResponse> Join(JoinRequest request, ServerCallContext context)
    {
        var username = ValidateUsername(request.Username);

        var userId = Guid.NewGuid().ToString("N");
        await _state.AddUserAsync(userId, username);

        var response = new JoinResponse { UserId = userId };
        response.Users.AddRange((await _state.GetAllUsersAsync()).Select(u => new UserInfo
        {
            UserId = u.UserId,
            Username = u.Username
        }));

        _logger.LogInformation("User {Username} joined with id {UserId}", username, userId);

        // Notify others (fire-and-forget; delivery errors are logged per hop).
        _ = _state.BroadcastUserListAsync();

        return response;
    }

    public override async Task<Empty> Leave(LeaveRequest request, ServerCallContext context)
    {
        var user = await _state.GetUserAsync(request.UserId);
        if (user != null)
        {
            // Clean up call state involving the leaving user first (while we
            // still know their username) so the other side is not left
            // ringing or orphaned by a stale offer/call.
            await CleanupCallStateOnLeaveAsync(user);

            await _state.RemoveUserAsync(request.UserId);
            _logger.LogInformation("User {Username} left", user.Username);
            await _state.BroadcastUserListAsync();
        }
        return new Empty();
    }

    /// <summary>
    /// Ends the leaving user's active call and cancels their pending offers
    /// (as caller and as callee), notifying the counterparties so their
    /// clients stop ringing / show the call as gone.
    /// </summary>
    private async Task CleanupCallStateOnLeaveAsync(User user)
    {
        // End the user's active call (if any); notify the other participants.
        var call = await _state.GetActiveCallForUserAsync(user.UserId);
        if (call != null)
        {
            await _state.RemoveCallAsync(call.CallId);
            foreach (var uid in call.UserIds.Where(u => u != user.UserId))
            {
                await _state.PushEventAsync(uid, new ServerEvent
                {
                    CallEnded = new CallEnded
                    {
                        CallId = call.CallId,
                        ByUserId = user.UserId
                    }
                });
            }
        }

        // Cancel the user's pending offer as caller; notify the callee.
        var offer = await _state.GetPendingOfferForUserAsync(user.UserId);
        if (offer != null)
        {
            await _state.RemoveOfferAsync(offer.CallId);
            await _state.PushEventAsync(offer.CalleeId, new ServerEvent
            {
                CallResult = new CallResult
                {
                    CallId = offer.CallId,
                    Success = false,
                    Message = "Caller left",
                    RemoteUser = new UserInfo { UserId = user.UserId, Username = user.Username },
                    Mode = offer.Mode
                }
            });
        }

        // Cancel pending offers targeting the user as callee; notify each caller.
        var offersAsCallee = await _state.GetPendingOffersForCalleeAsync(user.UserId);
        foreach (var o in offersAsCallee)
        {
            await _state.RemoveOfferAsync(o.CallId);
            await _state.PushEventAsync(o.CallerId, new ServerEvent
            {
                CallResult = new CallResult
                {
                    CallId = o.CallId,
                    Success = false,
                    Message = "Callee left",
                    RemoteUser = new UserInfo { UserId = user.UserId, Username = user.Username },
                    Mode = o.Mode
                }
            });
        }
    }

    public override async Task<Empty> Heartbeat(HeartbeatRequest request, ServerCallContext context)
    {
        if (await _state.GetUserAsync(request.UserId) == null)
        {
            // Session gone (swept or server restarted). The client re-joins
            // on NotFound; its event-stream self-heal is the backup path.
            throw new RpcException(new Status(StatusCode.NotFound,
                $"User {request.UserId} is no longer registered."));
        }

        await _state.TouchAsync(request.UserId);
        return new Empty();
    }

    public override async Task<CallResponse> CallUser(CallRequest request, ServerCallContext context)
    {
        var caller = await _state.GetUserAsync(request.CallerId);
        var callee = await _state.GetUserAsync(request.CalleeId);
        await _state.TouchAsync(request.CallerId);

        if (caller == null || callee == null)
        {
            return new CallResponse
            {
                Accepted = false,
                Message = "User not found"
            };
        }

        if (request.CallerId == request.CalleeId)
        {
            return new CallResponse
            {
                Accepted = false,
                Message = "Cannot call yourself"
            };
        }

        if (await _state.GetActiveCallForUserAsync(request.CallerId) != null)
        {
            return new CallResponse
            {
                Accepted = false,
                Message = "Caller is already in a call"
            };
        }

        if (await _state.GetActiveCallForUserAsync(request.CalleeId) != null)
        {
            return new CallResponse
            {
                Accepted = false,
                Message = "Callee is already in a call"
            };
        }

        if (await _state.GetPendingOfferForUserAsync(request.CallerId) != null)
        {
            return new CallResponse
            {
                Accepted = false,
                Message = "Caller already has a pending call"
            };
        }

        var offer = await _state.CreateOfferAsync(request.CallerId, request.CalleeId, request.Mode);

        _logger.LogInformation("Call from {Caller} to {Callee} (mode: {Mode})",
            caller.Username, callee.Username, request.Mode);

        // Push incoming call event to callee
        await _state.PushEventAsync(request.CalleeId, new ServerEvent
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
        await _state.TouchAsync(request.UserId);
        var offer = await _state.GetOfferAsync(request.CallId);
        if (offer == null)
        {
            _logger.LogWarning("AnswerCall: offer {CallId} not found", request.CallId);
            return new Empty();
        }

        // Only the callee may answer: a stale or forged request from anyone
        // else must not silently hijack the call.
        if (request.UserId != offer.CalleeId)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument,
                "Only the callee can answer this call."));
        }

        var caller = await _state.GetUserAsync(offer.CallerId);
        var callee = await _state.GetUserAsync(offer.CalleeId);

        if (caller == null || callee == null)
            return new Empty();

        await _state.RemoveOfferAsync(request.CallId);
        await _state.CreateCallAsync(request.CallId,
            new List<string> { offer.CallerId, offer.CalleeId }, offer.Mode);

        _logger.LogInformation("Call {CallId} accepted by {Callee}", request.CallId, callee.Username);

        // Notify caller that call was accepted
        await _state.PushEventAsync(offer.CallerId, new ServerEvent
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
        await _state.TouchAsync(request.UserId);
        var offer = await _state.GetOfferAsync(request.CallId);
        if (offer == null)
            return new Empty();

        // Only the callee may decline; validate before removing so a stray
        // request from anyone else leaves the offer intact for the callee.
        if (request.UserId != offer.CalleeId)
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument,
                "Only the callee can decline this call."));
        }

        await _state.RemoveOfferAsync(request.CallId);

        var caller = await _state.GetUserAsync(offer.CallerId);
        var callee = await _state.GetUserAsync(offer.CalleeId);

        if (caller == null)
            return new Empty();

        _logger.LogInformation("Call {CallId} declined by {UserId}", request.CallId, request.UserId);

        await _state.PushEventAsync(offer.CallerId, new ServerEvent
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
        await _state.TouchAsync(request.FromUserId);

        // Signals are only meaningful inside an active call: the sender and
        // receiver must both be participants of the call. Anything else is
        // rejected instead of being relayed to an arbitrary user.
        var call = await _state.GetCallAsync(request.CallId);
        if (call == null)
        {
            throw new RpcException(new Status(StatusCode.NotFound,
                $"Call {request.CallId} not found."));
        }
        if (!call.UserIds.Contains(request.FromUserId) || !call.UserIds.Contains(request.ToUserId))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument,
                "Signal sender and receiver must be participants of the call."));
        }

        // Keep both sides alive in the stale-user sweep: the receiver may be
        // idle (e.g. on a mute) yet still needs to get this signal.
        await _state.TouchAsync(request.ToUserId);

        _logger.LogDebug("Signal: {Type} from {From} to {To} (call {CallId})",
            request.Data.Type, request.FromUserId, request.ToUserId, request.CallId);

        await _state.PushEventAsync(request.ToUserId, new ServerEvent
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
        await _state.TouchAsync(request.UserId);

        var call = await _state.GetCallAsync(request.CallId);
        if (call == null)
            return new Empty();

        // Only a participant may end the call: a stray or forged request
        // must not terminate a call between two other users. Validate before
        // removing so the call survives the rejected request.
        if (!call.UserIds.Contains(request.UserId))
        {
            throw new RpcException(new Status(StatusCode.InvalidArgument,
                "Only a participant of the call can end it."));
        }

        await _state.RemoveCallAsync(request.CallId);

        _logger.LogInformation("Call {CallId} ended by {UserId}", request.CallId, request.UserId);

        foreach (var uid in call.UserIds.Where(u => u != request.UserId))
        {
            await _state.PushEventAsync(uid, new ServerEvent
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
        var user = await _state.GetUserAsync(request.UserId);
        if (user == null)
        {
            _logger.LogWarning("EventStream: user {UserId} not found", request.UserId);
            return;
        }
        await _state.TouchAsync(request.UserId);

        // Subscribe first, then push the current user list: on Redis-backed
        // deployments the publish must not race the SUBSCRIBE round trip
        // (Ready gates that). Fresh subscribers — and clients reconnecting
        // after a network blip — get current membership immediately.
        var subscription = _bus.SubscribeUser(user.UserId, async evt =>
        {
            await responseStream.WriteAsync(evt);
        }, context.CancellationToken);

        try
        {
            await subscription.Ready;

            var initial = CallStateManager.BuildUserListEvent(await _state.GetAllUsersAsync());
            await _state.PushEventAsync(user.UserId, initial);

            // Ends when the client's stream dies (handler failure tears the
            // subscription down) or the cancellation token fires.
            await subscription.Completion;
        }
        catch (OperationCanceledException)
        {
            _logger.LogInformation("EventStream cancelled for {UserId}", user.UserId);
        }
        finally
        {
            await subscription.DisposeAsync();
        }
    }
}