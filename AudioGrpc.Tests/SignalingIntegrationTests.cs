using System.Text.Json;
using AudioGrpc.Server.Services;
using AudioGrpc.Shared.Protos;
using Grpc.Core;
using Grpc.Net.Client;
using Grpc.Net.Client.Web;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Xunit;
using static AudioGrpc.Shared.Protos.Signaling;

namespace AudioGrpc.Tests;

/// <summary>
/// End-to-end signaling tests against the real server pipeline
/// (WebApplicationFactory + gRPC-Web over the in-memory test server):
/// join/user list, call lifecycle, signal relay, heartbeat, input
/// validation and both auth modes.
/// </summary>
public sealed class SignalingIntegrationTests : IAsyncLifetime
{
    private WebApplicationFactory<Program> _factory = null!;
    private GrpcChannel _channel = null!;
    private SignalingClient _client = null!;

    public Task InitializeAsync()
    {
        _factory = new WebApplicationFactory<Program>();
        _channel = CreateChannel(_factory);
        _client = new SignalingClient(_channel);
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        _channel.Dispose();
        await _factory.DisposeAsync();
    }

    private static GrpcChannel CreateChannel(WebApplicationFactory<Program> factory)
    {
        // gRPC-Web (the protocol the browser client uses) over the in-memory
        // test server handler.
        var handler = new GrpcWebHandler(GrpcWebMode.GrpcWeb, factory.Server.CreateHandler());
        return GrpcChannel.ForAddress("http://localhost", new GrpcChannelOptions
        {
            HttpHandler = handler
        });
    }

    private async Task<string> JoinAsync(string username)
    {
        var resp = await _client.JoinAsync(new JoinRequest { Username = username });
        Assert.False(string.IsNullOrEmpty(resp.UserId));
        return resp.UserId;
    }

    private static async Task<ServerEvent> ReadNextAsync(
        AsyncServerStreamingCall<ServerEvent> stream, CancellationToken ct)
    {
        if (!await stream.ResponseStream.MoveNext(ct))
            throw new TimeoutException("Event stream ended before an event arrived.");
        return stream.ResponseStream.Current;
    }

    private static async Task<ServerEvent> ReadMatchingAsync(
        AsyncServerStreamingCall<ServerEvent> stream,
        Func<ServerEvent, bool> predicate, CancellationToken ct)
    {
        while (await stream.ResponseStream.MoveNext(ct))
        {
            var evt = stream.ResponseStream.Current;
            if (predicate(evt)) return evt;
        }
        throw new TimeoutException("Stream ended before a matching event arrived.");
    }

    // Ã¢â€â‚¬Ã¢â€â‚¬ Presence Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬

    [Fact]
    public async Task Join_ReturnsUserIdAndUserList()
    {
        var userId = await JoinAsync("alice");

        var resp = await _client.JoinAsync(new JoinRequest { Username = "alice2" });
        Assert.Contains(resp.Users, u => u.UserId == userId && u.Username == "alice");
        Assert.Contains(resp.Users, u => u.UserId == resp.UserId && u.Username == "alice2");
    }

    [Fact]
    public async Task EventStream_PushesInitialUserListOnRegistration()
    {
        await JoinAsync("alice");
        await JoinAsync("bob");
        var carolId = await JoinAsync("carol");

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        using var stream = _client.EventStream(
            new EventStreamRequest { UserId = carolId }, cancellationToken: cts.Token);

        var first = await ReadNextAsync(stream, cts.Token);

        Assert.Equal(ServerEvent.EventOneofCase.UserListUpdate, first.EventCase);
        var names = first.UserListUpdate.Users.Select(u => u.Username)
            .OrderBy(x => x, StringComparer.Ordinal).ToArray();
        Assert.Equal(new[] { "alice", "bob", "carol" }, names);
    }

    [Fact]
    public async Task EventStream_UnknownUser_EndsWithoutEvents()
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var stream = _client.EventStream(
            new EventStreamRequest { UserId = "ghost" }, cancellationToken: cts.Token);

        var count = 0;
        await foreach (var _ in stream.ResponseStream.ReadAllAsync(cts.Token)) count++;

        Assert.Equal(0, count);
    }

    // Ã¢â€â‚¬Ã¢â€â‚¬ Call lifecycle Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬

    [Fact]
    public async Task CallUser_RingsCallee_AnswerEndsAndCleansUp()
    {
        var aliceId = await JoinAsync("alice");
        var bobId = await JoinAsync("bob");

        // Callee stream: the initial UserListUpdate confirms registration.
        using var bobCts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        using var bobStream = _client.EventStream(
            new EventStreamRequest { UserId = bobId }, cancellationToken: bobCts.Token);
        Assert.Equal(ServerEvent.EventOneofCase.UserListUpdate,
            (await ReadNextAsync(bobStream, bobCts.Token)).EventCase);

        // Caller stream (will receive CallResult / CallEnded).
        using var aliceCts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
        using var aliceStream = _client.EventStream(
            new EventStreamRequest { UserId = aliceId }, cancellationToken: aliceCts.Token);
        Assert.Equal(ServerEvent.EventOneofCase.UserListUpdate,
            (await ReadNextAsync(aliceStream, aliceCts.Token)).EventCase);

        // Caller dials.
        var call = await _client.CallUserAsync(new CallRequest
        {
            CallerId = aliceId,
            CalleeId = bobId,
            Mode = CallMode.Webrtc
        });
        Assert.True(call.Accepted);
        Assert.False(string.IsNullOrEmpty(call.CallId));

        // Callee rings.
        var incoming = await ReadMatchingAsync(bobStream,
            e => e.EventCase == ServerEvent.EventOneofCase.IncomingCall, bobCts.Token);
        Assert.Equal(call.CallId, incoming.IncomingCall.CallId);
        Assert.Equal("alice", incoming.IncomingCall.Caller.Username);
        Assert.Equal(CallMode.Webrtc, incoming.IncomingCall.Mode);

        // Callee answers -> server records an active call.
        await _client.AnswerCallAsync(new AnswerCallRequest
        {
            CallId = call.CallId,
            UserId = bobId,
            Accept = true
        });
        var state = _factory.Services.GetRequiredService<CallStateManager>();
        Assert.NotNull(state.GetCall(call.CallId));

        // Caller is notified of the acceptance.
        var result = await ReadMatchingAsync(aliceStream,
            e => e.EventCase == ServerEvent.EventOneofCase.CallResult, aliceCts.Token);
        Assert.True(result.CallResult.Success);
        Assert.Equal("bob", result.CallResult.RemoteUser.Username);

        // Caller hangs up -> call removed, callee notified.
        await _client.EndCallAsync(new EndCallRequest { CallId = call.CallId, UserId = aliceId });
        Assert.Null(state.GetCall(call.CallId));

        var ended = await ReadMatchingAsync(bobStream,
            e => e.EventCase == ServerEvent.EventOneofCase.CallEnded, bobCts.Token);
        Assert.Equal(call.CallId, ended.CallEnded.CallId);
        Assert.Equal(aliceId, ended.CallEnded.ByUserId);
    }

    [Fact]
    public async Task CallUser_UnknownCallee_NotAccepted()
    {
        var aliceId = await JoinAsync("alice");

        var resp = await _client.CallUserAsync(new CallRequest
        {
            CallerId = aliceId,
            CalleeId = "ghost",
            Mode = CallMode.GrpcAudio
        });

        Assert.False(resp.Accepted);
        Assert.Equal("User not found", resp.Message);
    }

    [Fact]
    public async Task SendSignal_RelaysToTargetStream()
    {
        var aliceId = await JoinAsync("alice");
        var bobId = await JoinAsync("bob");

        using var bobCts = new CancellationTokenSource(TimeSpan.FromSeconds(15));
        using var bobStream = _client.EventStream(
            new EventStreamRequest { UserId = bobId }, cancellationToken: bobCts.Token);
        Assert.Equal(ServerEvent.EventOneofCase.UserListUpdate,
            (await ReadNextAsync(bobStream, bobCts.Token)).EventCase);

        await _client.SendSignalAsync(new SignalRequest
        {
            CallId = "call-1",
            FromUserId = aliceId,
            ToUserId = bobId,
            Data = new SignalData { Type = "offer", Payload = "{\"sdp\":\"x\"}" }
        });

        var signal = await ReadMatchingAsync(bobStream,
            e => e.EventCase == ServerEvent.EventOneofCase.SignalReceived, bobCts.Token);
        Assert.Equal("offer", signal.SignalReceived.Type);
        Assert.Equal("{\"sdp\":\"x\"}", signal.SignalReceived.Payload);
    }

    // Ã¢â€â‚¬Ã¢â€â‚¬ Heartbeat Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬

    [Fact]
    public async Task Heartbeat_KnownUserOk_UnknownUserNotFound()
    {
        var aliceId = await JoinAsync("alice");

        await _client.HeartbeatAsync(new HeartbeatRequest { UserId = aliceId });

        var ex = await Assert.ThrowsAsync<RpcException>(async () => await _client.HeartbeatAsync(new HeartbeatRequest { UserId = "ghost" }).ResponseAsync);
        Assert.Equal(StatusCode.NotFound, ex.StatusCode);
    }

    // Ã¢â€â‚¬Ã¢â€â‚¬ Input validation Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬

    [Fact]
    public async Task Join_InvalidUsernames_Rejected()
    {
        var empty = await Assert.ThrowsAsync<RpcException>(async () => await _client.JoinAsync(new JoinRequest { Username = "   " }).ResponseAsync);
        Assert.Equal(StatusCode.InvalidArgument, empty.StatusCode);

        var tooLong = await Assert.ThrowsAsync<RpcException>(async () => await _client.JoinAsync(new JoinRequest { Username = new string('x', 33) }).ResponseAsync);
        Assert.Equal(StatusCode.InvalidArgument, tooLong.StatusCode);

        // Valid after the failures.
        var ok = await _client.JoinAsync(new JoinRequest { Username = "  alice  " });
        Assert.Contains(ok.Users, u => u.Username == "alice"); // trimmed
    }

    // Ã¢â€â‚¬Ã¢â€â‚¬ Auth modes Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬Ã¢â€â‚¬

    [Fact]
    public async Task SharedTokenAuth_EnforcedWhenConfigured()
    {
        using var factory = new WebApplicationFactory<Program>()
            .WithWebHostBuilder(b => b.UseSetting("AudioGrpc:AuthToken", "secret123"));
        using var channel = CreateChannel(factory);
        var client = new SignalingClient(channel);

        var ex = await Assert.ThrowsAsync<RpcException>(async () => await client.JoinAsync(new JoinRequest { Username = "x" }).ResponseAsync);
        Assert.Equal(StatusCode.Unauthenticated, ex.StatusCode);

        var headers = new Metadata { { "authorization", "Bearer secret123" } };
        var resp = await client.JoinAsync(new JoinRequest { Username = "x" }, headers: headers);
        Assert.False(string.IsNullOrEmpty(resp.UserId));

        // Wrong token also rejected.
        var wrong = new Metadata { { "authorization", "Bearer nope" } };
        ex = await Assert.ThrowsAsync<RpcException>(async () => await client.JoinAsync(new JoinRequest { Username = "y" }, headers: wrong).ResponseAsync);
        Assert.Equal(StatusCode.Unauthenticated, ex.StatusCode);

        // HTTP health endpoint stays open for monitors.
        var health = await factory.CreateClient().GetAsync("/health");
        Assert.True(health.IsSuccessStatusCode);
    }

    [Fact]
    public async Task JwtAuth_IssuesTokenAndValidatesCalls()
    {
        using var factory = new WebApplicationFactory<Program>()
            .WithWebHostBuilder(b => b.UseSetting(
                "AudioGrpc:Jwt:SigningKey", "integration-test-signing-key-0123456789"));

        // The token endpoint issues a session token.
        var http = factory.CreateClient();
        var tokenResp = await http.PostAsync("/auth/token", null);
        Assert.True(tokenResp.IsSuccessStatusCode);
        using var doc = JsonDocument.Parse(await tokenResp.Content.ReadAsStringAsync());
        var token = doc.RootElement.GetProperty("token").GetString();
        Assert.False(string.IsNullOrEmpty(token));

        using var channel = CreateChannel(factory);
        var client = new SignalingClient(channel);

        // No token -> Unauthenticated.
        var ex = await Assert.ThrowsAsync<RpcException>(async () => await client.JoinAsync(new JoinRequest { Username = "x" }).ResponseAsync);
        Assert.Equal(StatusCode.Unauthenticated, ex.StatusCode);

        // Valid token -> accepted.
        var headers = new Metadata { { "authorization", $"Bearer {token}" } };
        var resp = await client.JoinAsync(new JoinRequest { Username = "x" }, headers: headers);
        Assert.False(string.IsNullOrEmpty(resp.UserId));

        // Garbage token -> Unauthenticated.
        var bad = new Metadata { { "authorization", "Bearer abc.def.ghi" } };
        ex = await Assert.ThrowsAsync<RpcException>(async () => await client.JoinAsync(new JoinRequest { Username = "y" }, headers: bad).ResponseAsync);
        Assert.Equal(StatusCode.Unauthenticated, ex.StatusCode);
    }
}