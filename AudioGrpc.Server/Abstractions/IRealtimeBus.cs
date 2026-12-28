using System.Linq;
using AudioGrpc.Shared.Protos;

namespace AudioGrpc.Server.Abstractions;

/// <summary>
/// Realtime transport between server instances: per-user event fan-out
/// (user lists, incoming calls, signals, call results) and per-call audio
/// relay. Two implementations — <c>InMemoryRealtimeBus</c> (single instance,
/// local channels) and <c>RedisRealtimeBus</c> (Redis pub/sub, any number of
/// instances).
/// </summary>
public interface IRealtimeBus : IAsyncDisposable
{
    /// <summary>Delivers an event to the user's event stream, wherever that
    /// stream is connected. No-op when the user has no active stream.</summary>
    Task PublishUserEventAsync(string userId, ServerEvent evt);

    /// <summary>Delivers the same event to many users in one call. Implementations
    /// may batch the transport work; the default is a per-user loop.</summary>
    Task PublishUserEventsAsync(IReadOnlyList<string> userIds, ServerEvent evt) =>
        Task.WhenAll(userIds.Select(id => PublishUserEventAsync(id, evt)));

    /// <summary>Ends the user's event stream(s) — used when the user is
    /// removed (Leave / stale sweep) so the client recovers promptly via its
    /// self-heal. The Redis implementation is a no-op here: a removed user is
    /// detected there by the next heartbeat (NotFound) within one interval.</summary>
    Task CompleteUserAsync(string userId);

    /// <summary>Relays an audio chunk to every instance holding a
    /// participant of the call (the sender's own local writer is skipped by
    /// the delivery handler, which filters on <c>chunk.FromUserId</c>).</summary>
    Task PublishCallAudioAsync(string callId, AudioChunk chunk);

    /// <summary>Subscribes to a user's events. <see cref="UserSubscription.Completion"/>
    /// finishes when the transport tears down (handler failure = client gone)
    /// or the cancellation token fires.</summary>
    UserSubscription SubscribeUser(string userId, Func<ServerEvent, Task> handler, CancellationToken cancellationToken);

    /// <summary>Subscribes to a call's audio relay. Dispose to unsubscribe;
    /// implementations ref-count so several local participants can share one
    /// subscription.</summary>
    AudioSubscription SubscribeCallAudio(string callId, Func<AudioChunk, Task> handler, CancellationToken cancellationToken);
}

/// <summary>A user event subscription.</summary>
public interface UserSubscription : IAsyncDisposable
{
    /// <summary>Completes when the subscription is actually receiving from
    /// the transport (for Redis: the SUBSCRIBE round trip finished). Await
    /// before publishing if the publisher must not race the subscriber.</summary>
    Task Ready { get; }

    /// <summary>Completes when the subscription is torn down (client gone,
    /// token fired, or disposed).</summary>
    Task Completion { get; }
}

/// <summary>A call audio subscription.</summary>
public interface AudioSubscription : IAsyncDisposable
{
    /// <summary>Completes when the subscription is receiving from the
    /// transport (see <see cref="UserSubscription.Ready"/>).</summary>
    Task Ready { get; }

    Task Completion { get; }
}
