# 🎧 AudioGrpc

**AudioGrpc** — a dual-mode audio calling app built with **.NET 11 (GA)**, **gRPC**, and **Blazor WebAssembly**.

Users can choose between two audio transport modes when making a call:

| Mode | Signaling | Audio Transport |
|------|-----------|----------------|
| 📞 **WebRTC** | gRPC | Browser WebRTC peer-to-peer |
| 🎙️ **gRPC Audio** | gRPC | gRPC bidirectional streaming (server-relayed) |

---

## Architecture

```
AudioGrpc/
├── AudioGrpc.Server/         # ASP.NET Core gRPC server + Blazor host
│   ├── Services/
│   │   ├── SignalingServiceImpl.cs   # gRPC signaling service
│   │   ├── AudioStreamServiceImpl.cs # gRPC audio relay service
│   │   ├── CallStateManager.cs       # In-memory call state (TTL-aware)
│   │   ├── CallStateMaintenanceService.cs # Periodic stale-user sweep
│   │   └── AuthTokenInterceptor.cs   # Optional bearer-token auth
│   ├── Components/                   # Blazor server components
│   └── wwwroot/                      # Static assets (CSS, JS interop)
├── AudioGrpc.Client/         # Blazor WebAssembly frontend
│   ├── Services/
│   │   ├── GrpcSignalingService.cs   # gRPC-Web signaling client
│   │   ├── GrpcAudioStreamService.cs # gRPC audio streaming client
│   │   └── WebRTCService.cs          # Browser WebRTC JS interop
│   └── Pages/Home.razor              # Dual-mode call UI
├── AudioGrpc.Shared/         # Shared models + proto definitions
│   └── Protos/
│       ├── signaling.proto           # gRPC signaling contract
│       └── audiostream.proto         # gRPC audio streaming contract
└── AudioGrpc.Tests/          # xunit tests (CallStateManager TTL/channel logic)
```

## Prerequisites

- [.NET 11 SDK](https://dotnet.microsoft.com/download/dotnet/11.0) (`11.0.100` or later; pinned in `global.json` with `rollForward: latestFeature`)
- A modern browser (Chrome, Edge, Firefox) with WebRTC support

## Quick Start

```bash
# Clone & restore
git clone <repo-url>
cd AudioGrpc

# Build
dotnet build

# Run (starts the gRPC server + Blazor frontend)
dotnet run --project AudioGrpc.Server
```

Then open the URL shown in the terminal (`http://localhost:5199` by default, see
`AudioGrpc.Server/Properties/launchSettings.json`). A lightweight health endpoint is
available at `GET /health`.

## Usage

1. **Enter your username** and click **Join**
2. You'll see a list of **Online Users**
3. Choose your call mode next to a user:
   - **📞 WebRTC** — gRPC signaling + WebRTC peer-to-peer audio
   - **🎙️ gRPC Audio** — gRPC signaling + server-relayed audio streaming
4. The recipient sees an incoming call notification with **Accept / Decline**
5. Enjoy the call! 🎉

## Configuration

Server settings live in `AudioGrpc.Server/appsettings.json` and can be overridden
with environment variables (`AudioGrpc:Key` → `AudioGrpc__Key` in Docker/K8s):

| Key | Default | Description |
|-----|---------|-------------|
| `AudioGrpc:AuthToken` | `""` (off) | Shared bearer token required on every gRPC call. The health service stays open for monitors. |
| `AudioGrpc:Jwt:SigningKey` | `""` (off) | **Per-session JWT auth (takes priority over AuthToken).** When set, every gRPC call must carry an expiring session token from `POST /auth/token`; browsers fetch and auto-refresh it with no client configuration. Rotating the key invalidates all sessions. |
| `AudioGrpc:Jwt:LifetimeHours` | `8` | Session token lifetime in JWT mode. |
| `AudioGrpc:CorsOrigins` | `""` (any) | Comma-separated allowed origins for the browser client. |
| `AudioGrpc:MaxMessageSizeBytes` | `4194304` | gRPC request/response size cap (audio chunks are ~100 ms of Opus). |
| `AudioGrpc:RateLimitPermitLimit` | `500` | Fixed-window rate limit permits. |
| `AudioGrpc:RateLimitWindowSeconds` | `10` | Rate-limit window length. |
| `AudioGrpc:Redis` | `""` (in-memory) | Redis connection (`host:port` or full connection string). When set, call state (users/offers/calls) is shared and events + audio are relayed through Redis pub/sub, enabling **multiple server instances**. Empty = single-instance in-memory mode. |

When `AuthToken` is set, the WASM client must send the same token: set
`AudioGrpc:AuthToken` in `AudioGrpc.Client/wwwroot/appsettings.json` (rebuild the
client afterwards). An empty value on both sides keeps the original no-auth behavior.
In JWT mode the client needs no configuration — it discovers `POST /auth/token`
automatically and keeps the authorization header fresh.

The same client file configures WebRTC ICE servers (`AudioGrpc:IceServers` — an
array of `{ urls, username, credential }` objects; STUN and/or TURN). An empty
array uses the default public STUN servers in `webrtcInterop.js`. Add a TURN
server for users behind symmetric NATs:

```json
{
  "AudioGrpc": {
    "IceServers": [
      { "urls": ["stun:stun.l.google.com:19302"] },
      { "urls": ["turn:turn.example.com:3478"], "username": "user", "credential": "pass" }
    ]
  }
}
```

## Health & Monitoring

- `GET /health` — JSON status + online user count, for plain HTTP probes.
- `grpc.health.v1.Health` — standard gRPC health service
  (`Grpc.AspNetCore.HealthChecks`), for gRPC-aware load balancers and monitors.
- **OpenTelemetry** (opt-in) — set `OpenTelemetry:Endpoint` to an OTLP collector
  (e.g. `http://localhost:4318`; add `OpenTelemetry:Protocol=grpc` for port 4317)
  to export request traces (ASP.NET Core + HttpClient) and metrics (ASP.NET Core +
  runtime: GC, threads, handle counts). `OpenTelemetry:ServiceName` overrides the
  reported service name (default `audiogrpc-server`). Empty endpoint = no telemetry.

## Deployment

```bash
docker build -t audiogrpc .
docker run -d -p 8080:8080 \
  -e AudioGrpc__AuthToken=change-me \
  -e AudioGrpc__CorsOrigins=https://calls.example.com \
  audiogrpc
```

The image runs as a non-root user and listens on `$ASPNETCORE_URLS` (8080).
CI (`.github/workflows/ci.yml`) builds, tests and publishes on every push/PR.

## Scaling Notes

### Single instance (default)

All call state (users, offers, calls) and the audio relay registry live
**in-memory, per instance**. A single container handles the demo load fine.

### Multiple instances (Redis)

Set `AudioGrpc:Redis` to a Redis connection and every instance shares state
and relays through Redis pub/sub:

- **Users / offers / calls** live in Redis (ZSET + hashes with TTLs), so a
  client connected to instance A sees users and calls created on instance B.
- **Server-push events** (user lists, incoming calls, signals, call results)
  are published per user; every instance holding that user's `EventStream`
  delivers them.
- **Audio** is published per call; every instance holding a participant of
  the call writes the chunks to its local streams. Participants on different
  instances hear each other.

No sticky sessions are required — put any load balancer in front. The local
stack:

```bash
docker compose up --build                    # Redis + one server
docker compose up --build --scale audiogrpc=2  # two server instances
```

Caveats: cross-instance audio adds one Redis pub/sub hop of latency (fine
for LAN/demo deployments); Redis pub/sub is at-most-once (a dropped chunk is
lost — audio is loss-tolerant); Redis is a single point of failure for state
(the app keeps running and reconnecting while Redis is unreachable, but new
joins/calls fail until it returns).

Other future options: static Server-Side Rendering for the join screen (smaller
WASM payload), and per-user authorization instead of the shared bearer token.

## Testing

```bash
dotnet test
```

`AudioGrpc.Tests` has three layers:

- **Unit tests** — the call-state facade and the in-memory realtime bus with a
  fake `TimeProvider` (no sleeps): user lifecycle, stale-user sweeps at the TTL
  boundary, offer expiry, call records, bounded DropOldest event delivery,
  subscription teardown, and the JWT session codec.
- **Integration tests** — the real server pipeline via `WebApplicationFactory`
  with gRPC-Web: join/user list, the full call lifecycle (ring → answer →
  result → end → cleanup), signal relay, heartbeat, username validation and
  both auth modes.
- **Redis tests** — the multi-instance path (shared store + cross-instance
  event/audio delivery). They skip when no Redis answers at `localhost:6379`;
  CI runs a `redis:7` service container, so they execute there. For a local
  run: `docker compose up -d redis` (or any Redis on 6379).

## Protocol Overview

### Signaling (`signaling.proto`)

```protobuf
service Signaling {
  rpc Join(JoinRequest) returns (JoinResponse);
  rpc Leave(LeaveRequest) returns (Empty);
  rpc Heartbeat(HeartbeatRequest) returns (Empty);
  rpc CallUser(CallRequest) returns (CallResponse);
  rpc AnswerCall(AnswerCallRequest) returns (Empty);
  rpc DeclineCall(AnswerCallRequest) returns (Empty);
  rpc SendSignal(SignalRequest) returns (Empty);
  rpc EndCall(EndCallRequest) returns (Empty);
  rpc EventStream(EventStreamRequest) returns (stream ServerEvent);
}
```

### Audio Streaming (`audiostream.proto`)

```protobuf
service AudioStream {
  rpc StreamAudio(stream AudioChunk) returns (stream AudioChunk);
}
```

## Tech Stack

- **.NET 11 (GA)** — target framework `net11.0`, SDK pinned via `global.json`
- **ASP.NET Core gRPC** — server-side gRPC services
- **gRPC-Web** — browser-to-server gRPC via `Grpc.Net.Client.Web`
- **Blazor WebAssembly** — interactive SPA frontend
- **WebRTC API** — browser peer-to-peer audio (via JS interop)
- **MediaRecorder API** — browser audio capture (for gRPC audio mode)

## .NET 11 Upgrade Notes

- **WASM AOT is enabled** (`RunAOTCompilation` in the client project): the client
  IL is compiled to native browser code — no interpreter, no IL2xxx/IL3xxx
  reflection warnings on this codebase, verified end-to-end. Set it to `false`
  to fall back to interpreter mode (faster incremental builds). The static-asset
  pipeline emits `.gz` variants only; `.br` would need a custom compression step.

- Blazor hosting follows the .NET 8+ "Blazor Web App" model: the server's `App.razor`
  is the root component (`MapRazorComponents`), the client `Program.cs` registers only
  services, and `App.razor` uses `<BasePath />`, `<ResourcePreloader />`, `<ImportMap />`
  and `@Assets[...]` for fingerprinted static assets.
- `app.MapStaticAssets()` (instead of `UseStaticFiles`) serves the `_framework` WASM
  bundle in every environment; `dotnet run` uses the Development environment from
  `launchSettings.json`.
- WASM assemblies are shipped as `.wasm` files by the .NET 11 SDK; no
  `blazor.boot.json`/`_framework/*.dll` routes exist anymore.
- After adding or changing files under a `wwwroot`, rebuild cleanly
  (`dotnet build --no-incremental`) if the browser suddenly receives an empty
  `appsettings.json`: the incremental build can register a gzip endpoint for a
  new asset without emitting the `.gz` file, and browsers (which always send
  `Accept-Encoding`) then get an empty body.
