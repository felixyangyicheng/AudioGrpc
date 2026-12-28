# Changelog

## [1.2.0] — 2026-12-27

### ✨ Added
- **Optional bearer-token auth** (`AudioGrpc:AuthToken`, empty = off) enforced by a
  global gRPC interceptor; the WASM client sends the token from its own
  `wwwroot/appsettings.json`. Verified end-to-end (match/mismatch/disabled).
- **gRPC health service** (`grpc.health.v1.Health` via `Grpc.AspNetCore.HealthChecks`)
  alongside the existing `GET /health` JSON endpoint.
- **Fixed-window rate limiting** on the gRPC services
  (`AudioGrpc:RateLimitPermitLimit` / `RateLimitWindowSeconds`, 429 on rejection);
  health endpoints stay unlimited for monitors.
- **Configurable CORS origins** (`AudioGrpc:CorsOrigins`; empty = any, dev default).
- **appsettings.json** for logging levels, Kestrel limits and the `AudioGrpc` section;
  explicit gRPC `MaxReceive/MaxSendMessageSize` (default 4 MB).
- **xunit test project** (`AudioGrpc.Tests`, 21 tests) covering `CallStateManager`:
  user lifecycle, TTL sweeps (fake `TimeProvider`, no sleeps), offer expiry, call
  records and the bounded DropOldest event channels. `CallStateManager` now takes a
  `TimeProvider` for testability.
- **Dockerfile** (multi-stage, non-root, `aspnet:11.0`) + `.dockerignore` +
  **GitHub Actions CI** (restore/build/test/publish + docker build on every push/PR).

### 🔧 Changed
- **Signaling UX/state**: the join screen lists *other* users only and de-duplicates
  state checks; `EventStream` now identifies the caller via `EventStreamRequest.user_id`
  instead of a server-side "current user" assumption.
- **Resilient client signaling**: exponential-backoff reconnect (1s→15s), automatic
  re-join when the server forgets the session, and an `OnAudioStreamReady` event.
- **Resource cleanup**: `async void` event handlers replaced with guarded tasks;
  services dispose independently; `DisposeAsync` paths are exception-safe.
- **CallStateManager hardening**: user TTL (5 min) with a periodic
  `CallStateMaintenanceService` sweep (swept clients self-heal via re-join),
  pending offers expire after 120 s, event channels bounded (256, DropOldest) with
  per-recipient broadcast error logging.
- **Audio relay**: static dictionary + global lock replaced by a singleton service
  with `ConcurrentDictionary` registries; chunks are forwarded by awaiting each
  writer (natural backpressure, failed participants dropped) instead of
  fire-and-forget tasks.
- **Remote audio playback fixed for both modes**: gRPC mode had no `playRemoteAudio`
  implementation at all — added MediaSource/SourceBuffer streaming playback with
  buffer trimming; WebRTC mode now attaches the remote stream to the audio element.
  Chunks go to JS interop as `byte[]` (no manual base64), receive loop no longer
  wrapped in `Task.Run`.
- **All JS interop calls guarded** (BL0016 warnings 11 → 0): WebRTC service,
  recorder start/stop, remote playback and SDP/ICE JSON parsing degrade gracefully.

### 🧹 Cleanup
- Removed comment-only `SignalModels.cs`; added the missing `favicon.png`
  (was a 404 on every page load); `Routes.razor` uses the template Router pattern
  (entry assembly + `AdditionalAssemblies`).

### 📝 Known issue / dev note
- After changing `wwwroot` assets, an incremental build may serve an empty
  `appsettings.json` to browsers (gzip endpoint registered without the `.gz`
  file) — rebuild with `--no-incremental`. Documented in the README.

### ⚡ Second pass — hardening, auth, telemetry, tests, multi-instance

Each item below landed as its own commit (A1 → F17, in order), gated on a
green build and the full test suite.

**Protocol & resilience**
- **Heartbeat RPC** (`Heartbeat(user_id) → Empty`): the client pings every
  60 s; `NotFound` (session swept or server restarted) triggers an immediate
  guarded re-join, so dead sessions recover within one interval instead of
  waiting for the event stream to notice.
- **Audio supervisor**: `GrpcAudioStreamService` reconnects with exponential
  backoff (1 s → 15 s), registers with an empty probe chunk, and survives
  server restarts mid-call; the server skips empty probes and finished calls
  no longer keep streaming until the page is left.
- **Configurable ICE servers** (`AudioGrpc.Client/wwwroot/appsettings.json`
  `IceServers: [{urls, username, credential}]`, STUN/TURN) and browser voice
  constraints (echo cancellation, noise suppression, auto gain) on both the
  getUserMedia and MediaRecorder capture paths.
- **Join input validation** (server): trimmed, 1–32 chars, no control
  characters → `InvalidArgument`; the client enforces `maxlength=32` and
  surfaces the error.

**Auth & security**
- **JWT session auth** (`AudioGrpc:Jwt:SigningKey`): `POST /auth/token` issues
  expiring HS256 session tokens; the WASM client discovers the endpoint
  automatically, keeps the authorization header fresh (half-lifetime refresh)
  and needs no configuration. Takes priority over the shared bearer token;
  health endpoints stay open. Hand-rolled constant-time-validation codec +
  unit tests.
- **CORS scoped down** (methods/headers/exposed-headers instead of AllowAny\*),
  **rate limiting partitioned per remote IP**, and **security response
  headers** (nosniff, X-Frame-Options DENY, Referrer-Policy, CSP with
  `wasm-unsafe-eval` + `blob:` media for Blazor WASM and MSE playback).
- **Dependabot** (nuget/github-actions/docker, weekly, grouped) + a CI step
  failing on vulnerable packages (`dotnet list package --vulnerable`).

**Observability & deployment**
- **OpenTelemetry (opt-in)**: set `OpenTelemetry:Endpoint` to export request
  traces (ASP.NET Core + HttpClient) and metrics (ASP.NET Core + runtime)
  over OTLP (http/protobuf or grpc); empty = no telemetry dependencies.
- **Central package management** (`Directory.Packages.props`, CPM) +
  `Directory.Build.props` (version/product) + `.editorconfig`.
- **CI coverage** (coverlet.collector + artifact upload) and a
  **release workflow**: `v*` tags build the image, push to GHCR and attach it
  to a GitHub Release.

**Frontend**
- **Static prerender of the join screen** (`prerender: true`): the join form
  is in the initial HTML (visible before WASM loads) and hydrates into the
  interactive circuit; the server registers constructible copies of the
  client services for the prerender pass.
- **WASM AOT** (`RunAOTCompilation`): client IL compiles to native browser
  code; verified end-to-end with zero IL2xxx/IL3xxx warnings.
- **Capture/playback quality**: MediaRecorder at 32 kbps with voice
  constraints; MSE playback starts after a jitter cushion (≥2 fragments or
  500 ms) to avoid stutter on slow connections.

**Tests & architecture**
- **Integration tests** (10): the real server pipeline via
  `WebApplicationFactory` + gRPC-Web — join/user list, full call lifecycle
  with server-state assertions, signal relay, heartbeat, validation and both
  auth modes. `EventStream` now pushes the current user list on registration
  (deterministic handshake; also fixes stale lists after network blips).
- **Program.cs split** into `AddAudioGrpcServices` / `UseAudioGrpcPipeline`
  extension methods (231 → ~25 lines), behaviour verified identical.
- **Multi-instance support via Redis** (`AudioGrpc:Redis`): `ICallStateStore`
  + `IRealtimeBus` abstractions with in-memory and Redis implementations —
  shared users/offers/calls (ZSET + hashes, idempotent sweeps, real TTLs),
  per-user event fan-out and per-call audio relay over pub/sub, so any number
  of instances behind any load balancer serves any number of clients with no
  sticky sessions. `docker-compose.yml` included; Redis tests (7) skip
  without Redis and run in CI via a `redis:7` service container.
- Test suite grew 21 → **48** (41 local + 7 Redis), all passing; a real-Redis
  run verified cross-instance store and bus delivery. Two bugs found and fixed
  along the way: `JwtSession.Validate` threw `FormatException` on
  non-canonical base64url (server answered `Unknown` instead of
  `Unauthenticated`), and the in-memory bus dropped events buffered during a
  reconnect when the old channel had been completed.

## [1.1.0] — 2026-12-27

### ⬆️ Upgraded to .NET 11 GA
- `global.json` pinned to SDK `11.0.100` (`rollForward: latestFeature`, no prerelease).
- Blazor packages `11.0.0-preview.5` → **11.0.1** (GA); gRPC packages `2.70.0` → **2.85.0**;
  `Grpc.Tools` `2.72.0` → **2.86.0**; `Google.Protobuf` `3.30.2` → **3.37.1**.
  Resolves the known-vulnerability warnings (NU1903) on the preview WebAssembly.Server package.

### 🐛 Fixed
- **Client gRPC channel crash**: `GrpcChannelOptions` had both `HttpClient` and `HttpHandler`
  set ("Only one HTTP caller can be specified"), so every generated gRPC client factory threw
  and the WASM Home component never rendered. Now one shared channel is built from a single
  `GrpcWebHandler`-backed `HttpClient`.
- **Root route 500**: `MapGet("/")` collided with the `MapRazorComponents` root endpoint
  (`AmbiguousMatchException`). Replaced by `GET /health` (JSON status + user count).
- **Server-side prerender crash**: `Home.razor` injects client-only services; with
  `AddInteractiveWebAssemblyRenderMode()` the page was statically rendered on the server and
  threw `InvalidOperationException`. Home now uses
  `@rendermode @(new InteractiveWebAssemblyRenderMode(prerender: false))`.
- **Static web assets not served**: replaced `UseStaticFiles()` with `MapStaticAssets()` and
  added `Properties/launchSettings.json` (Development) so `_framework/*` assets, the WASM
  bundle and `dotnet run` work in every environment.
- **Client startup cleanup**: removed the legacy `RootComponents.Add<App>("#app")` (the
  server's `App.razor` is the root component in a hosted Blazor Web App) and aligned
  `App.razor` with the .NET 11 template (`<BasePath />`, `<ResourcePreloader />`,
  `<ImportMap />`, `@Assets[...]` fingerprinted references).

### ✅ Verified
- `dotnet build` — 0 errors; solution runs via `dotnet run --project AudioGrpc.Server`.
- Headless Edge (CDP) end-to-end: WASM boots, user joins via gRPC-Web
  (`POST /audiogrpc.signaling.Signaling/Join`), server reports the user, a second client
  sees the first user in its list (`EventStream` server-push works).

## [1.0.0] — 2025-06-18

### ✨ Added
- Initial release of **AudioGrpc** — a dual-mode audio calling app
- **gRPC signaling service** with user presence, call lifecycle, and SDP/ICE relay
- **Dual-mode audio**: WebRTC peer-to-peer OR gRPC bidirectional streaming
- **Blazor WebAssembly** frontend with mode selector at call time
- **gRPC-Web** client for browser-to-server communication
- **WebRTC JS interop** for browser peer-to-peer audio
- **MediaRecorder integration** for gRPC audio mode capture
- **Server-side audio relay** via gRPC bidirectional streaming
- In-memory call state management (`CallStateManager`)
- Server-push events via gRPC server-streaming (`EventStream`)
- Responsive dark-theme UI with CSS variables
- .NET 11 Preview 5 support (`net11.0`)

### 🏗️ Project Structure
- `AudioGrpc.Server/` — ASP.NET Core gRPC + Blazor host
- `AudioGrpc.Client/` — Blazor WebAssembly frontend
- `AudioGrpc.Shared/` — Proto definitions + shared models
