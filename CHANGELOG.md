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
