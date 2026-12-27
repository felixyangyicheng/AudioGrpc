# Changelog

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
