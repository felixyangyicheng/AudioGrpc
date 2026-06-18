# Changelog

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
