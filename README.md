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
│   │   └── CallStateManager.cs       # In-memory call state
│   ├── Components/                   # Blazor server components
│   └── wwwroot/                      # Static assets (CSS, JS interop)
├── AudioGrpc.Client/         # Blazor WebAssembly frontend
│   ├── Services/
│   │   ├── GrpcSignalingService.cs   # gRPC-Web signaling client
│   │   ├── GrpcAudioStreamService.cs # gRPC audio streaming client
│   │   └── WebRTCService.cs          # Browser WebRTC JS interop
│   └── Pages/Home.razor              # Dual-mode call UI
└── AudioGrpc.Shared/         # Shared models + proto definitions
    └── Protos/
        ├── signaling.proto           # gRPC signaling contract
        └── audiostream.proto         # gRPC audio streaming contract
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

## Protocol Overview

### Signaling (`signaling.proto`)

```protobuf
service Signaling {
  rpc Join(JoinRequest) returns (JoinResponse);
  rpc Leave(LeaveRequest) returns (Empty);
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

- Blazor hosting follows the .NET 8+ "Blazor Web App" model: the server's `App.razor`
  is the root component (`MapRazorComponents`), the client `Program.cs` registers only
  services, and `App.razor` uses `<BasePath />`, `<ResourcePreloader />`, `<ImportMap />`
  and `@Assets[...]` for fingerprinted static assets.
- `app.MapStaticAssets()` (instead of `UseStaticFiles`) serves the `_framework` WASM
  bundle in every environment; `dotnet run` uses the Development environment from
  `launchSettings.json`.
- WASM assemblies are shipped as `.wasm` files by the .NET 11 SDK; no
  `blazor.boot.json`/`_framework/*.dll` routes exist anymore.
