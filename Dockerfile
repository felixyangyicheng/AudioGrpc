# ── Build stage ──────────────────────────────────────────────
FROM mcr.microsoft.com/dotnet/sdk:11.0 AS build
WORKDIR /src

# Copy project files first so the restore layer is cached until a
# .csproj actually changes.
COPY AudioGrpc.slnx ./
COPY AudioGrpc.Shared/AudioGrpc.Shared.csproj AudioGrpc.Shared/
COPY AudioGrpc.Client/AudioGrpc.Client.csproj AudioGrpc.Client/
COPY AudioGrpc.Server/AudioGrpc.Server.csproj AudioGrpc.Server/
COPY AudioGrpc.Tests/AudioGrpc.Tests.csproj AudioGrpc.Tests/
RUN dotnet restore

# Copy the rest and publish the server (Web host + gRPC + Blazor).
COPY . .
RUN dotnet publish AudioGrpc.Server/AudioGrpc.Server.csproj \
    -c Release -o /app/publish

# ── Runtime stage ────────────────────────────────────────────
FROM mcr.microsoft.com/dotnet/aspnet:11.0 AS runtime
WORKDIR /app
COPY --from=build /app/publish .

# Run as the non-root 'app' user provided by the official images.
USER $APP_UID

# The app listens on ASPNETCORE_URLS (8080 in the official images);
# gRPC, gRPC-Web and the Blazor host share this port.
ENV ASPNETCORE_URLS=http://+:8080
EXPOSE 8080

# Configuration via environment variables, e.g.:
#   AudioGrpc__AuthToken, AudioGrpc__CorsOrigins, AudioGrpc__Redis,
#   AudioGrpc__MaxMessageSizeBytes, Logging__LogLevel__Default
ENTRYPOINT ["dotnet", "AudioGrpc.Server.dll"]
