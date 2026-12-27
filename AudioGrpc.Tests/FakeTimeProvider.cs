namespace AudioGrpc.Tests;

/// <summary>
/// Deterministic <see cref="TimeProvider"/> for tests: time only moves when
/// <see cref="Advance"/> is called, so TTL behaviour is testable without
/// sleeping.
/// </summary>
public class FakeTimeProvider : TimeProvider
{
    private DateTimeOffset _now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    public override DateTimeOffset GetUtcNow() => _now;

    public override long GetTimestamp() => _now.UtcTicks;

    public void Advance(TimeSpan delta) => _now = _now.Add(delta);
}