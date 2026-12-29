using AudioGrpc.Server.Services;
using Xunit;

namespace AudioGrpc.Tests;

public class JwtSessionTests
{
    private const string Key = "test-signing-key-0123456789abcdef";
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);

    [Fact]
    public void IssueThenValidate_RoundTrips()
    {
        var (token, expiresAt) = JwtSession.Issue(Key, Now, TimeSpan.FromHours(8));

        Assert.Equal(Now.AddHours(8), expiresAt);
        Assert.True(JwtSession.Validate($"Bearer {token}", Key, Now.AddMinutes(1), out var reason));
        Assert.Equal(string.Empty, reason);
    }

    [Fact]
    public void Validate_WrongKey_Rejected()
    {
        var (token, _) = JwtSession.Issue(Key, Now, TimeSpan.FromHours(8));

        Assert.False(JwtSession.Validate($"Bearer {token}", "a-completely-different-key", Now, out _));
    }

    [Fact]
    public void Validate_Expired_Rejected()
    {
        var (token, _) = JwtSession.Issue(Key, Now, TimeSpan.FromHours(1));

        Assert.False(JwtSession.Validate($"Bearer {token}", Key, Now.AddHours(2), out var reason));
        Assert.Contains("expired", reason, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Validate_WithinClockSkewLeeway_StillValid()
    {
        var (token, _) = JwtSession.Issue(Key, Now, TimeSpan.FromHours(1));

        // 30 s past exp is inside the default 60 s leeway → still accepted.
        Assert.True(JwtSession.Validate($"Bearer {token}", Key, Now.AddHours(1).AddSeconds(30), out _));
        // 90 s past exp is beyond the leeway → expired.
        Assert.False(JwtSession.Validate($"Bearer {token}", Key, Now.AddHours(1).AddSeconds(90), out _));
    }

    [Fact]
    public void Validate_ZeroLeeway_ExpiresExactlyAtExp()
    {
        var (token, _) = JwtSession.Issue(Key, Now, TimeSpan.FromHours(1));

        // One second before exp → valid even with zero leeway.
        Assert.True(JwtSession.Validate($"Bearer {token}", Key, Now.AddHours(1).AddSeconds(-1), out _, TimeSpan.Zero));
        // Exactly at exp with zero leeway → expired (exp <= now).
        Assert.False(JwtSession.Validate($"Bearer {token}", Key, Now.AddHours(1), out _, TimeSpan.Zero));
    }

    [Fact]
    public void Validate_TamperedPayload_Rejected()
    {
        var (token, _) = JwtSession.Issue(Key, Now, TimeSpan.FromHours(8));
        var parts = token.Split('.');
        Assert.Equal(3, parts.Length);

        // Flip the last character of the payload segment.
        var tamperedPayload = parts[1][..^1] + (parts[1][^1] == 'A' ? 'B' : 'A');
        var tampered = $"{parts[0]}.{tamperedPayload}.{parts[2]}";

        Assert.False(JwtSession.Validate($"Bearer {tampered}", Key, Now, out var reason));
        Assert.Contains("signature", reason, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Validate_MissingBearerPrefix_Rejected()
    {
        var (token, _) = JwtSession.Issue(Key, Now, TimeSpan.FromHours(8));

        Assert.False(JwtSession.Validate(token, Key, Now, out var reason));
        Assert.Contains("bearer", reason, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Validate_MalformedToken_Rejected()
    {
        Assert.False(JwtSession.Validate("Bearer only.two", Key, Now, out _));
        Assert.False(JwtSession.Validate("Bearer .", Key, Now, out _));
    }

    [Fact]
    public void Issue_DistinctSessionsGetDistinctTokens()
    {
        var (t1, _) = JwtSession.Issue(Key, Now, TimeSpan.FromHours(8));
        var (t2, _) = JwtSession.Issue(Key, Now, TimeSpan.FromHours(8));

        Assert.NotEqual(t1, t2); // fresh sub (session id) each time
    }

    [Fact]
    public void Validate_GarbageTokenSegments_RejectedWithoutThrowing()
    {
        // Non-canonical base64url ("ghi=" is rejected by
        // Convert.FromBase64String) must surface as false, not an exception.
        Assert.False(JwtSession.Validate("Bearer abc.def.ghi", Key, Now, out var reason));
        Assert.Equal("Malformed token.", reason);
    }
}