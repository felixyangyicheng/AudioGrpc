using System.Security.Cryptography;
using System.Text;
using System.Text.Json;

namespace AudioGrpc.Server.Services;

/// <summary>
/// Minimal HS256 session-token issuance and validation — no external JWT
/// dependency. The app has no end-user login, so "per-user" here means per
/// browser session: each session gets an opaque, expiring token issued by
/// <c>POST /auth/token</c>. Tokens carry <c>sub</c> (session id), <c>iss</c>
/// and <c>exp</c>; rotation of the signing key invalidates all sessions.
/// </summary>
public static class JwtSession
{
    public const string Issuer = "audiogrpc";

    /// <summary>
    /// Default tolerance applied to the <c>exp</c> check so small clock skew
    /// between server instances (or between a server and a client that minted
    /// the token) does not cause spurious rejections. Override per deployment
    /// with <c>AudioGrpc:Jwt:ClockSkewLeewaySeconds</c>.
    /// </summary>
    public static readonly TimeSpan DefaultClockSkewLeeway = TimeSpan.FromSeconds(60);

    /// <summary>Issues a session token and returns it with its expiry.</summary>
    public static (string Token, DateTimeOffset ExpiresAtUtc) Issue(
        string signingKey, DateTimeOffset nowUtc, TimeSpan lifetime)
    {
        var header = Base64UrlEncode("""{"alg":"HS256","typ":"JWT"}""");
        var payload = Base64UrlEncode(JsonSerializer.Serialize(new
        {
            sub = Guid.NewGuid().ToString("N"),
            iss = Issuer,
            iat = nowUtc.ToUnixTimeSeconds(),
            exp = nowUtc.Add(lifetime).ToUnixTimeSeconds()
        }));

        var signingInput = $"{header}.{payload}";
        var signature = Base64UrlEncode(Hmac(signingKey, signingInput));
        return ($"{signingInput}.{signature}", nowUtc.Add(lifetime));
    }

    /// <summary>
    /// Validates a <c>Bearer &lt;jwt&gt;</c> header value against the signing
    /// key: signature, issuer and expiry. <paramref name="reason"/> explains
    /// the first failure when the result is false. <paramref name="clockSkewLeeway"/>
    /// is added to the token's <c>exp</c> before the expiry comparison so that
    /// minor clock skew does not reject an otherwise-valid token; it defaults
    /// to <see cref="DefaultClockSkewLeeway"/>.
    /// </summary>
    public static bool Validate(
        string authorizationHeader, string signingKey, DateTimeOffset nowUtc, out string reason,
        TimeSpan? clockSkewLeeway = null)
    {
        reason = string.Empty;
        var leeway = clockSkewLeeway ?? DefaultClockSkewLeeway;

        const string prefix = "Bearer ";
        if (!authorizationHeader.StartsWith(prefix, StringComparison.Ordinal))
        {
            reason = "Missing bearer prefix.";
            return false;
        }

        var parts = authorizationHeader[prefix.Length..].Split('.');
        if (parts.Length != 3)
        {
            reason = "Malformed token.";
            return false;
        }

        // Any base64url decode failure (including non-canonical padding that
        // Convert.FromBase64String rejects) means an invalid token, not a 500.
        byte[] signatureBytes;
        byte[] expectedBytes;
        try
        {
            signatureBytes = Convert.FromBase64String(Base64UrlDecode(parts[2]));
            expectedBytes = Convert.FromBase64String(Base64UrlDecode(
                Base64UrlEncode(Hmac(signingKey, $"{parts[0]}.{parts[1]}"))));
        }
        catch (FormatException)
        {
            reason = "Malformed token.";
            return false;
        }

        if (!CryptographicOperations.FixedTimeEquals(signatureBytes, expectedBytes))
        {
            reason = "Bad signature.";
            return false;
        }

        try
        {
            using var doc = JsonDocument.Parse(
                Encoding.UTF8.GetString(Convert.FromBase64String(Base64UrlDecode(parts[1]))));

            if (!doc.RootElement.TryGetProperty("exp", out var exp) ||
                !doc.RootElement.TryGetProperty("iss", out var iss) ||
                iss.GetString() != Issuer)
            {
                reason = "Missing or unexpected claims.";
                return false;
            }

            if (DateTimeOffset.FromUnixTimeSeconds(exp.GetInt64()) + leeway <= nowUtc)
            {
                reason = "Token expired.";
                return false;
            }

            return true;
        }
        catch (Exception ex)
        {
            reason = $"Unparseable token: {ex.Message}";
            return false;
        }
    }

    private static byte[] Hmac(string key, string data)
    {
        using var hmac = new HMACSHA256(Encoding.UTF8.GetBytes(key));
        return hmac.ComputeHash(Encoding.UTF8.GetBytes(data));
    }

    private static string Base64UrlEncode(string value) =>
        Base64UrlEncode(Encoding.UTF8.GetBytes(value));

    private static string Base64UrlEncode(byte[] bytes) =>
        Convert.ToBase64String(bytes).TrimEnd('=').Replace('+', '-').Replace('/', '_');

    private static string Base64UrlDecode(string value)
    {
        var padded = value.Replace('-', '+').Replace('_', '/');
        padded += new string('=', (4 - padded.Length % 4) % 4);
        return padded;
    }
}
