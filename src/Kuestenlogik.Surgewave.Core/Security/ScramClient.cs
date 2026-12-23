using System.Globalization;
using System.Security.Cryptography;
using System.Text;

namespace Kuestenlogik.Surgewave.Core.Security;

/// <summary>The client's side of SCRAM (RFC 5802): it shows that it knows the password without sending it.</summary>
public sealed class ScramClient
{
    // What RFC 7677 asks for at least, and Kafka of its own credentials.
    private const int LeastIterations = 4096;

    private readonly HashAlgorithmName _hash;
    private readonly int _hashSize;
    private readonly string _password;
    private readonly string _nonce;
    private readonly string _clientFirstBare;
    private byte[]? _serverSignature;

    /// <summary>Begins to sign in.</summary>
    /// <param name="mechanism"><c>SCRAM-SHA-256</c> or <c>SCRAM-SHA-512</c>.</param>
    /// <param name="username">The user.</param>
    /// <param name="password">Its password.</param>
    /// <param name="nonce">What makes this exchange unlike any other; a random one if null.</param>
    public ScramClient(string mechanism, string username, string password, string? nonce = null)
    {
        (_hash, _hashSize) = mechanism switch
        {
            "SCRAM-SHA-256" => (HashAlgorithmName.SHA256, SHA256.HashSizeInBytes),
            "SCRAM-SHA-512" => (HashAlgorithmName.SHA512, SHA512.HashSizeInBytes),
            _ => throw new ArgumentOutOfRangeException(nameof(mechanism), mechanism, "Not a SCRAM mechanism"),
        };
        _password = password;
        _nonce = nonce ?? Convert.ToBase64String(RandomNumberGenerator.GetBytes(24));
        var name = username.Replace("=", "=3D", StringComparison.Ordinal).Replace(",", "=2C", StringComparison.Ordinal);
        _clientFirstBare = $"n={name},r={_nonce}";
    }

    /// <summary>The first message to the broker.</summary>
    public byte[] First() => Encoding.UTF8.GetBytes("n,," + _clientFirstBare);

    /// <summary>The second message to the broker, made of its answer to the first.</summary>
    /// <exception cref="CryptographicException">The answer is not one to go on with.</exception>
    public byte[] Final(ReadOnlySpan<byte> serverFirst)
    {
        var challenge = Encoding.UTF8.GetString(serverFirst);
        var fields = Fields(challenge);
        var nonce = fields.GetValueOrDefault('r', "");
        if (nonce.Length <= _nonce.Length || !nonce.StartsWith(_nonce, StringComparison.Ordinal))
            throw new CryptographicException("The broker answered with another nonce than it was sent");
        if (!int.TryParse(fields.GetValueOrDefault('i'), NumberStyles.None, CultureInfo.InvariantCulture, out var iterations) || iterations < LeastIterations)
            throw new CryptographicException($"The broker asks for fewer than {LeastIterations} SCRAM iterations");
        var salt = Convert.FromBase64String(fields.GetValueOrDefault('s', ""));

        var withoutProof = $"c=biws,r={nonce}";
        var authMessage = Encoding.UTF8.GetBytes($"{_clientFirstBare},{challenge},{withoutProof}");
        var salted = Rfc2898DeriveBytes.Pbkdf2(Encoding.UTF8.GetBytes(_password), salt, iterations, _hash, _hashSize);
        var clientKey = Hmac(salted, "Client Key"u8);
        var proof = Hmac(CryptographicOperations.HashData(_hash, clientKey), authMessage);
        for (var i = 0; i < proof.Length; i++)
            proof[i] ^= clientKey[i];
        _serverSignature = Hmac(Hmac(salted, "Server Key"u8), authMessage);
        return Encoding.UTF8.GetBytes($"{withoutProof},p={Convert.ToBase64String(proof)}");
    }

    /// <summary>Checks by its last answer that the broker knows the password too, rather than only having taken the client's word.</summary>
    /// <exception cref="CryptographicException">It does not.</exception>
    public void Verify(ReadOnlySpan<byte> serverFinal)
    {
        var signature = Fields(Encoding.UTF8.GetString(serverFinal)).GetValueOrDefault('v', "");
        if (_serverSignature is null || !CryptographicOperations.FixedTimeEquals(Convert.FromBase64String(signature), _serverSignature))
            throw new CryptographicException("The broker did not prove that it knows the password");
    }

    private byte[] Hmac(ReadOnlySpan<byte> key, ReadOnlySpan<byte> data) => CryptographicOperations.HmacData(_hash, key, data);

    private static Dictionary<char, string> Fields(string message)
    {
        var fields = new Dictionary<char, string>();
        foreach (var part in message.Split(','))
        {
            if (part.Length > 2 && part[1] == '=')
                fields.TryAdd(part[0], part[2..]);
        }
        return fields;
    }
}
