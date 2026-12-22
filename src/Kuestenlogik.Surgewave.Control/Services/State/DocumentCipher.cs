using System.Diagnostics.CodeAnalysis;
using System.Security.Cryptography;
using System.Text;

namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>
/// Encrypts the documents of the shared state with AES-256-GCM. The key of the document is part of what is proven, so
/// that one cannot be passed off as another. A deletion is an encrypted empty document.
/// </summary>
internal sealed class DocumentCipher(string secret)
{
    private const byte Version = 1;
    private const int NonceBytes = 12;
    private const int TagBytes = 16;
    private const int HeaderBytes = 1 + NonceBytes + TagBytes;

    private readonly byte[] _key = HKDF.DeriveKey(
        HashAlgorithmName.SHA256, Encoding.UTF8.GetBytes(secret), 32, info: "surgewave-control-state"u8.ToArray());

    public byte[] Seal(string key, string? json)
    {
        var text = Encoding.UTF8.GetBytes(json ?? "");
        var value = new byte[HeaderBytes + text.Length];
        value[0] = Version;
        var nonce = value.AsSpan(1, NonceBytes);
        RandomNumberGenerator.Fill(nonce);
        using var aes = Aes();
        aes.Encrypt(nonce, text, value.AsSpan(HeaderBytes), value.AsSpan(1 + NonceBytes, TagBytes), Encoding.UTF8.GetBytes(key));
        return value;
    }

    /// <summary>False if the value was not sealed for this key with this secret.</summary>
    public bool TryOpen(string key, ReadOnlySpan<byte> value, [NotNullWhen(true)] out string? json)
    {
        json = null;
        if (value.Length < HeaderBytes || value[0] != Version)
            return false;

        var text = new byte[value.Length - HeaderBytes];
        using var aes = Aes();
        try
        {
            aes.Decrypt(
                value.Slice(1, NonceBytes), value[HeaderBytes..], value.Slice(1 + NonceBytes, TagBytes), text, Encoding.UTF8.GetBytes(key));
        }
        catch (AuthenticationTagMismatchException)
        {
            return false;
        }
        json = Encoding.UTF8.GetString(text);
        return true;
    }

    // One for each call: an instance is not for several threads, and a change is written while others are read.
    private AesGcm Aes() => new(_key, TagBytes);
}
