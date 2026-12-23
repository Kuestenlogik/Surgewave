using System.Globalization;

namespace Kuestenlogik.Surgewave.Protocol.Kafka;

/// <summary>
/// The file of the SCRAM users that were added or changed while the broker ran, one per line:
/// <c>mechanism:name:salt:iterations:storedKey:serverKey</c>. The users of the configuration are not in it.
/// </summary>
public sealed class ScramCredentialFile
{
    private readonly string _path;
    private readonly Lock _gate = new();
    private readonly SortedDictionary<(string Mechanism, string User), ScramCredential> _entries;

    /// <summary>Reads the file, if it is there. A line that cannot be read is an error: the user would silently be gone.</summary>
    public ScramCredentialFile(string path)
    {
        _path = path;
        _entries = new(Comparer<(string Mechanism, string User)>.Create(static (a, b) =>
            string.CompareOrdinal(a.Mechanism, b.Mechanism) is not 0 and var order
                ? order
                : string.Compare(a.User, b.User, StringComparison.OrdinalIgnoreCase)));
        if (!File.Exists(path))
            return;

        var number = 0;
        foreach (var line in File.ReadLines(path))
        {
            number++;
            if (string.IsNullOrWhiteSpace(line) || line.StartsWith('#'))
                continue;
            var (mechanism, credential) = Read(line)
                ?? throw new InvalidDataException($"Line {number} of the SCRAM credentials in {path} cannot be read.");
            _entries[(mechanism, credential.Username)] = credential;
        }
    }

    /// <summary>Gives a store the users of its mechanism. One it has already is replaced: the file is the later word.</summary>
    public void LoadInto(ScramCredentialStore store, string mechanism)
    {
        lock (_gate)
        {
            foreach (var ((of, _), credential) in _entries)
            {
                if (of == mechanism)
                    store.AddCredential(credential);
            }
        }
    }

    /// <summary>Keeps a user. Throws, and keeps nothing, where the file cannot be written.</summary>
    public void Set(string mechanism, ScramCredential credential) =>
        Change(mechanism, credential.Username, credential);

    /// <summary>Drops a user. Throws, and drops nothing, where the file cannot be written.</summary>
    public void Remove(string mechanism, string username) => Change(mechanism, username, null);

    private void Change(string mechanism, string username, ScramCredential? credential)
    {
        lock (_gate)
        {
            var key = (mechanism, username);
            var before = _entries.GetValueOrDefault(key);
            if (credential is null && before is null)
                return;

            // A name that differs in its case alone is the same user, and the new spelling counts.
            _entries.Remove(key);
            if (credential is not null)
                _entries[key] = credential;
            try
            {
                Write();
            }
            catch
            {
                _entries.Remove(key);
                if (before is not null)
                    _entries[(mechanism, before.Username)] = before;
                throw;
            }
        }
    }

    // Next to the file and then over it, so that a crash leaves one or the other, and for the broker's own user alone.
    private void Write()
    {
        if (Path.GetDirectoryName(Path.GetFullPath(_path)) is { } directory)
            Directory.CreateDirectory(directory);

        var written = _path + ".tmp";
        File.Delete(written);
        var options = new FileStreamOptions { Mode = FileMode.CreateNew, Access = FileAccess.Write };
        if (!OperatingSystem.IsWindows())
            options.UnixCreateMode = UnixFileMode.UserRead | UnixFileMode.UserWrite;
        using (var file = new FileStream(written, options))
        {
            using (var writer = new StreamWriter(file, leaveOpen: true))
            {
                foreach (var ((mechanism, _), c) in _entries)
                {
                    writer.Write(string.Create(
                        CultureInfo.InvariantCulture,
                        $"{mechanism}:{Uri.EscapeDataString(c.Username)}:{Convert.ToBase64String(c.Salt)}:{c.Iterations}:{Convert.ToBase64String(c.StoredKey)}:{Convert.ToBase64String(c.ServerKey)}\n"));
                }
            }

            file.Flush(flushToDisk: true);
        }

        File.Move(written, _path, overwrite: true);
    }

    private static (string Mechanism, ScramCredential Credential)? Read(string line)
    {
        var parts = line.Split(':');
        if (parts.Length != 6 || !int.TryParse(parts[3], CultureInfo.InvariantCulture, out var iterations))
            return null;
        try
        {
            return (parts[0], new ScramCredential
            {
                Username = Uri.UnescapeDataString(parts[1]),
                Salt = Convert.FromBase64String(parts[2]),
                Iterations = iterations,
                StoredKey = Convert.FromBase64String(parts[4]),
                ServerKey = Convert.FromBase64String(parts[5]),
            });
        }
        catch (FormatException)
        {
            return null;
        }
    }
}
