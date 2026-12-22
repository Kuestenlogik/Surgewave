using Kuestenlogik.Surgewave.Clustering.Raft;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Clustering.Tests;

/// <summary>
/// The file operations under the metadata log, against real directories (#295). That the bytes are on the disk
/// afterwards is the operating system's word: no test here cuts the power.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public sealed class DurableFileTests : IDisposable
{
    // A name libc only finds if it is handed the path as UTF-8.
    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-durable-\u00e9-").FullName;

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    [Fact]
    public void ADirectoryIsFlushed()
    {
        File.WriteAllText(Path.Combine(_directory, "raft-log.bin"), "entries");

        DurableFile.SyncDirectory(_directory);
    }

    [Fact]
    public void ADirectoryThatDoesNotExistIsAnError()
    {
        Assert.SkipWhen(OperatingSystem.IsWindows(), "Windows has no flush for a directory, so nothing is opened.");
        var missing = Path.Combine(_directory, "missing");

        var error = Assert.Throws<IOException>(() => DurableFile.SyncDirectory(missing));

        // ENOENT, which is 2 on Linux and on macOS.
        Assert.Contains($"'{missing}'", error.Message, StringComparison.Ordinal);
        Assert.EndsWith("errno 2", error.Message, StringComparison.Ordinal);
    }

    [Fact]
    public void AFileTakesThePlaceOfAnother()
    {
        var (source, target) = (Path.Combine(_directory, "state.tmp"), Path.Combine(_directory, "raft-state.json"));
        File.WriteAllText(source, "after");
        File.WriteAllText(target, "before");

        DurableFile.Replace(source, target);

        Assert.Equal("after", File.ReadAllText(target));
        Assert.False(File.Exists(source));
    }
}
