namespace Kuestenlogik.Surgewave.Core.Storage;

/// <summary>
/// The id of the topic the data in a topic's directory belongs to, kept in the directory as Kafka keeps it in
/// <c>partition.metadata</c>.
/// </summary>
internal static class TopicIdFile
{
    private const string FileName = "topic.id";

    /// <summary>The id kept for the topic's data; <see cref="Guid.Empty"/> where there is none.</summary>
    public static Guid Read(string dataDirectory, string topic)
    {
        var path = Path.Combine(dataDirectory, topic, FileName);
        return File.Exists(path) && Guid.TryParse(File.ReadAllText(path), out var id) ? id : Guid.Empty;
    }

    /// <summary>Keeps the id beside the topic's data, on the disk when this returns.</summary>
    public static void Write(string dataDirectory, string topic, Guid topicId)
    {
        if (Read(dataDirectory, topic) == topicId)
            return;

        var directory = Path.Combine(dataDirectory, topic);
        Directory.CreateDirectory(directory);
        var path = Path.Combine(directory, FileName);
        var written = path + ".tmp";
        using (var file = new FileStream(written, FileMode.Create, FileAccess.Write, FileShare.None))
        {
            file.Write(System.Text.Encoding.ASCII.GetBytes(topicId.ToString("D")));
            file.Flush(flushToDisk: true);
        }
        File.Move(written, path, overwrite: true);
    }
}
