namespace Kuestenlogik.Surgewave.Broker.KeyValue;

/// <summary>A key-value bucket was to be created under a name that is taken (#300).</summary>
public sealed class KvBucketExistsException(string bucketName) : InvalidOperationException($"KV bucket '{bucketName}' already exists")
{
    /// <summary>The name asked for.</summary>
    public string BucketName { get; } = bucketName;
}
