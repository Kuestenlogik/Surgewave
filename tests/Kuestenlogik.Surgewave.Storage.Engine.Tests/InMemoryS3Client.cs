using System.Collections.Concurrent;
using System.Net;
using Amazon.Runtime;
using Amazon.S3;
using Amazon.S3.Model;

namespace Kuestenlogik.Surgewave.Storage.Engine.Tests;

/// <summary>A bucket in memory, for what the S3 storage engine asks of one.</summary>
internal sealed class InMemoryS3Client(ConcurrentDictionary<string, byte[]> objects)
    : AmazonS3Client(new BasicAWSCredentials("test", "test"), new AmazonS3Config { ServiceURL = "http://127.0.0.1:1" })
{
    private const int KeysPerPage = 2;

    /// <summary>Whether the bucket takes nothing at the moment.</summary>
    public bool Refuses { get; set; }

    public override async Task<PutObjectResponse> PutObjectAsync(PutObjectRequest request, CancellationToken cancellationToken = default)
    {
        if (Refuses)
            throw new AmazonS3Exception("Slow down") { StatusCode = HttpStatusCode.ServiceUnavailable };

        using var data = new MemoryStream();
        await request.InputStream.CopyToAsync(data, cancellationToken);
        objects[request.Key] = data.ToArray();
        return new PutObjectResponse();
    }

    public override Task<GetObjectResponse> GetObjectAsync(string bucketName, string key, CancellationToken cancellationToken = default)
        => objects.TryGetValue(key, out var data)
            ? Task.FromResult(new GetObjectResponse { ResponseStream = new MemoryStream(data) })
            : throw new AmazonS3Exception("Not found") { StatusCode = HttpStatusCode.NotFound };

    public override Task<DeleteObjectResponse> DeleteObjectAsync(string bucketName, string key, CancellationToken cancellationToken = default)
    {
        objects.TryRemove(key, out _);
        return Task.FromResult(new DeleteObjectResponse());
    }

    // In small pages, and with null for "none", as the SDK answers.
    public override Task<ListObjectsV2Response> ListObjectsV2Async(ListObjectsV2Request request, CancellationToken cancellationToken = default)
    {
        var entries = objects.Keys
            .Where(key => key.StartsWith(request.Prefix, StringComparison.Ordinal))
            .Select(key => request.Delimiter is { } delimiter && key.IndexOf(delimiter, request.Prefix.Length, StringComparison.Ordinal) is >= 0 and var at
                ? (Key: key[..(at + 1)], IsPrefix: true)
                : (Key: key, IsPrefix: false))
            .Distinct()
            .OrderBy(entry => entry.Key, StringComparer.Ordinal)
            .Where(entry => string.CompareOrdinal(entry.Key, request.ContinuationToken) > 0)
            .ToList();
        var page = entries.Take(KeysPerPage).ToList();
        var response = new ListObjectsV2Response
        {
            S3Objects = page.Where(entry => !entry.IsPrefix).Select(entry => new S3Object { Key = entry.Key, Size = objects[entry.Key].Length }).ToList(),
            CommonPrefixes = page.Where(entry => entry.IsPrefix).Select(entry => entry.Key).ToList(),
            IsTruncated = entries.Count > KeysPerPage,
            NextContinuationToken = entries.Count > KeysPerPage ? page[^1].Key : null,
        };
        if (response.S3Objects.Count == 0)
            response.S3Objects = null;
        if (response.CommonPrefixes.Count == 0)
            response.CommonPrefixes = null;
        return Task.FromResult(response);
    }
}
