using System.Net;
using System.Net.Http.Json;
using System.Text.Json.Serialization;
using Kuestenlogik.Surgewave.Client.Native.Operations.Schema;

namespace Kuestenlogik.Surgewave.Schema.Registry.Client;

/// <summary>
/// A schema registry over its REST API: Surgewave's own, or any that speaks Confluent's.
/// </summary>
/// <remarks>
/// <para>
/// The serializers take it as they take the native client's operations, and it says besides what there is: the subjects,
/// and the schema of a topic (#62).
/// </para>
/// <para>
/// A schema that is asked for by its id is kept: an id never stands for another schema.
/// </para>
/// </remarks>
public sealed class SchemaRegistryClient : ISchemaRegistryOperations, IDisposable
{
    private readonly HttpClient _http;
    private readonly bool _disposeHttp;
    private readonly System.Collections.Concurrent.ConcurrentDictionary<int, SchemaInfo> _byId = new();

    /// <summary>Creates a client of the registry at the address.</summary>
    /// <param name="address">Where the registry answers, such as <c>http://localhost:8081</c>.</param>
    public SchemaRegistryClient(Uri address)
        : this(CreateHttp(address), disposeHttp: true)
    {
    }

    /// <summary>Creates a client over an <see cref="HttpClient"/> of the caller's, with its credentials and headers.</summary>
    /// <param name="http">The client to send with; its <see cref="HttpClient.BaseAddress"/> is the registry's address.</param>
    /// <param name="disposeHttp">Whether <paramref name="http"/> is disposed with this client.</param>
    public SchemaRegistryClient(HttpClient http, bool disposeHttp = false)
    {
        ArgumentNullException.ThrowIfNull(http);
        if (http.BaseAddress is null)
            throw new ArgumentException("The HttpClient needs the registry's address as its BaseAddress.", nameof(http));
        _http = http;
        _disposeHttp = disposeHttp;
    }

    /// <summary>The names of all subjects.</summary>
    public async Task<IReadOnlyList<string>> GetSubjectsAsync(CancellationToken cancellationToken = default) =>
        await GetAsync<string[]>("subjects", cancellationToken).ConfigureAwait(false) ?? [];

    /// <summary>The newest schema of a subject, or null where there is no such subject.</summary>
    /// <param name="subject">The subject's name.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    public Task<SchemaInfo?> GetLatestSchemaAsync(string subject, CancellationToken cancellationToken = default) =>
        GetVersionAsync(subject, "latest", cancellationToken);

    /// <summary>The newest schema a topic's records are written with, or null where the registry has none.</summary>
    /// <param name="topic">The topic's name.</param>
    /// <param name="isKey">Whether the schema of the keys is asked for and not that of the values.</param>
    /// <param name="strategy">How the producer names its subjects. By topic where null, which is what producers do unless told otherwise.</param>
    /// <param name="recordName">The full name of the record type, for a strategy that goes by it.</param>
    /// <param name="cancellationToken">Cancels the request.</param>
    public Task<SchemaInfo?> GetTopicSchemaAsync(
        string topic, bool isKey = false, ISubjectNameStrategy? strategy = null, string? recordName = null, CancellationToken cancellationToken = default) =>
        GetLatestSchemaAsync((strategy ?? SubjectNameStrategies.Default).GetSubjectName(topic, isKey, recordName), cancellationToken);

    /// <inheritdoc/>
    public async Task<SchemaInfo?> GetSchemaByIdAsync(int schemaId, CancellationToken cancellationToken = default)
    {
        if (_byId.TryGetValue(schemaId, out var known))
            return known;

        var body = await GetAsync<SchemaBody>(FormattableString.Invariant($"schemas/ids/{schemaId}"), cancellationToken).ConfigureAwait(false);
        if (body is null)
            return null;

        // A schema of an id may be that of several subjects; the answer names none.
        return _byId.GetOrAdd(schemaId, new SchemaInfo { Id = schemaId, SchemaType = body.SchemaType ?? "AVRO", SchemaString = body.Schema });
    }

    /// <inheritdoc/>
    public Task<SchemaInfo?> GetSchemaByVersionAsync(string subject, int version, CancellationToken cancellationToken = default) =>
        GetVersionAsync(subject, version.ToString(System.Globalization.CultureInfo.InvariantCulture), cancellationToken);

    /// <inheritdoc/>
    public async Task<IReadOnlyList<int>> GetSubjectVersionsAsync(string subject, CancellationToken cancellationToken = default) =>
        await GetAsync<int[]>($"subjects/{Escaped(subject)}/versions", cancellationToken).ConfigureAwait(false) ?? [];

    /// <inheritdoc/>
    /// <remarks>
    /// Registering answers with the id alone; the version is asked for in a second request, and is that of the same schema
    /// where it was registered before.
    /// </remarks>
    public async Task<SchemaRegistrationResult> RegisterSchemaAsync(
        string subject, string schemaString, string schemaType, CancellationToken cancellationToken = default)
    {
        var request = new SchemaBody { Schema = schemaString, SchemaType = schemaType };
        var path = $"subjects/{Escaped(subject)}";
        var registered = await PostAsync<Registered>($"{path}/versions", request, cancellationToken).ConfigureAwait(false);
        var found = await PostAsync<SchemaBody>(path, request, cancellationToken).ConfigureAwait(false);
        return new SchemaRegistrationResult(registered.Id, found.Version);
    }

    /// <inheritdoc/>
    public void Dispose()
    {
        if (_disposeHttp)
            _http.Dispose();
    }

    private static HttpClient CreateHttp(Uri address)
    {
        ArgumentNullException.ThrowIfNull(address);

        // Without the slash the last part of a path would be replaced and not added to.
        return new HttpClient { BaseAddress = address.AbsoluteUri.EndsWith('/') ? address : new Uri(address.AbsoluteUri + "/") };
    }

    private static string Escaped(string subject)
    {
        ArgumentException.ThrowIfNullOrEmpty(subject);
        return Uri.EscapeDataString(subject);
    }

    private async Task<SchemaInfo?> GetVersionAsync(string subject, string version, CancellationToken ct)
    {
        var body = await GetAsync<SchemaBody>($"subjects/{Escaped(subject)}/versions/{version}", ct).ConfigureAwait(false);
        return body is null
            ? null
            : new SchemaInfo
            {
                Id = body.Id,
                Subject = body.Subject ?? subject,
                Version = body.Version,
                SchemaType = body.SchemaType ?? "AVRO",
                SchemaString = body.Schema,
            };
    }

    // Null where the registry does not have it.
    private async Task<T?> GetAsync<T>(string path, CancellationToken ct)
        where T : class
    {
        using var response = await _http.GetAsync(new Uri(path, UriKind.Relative), ct).ConfigureAwait(false);
        try
        {
            return await ReadAsync<T>(response, ct).ConfigureAwait(false);
        }
        catch (SchemaRegistryException ex) when (ex is { StatusCode: HttpStatusCode.NotFound, ErrorCode: > 0 })
        {
            // The registry's own 404, and not that of an address where there is none.
            return null;
        }
    }

    private async Task<T> PostAsync<T>(string path, SchemaBody body, CancellationToken ct)
        where T : class
    {
        using var response = await _http.PostAsJsonAsync(new Uri(path, UriKind.Relative), body, ct).ConfigureAwait(false);
        return await ReadAsync<T>(response, ct).ConfigureAwait(false);
    }

    private static async Task<T> ReadAsync<T>(HttpResponseMessage response, CancellationToken ct)
        where T : class
    {
        if (response.IsSuccessStatusCode)
        {
            return await response.Content.ReadFromJsonAsync<T>(ct).ConfigureAwait(false)
                ?? throw new SchemaRegistryException("The schema registry answered with nothing.", response.StatusCode, 0);
        }

        var error = await ErrorOfAsync(response, ct).ConfigureAwait(false);
        throw new SchemaRegistryException(
            error?.Message ?? $"The schema registry answered {(int)response.StatusCode} {response.ReasonPhrase}.", response.StatusCode, error?.Code ?? 0);
    }

    // The registry's own error; null for one of something in front of it, or of another server.
    private static async Task<Error?> ErrorOfAsync(HttpResponseMessage response, CancellationToken ct)
    {
        try
        {
            return await response.Content.ReadFromJsonAsync<Error>(ct).ConfigureAwait(false);
        }
        catch (System.Text.Json.JsonException)
        {
            return null;
        }
    }

    private sealed class SchemaBody
    {
        [JsonPropertyName("subject"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
        public string? Subject { get; init; }

        [JsonPropertyName("id"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
        public int Id { get; init; }

        [JsonPropertyName("version"), JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
        public int Version { get; init; }

        [JsonPropertyName("schemaType")]
        public string? SchemaType { get; init; }

        [JsonPropertyName("schema")]
        public string Schema { get; init; } = "";
    }

    private sealed record Registered([property: JsonPropertyName("id")] int Id);

    private sealed record Error(
        [property: JsonPropertyName("error_code")] int Code, [property: JsonPropertyName("message")] string? Message);
}
