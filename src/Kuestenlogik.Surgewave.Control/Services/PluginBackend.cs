using System.Net;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>
/// The REST API that a plugin of the broker maps: it is not there where the plugin is not installed or not enabled, which
/// is no error of the page that asks for it (#35, #36).
/// </summary>
internal static class PluginBackend
{
    /// <summary>The broker writes enums as numbers unless told otherwise; read are both, and written are names.</summary>
    public static readonly JsonSerializerOptions Json = new(JsonSerializerDefaults.Web) { Converters = { new JsonStringEnumConverter() } };

    /// <summary>What a collection of the backend holds, or null where the broker has no such backend.</summary>
    public static async Task<IReadOnlyList<T>?> ListAsync<T>(HttpClient http, string path, CancellationToken ct)
    {
        using var answer = await http.GetAsync(new Uri(path, UriKind.Relative), ct).ConfigureAwait(false);
        if (answer.StatusCode == HttpStatusCode.NotFound)
            return null;
        await ThrowIfRefusedAsync(answer, ct).ConfigureAwait(false);
        return await answer.Content.ReadFromJsonAsync<IReadOnlyList<T>>(Json, ct).ConfigureAwait(false) ?? [];
    }

    /// <summary>Asks for one object of the backend.</summary>
    public static async Task<T> GetAsync<T>(HttpClient http, string path, CancellationToken ct)
    {
        using var answer = await http.GetAsync(new Uri(path, UriKind.Relative), ct).ConfigureAwait(false);
        return await ReadAsync<T>(answer, ct).ConfigureAwait(false);
    }

    /// <summary>Sends a change, with <paramref name="body"/> as JSON where there is one.</summary>
    public static async Task SendAsync(HttpClient http, HttpMethod verb, string path, object? body, CancellationToken ct)
    {
        using var answer = await RequestAsync(http, verb, path, body, ct).ConfigureAwait(false);
        await ThrowIfRefusedAsync(answer, ct).ConfigureAwait(false);
    }

    /// <summary>Sends a request and reads its answer.</summary>
    public static async Task<T> SendAsync<T>(HttpClient http, HttpMethod verb, string path, object? body, CancellationToken ct)
    {
        using var answer = await RequestAsync(http, verb, path, body, ct).ConfigureAwait(false);
        return await ReadAsync<T>(answer, ct).ConfigureAwait(false);
    }

    private static async Task<HttpResponseMessage> RequestAsync(HttpClient http, HttpMethod verb, string path, object? body, CancellationToken ct)
    {
        using var request = new HttpRequestMessage(verb, new Uri(path, UriKind.Relative));
        if (body is not null)
            request.Content = JsonContent.Create(body, body.GetType(), options: Json);
        return await http.SendAsync(request, ct).ConfigureAwait(false);
    }

    private static async Task<T> ReadAsync<T>(HttpResponseMessage answer, CancellationToken ct)
    {
        await ThrowIfRefusedAsync(answer, ct).ConfigureAwait(false);
        return await answer.Content.ReadFromJsonAsync<T>(Json, ct).ConfigureAwait(false)
            ?? throw new InvalidOperationException("The broker's answer is empty.");
    }

    // The reason is in "message"; without one the status has to do.
    private static async Task ThrowIfRefusedAsync(HttpResponseMessage answer, CancellationToken ct)
    {
        if (answer.IsSuccessStatusCode)
            return;
        string? reason = null;
        try
        {
            using var body = JsonDocument.Parse(await answer.Content.ReadAsStringAsync(ct).ConfigureAwait(false));
            if (body.RootElement.ValueKind == JsonValueKind.Object
                && body.RootElement.TryGetProperty("message", out var message) && message.ValueKind == JsonValueKind.String)
            {
                reason = message.GetString();
            }
        }
        catch (JsonException)
        {
            // Not JSON, or nothing at all.
        }
        throw new InvalidOperationException(reason ?? answer.StatusCode switch
        {
            HttpStatusCode.Unauthorized or HttpStatusCode.Forbidden => "The broker does not let you do this: the role for it is missing.",
            _ => $"The broker answered {(int)answer.StatusCode} {answer.ReasonPhrase}.",
        });
    }
}
