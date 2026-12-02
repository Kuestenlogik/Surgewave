using System.CommandLine;
using System.Globalization;
using System.Net.Http.Json;
using System.Text.Json;

namespace Kuestenlogik.Surgewave.Cli.Commands.Cluster;

/// <summary>A node of the quorum of the metadata log, as the leader knows it.</summary>
internal sealed record QuorumReplicaView(
    int NodeId,
    string DirectoryId,
    long LogEndOffset,
    long LastFetchTimestamp,
    long LastCaughtUpTimestamp,
    IReadOnlyList<string> Listeners);

/// <summary>The quorum of the metadata log, or why it could not be described.</summary>
internal sealed record QuorumView(
    string? Error,
    int LeaderId,
    int LeaderEpoch,
    long HighWatermark,
    IReadOnlyList<QuorumReplicaView> Voters,
    IReadOnlyList<QuorumReplicaView> Observers)
{
    public static QuorumView Unavailable(string error) => new(error, -1, -1, -1, [], []);
}

/// <summary>The answer to a change of the voters: no error code where it was made.</summary>
internal sealed record VoterChangeView(string? ErrorCode, string? ErrorMessage, int LeaderId, int LeaderEpoch)
{
    public bool IsDone => ErrorCode is null;
}

/// <summary>
/// The quorum of the metadata log over the broker's REST interface (#343): the transcoded form of the gRPC calls
/// DescribeQuorum, AddRaftVoter and RemoveRaftVoter, at <c>--broker-url</c>.
/// </summary>
internal static class QuorumClient
{
    private const string NoError = "NONE";

    /// <summary>The broker's REST interface as <c>--broker-url</c> names it, with <paramref name="timeout"/> per request.</summary>
    public static HttpClient Create(ParseResult parseResult, TimeSpan timeout)
    {
        var url = parseResult.GetValue(GlobalOptions.BrokerUrl) ?? $"https://localhost:{BrokerAdminHttp.DefaultApiPort}";
        if (!Uri.TryCreate(url, UriKind.Absolute, out var uri) || (uri.Scheme != Uri.UriSchemeHttp && uri.Scheme != Uri.UriSchemeHttps))
            throw new ArgumentException($"'{url}' is not a broker URL: http(s)://host:port is expected.");

        return BrokerAdminHttp.Create(uri, timeout);
    }

    /// <summary>The quorum as the leader of the metadata log knows it.</summary>
    public static async Task<QuorumView> DescribeAsync(HttpClient http, CancellationToken ct)
    {
        using var response = await http.GetAsync(new Uri("/v3/quorum", UriKind.Relative), ct).ConfigureAwait(false);
        var body = await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
        return response.IsSuccessStatusCode
            ? ParseQuorum(body)
            : QuorumView.Unavailable($"{(int)response.StatusCode} {response.ReasonPhrase}: {body}");
    }

    /// <summary>Adds <paramref name="nodeId"/> to the voters.</summary>
    public static async Task<VoterChangeView> AddVoterAsync(
        HttpClient http, int nodeId, string? directoryId, (string Host, int Port)? endpoint, int timeoutMs, bool awaitCommit,
        CancellationToken ct)
    {
        var request = new Dictionary<string, object?>
        {
            ["nodeId"] = nodeId,
            ["timeoutMs"] = timeoutMs,
            ["ackWhenCommitted"] = awaitCommit,
        };
        if (!string.IsNullOrEmpty(directoryId))
            request["directoryId"] = directoryId;
        if (endpoint is { } named)
            request["listeners"] = new[] { new Dictionary<string, object> { ["name"] = "REPLICATION", ["host"] = named.Host, ["port"] = named.Port } };

        using var response = await http.PostAsJsonAsync(new Uri("/v3/quorum/voters", UriKind.Relative), request, ct).ConfigureAwait(false);
        return await ReadChangeAsync(response, ct).ConfigureAwait(false);
    }

    /// <summary>Removes <paramref name="nodeId"/> from the voters.</summary>
    public static async Task<VoterChangeView> RemoveVoterAsync(
        HttpClient http, int nodeId, string? directoryId, int timeoutMs, CancellationToken ct)
    {
        var query = string.Create(CultureInfo.InvariantCulture, $"/v3/quorum/voters/{nodeId}?timeout_ms={timeoutMs}");
        if (!string.IsNullOrEmpty(directoryId))
            query += "&directory_id=" + Uri.EscapeDataString(directoryId);

        using var response = await http.DeleteAsync(new Uri(query, UriKind.Relative), ct).ConfigureAwait(false);
        return await ReadChangeAsync(response, ct).ConfigureAwait(false);
    }

    /// <summary>
    /// Reads DescribeQuorum's JSON. A proto message's JSON leaves out a field that has its default and writes a
    /// 64-bit number as a string.
    /// </summary>
    public static QuorumView ParseQuorum(string json)
    {
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        if (ErrorOf(root, out var message) is { } error)
            return QuorumView.Unavailable(string.IsNullOrEmpty(message) ? error : message);

        return new QuorumView(
            null,
            (int)Number(root, "leaderId"),
            (int)Number(root, "leaderEpoch"),
            Number(root, "highWatermark"),
            Replicas(root, "voters"),
            Replicas(root, "observers"));
    }

    /// <summary>Reads the JSON of the answer to a change of the voters.</summary>
    public static VoterChangeView ParseChange(string json)
    {
        using var document = JsonDocument.Parse(json);
        var root = document.RootElement;
        var error = ErrorOf(root, out var message);
        return new VoterChangeView(error, message, (int)Number(root, "leaderId"), (int)Number(root, "leaderEpoch"));
    }

    private static async Task<VoterChangeView> ReadChangeAsync(HttpResponseMessage response, CancellationToken ct)
    {
        var body = await response.Content.ReadAsStringAsync(ct).ConfigureAwait(false);
        return response.IsSuccessStatusCode
            ? ParseChange(body)
            : new VoterChangeView($"HTTP_{(int)response.StatusCode}", body, -1, -1);
    }

    // The error code of the answer's status, null where it has none.
    private static string? ErrorOf(JsonElement root, out string? message)
    {
        message = null;
        if (!root.TryGetProperty("status", out var status) || status.ValueKind != JsonValueKind.Object)
            return null;

        if (status.TryGetProperty("errorMessage", out var text))
            message = text.GetString();
        if (!status.TryGetProperty("errorCode", out var code))
            return null;

        var name = code.ValueKind == JsonValueKind.String ? code.GetString() : code.GetRawText();
        return name is null or NoError or "0" ? null : name;
    }

    private static List<QuorumReplicaView> Replicas(JsonElement root, string name)
    {
        var replicas = new List<QuorumReplicaView>();
        if (!root.TryGetProperty(name, out var array) || array.ValueKind != JsonValueKind.Array)
            return replicas;

        foreach (var replica in array.EnumerateArray())
        {
            var listeners = new List<string>();
            if (replica.TryGetProperty("listeners", out var named) && named.ValueKind == JsonValueKind.Array)
            {
                foreach (var listener in named.EnumerateArray())
                {
                    listeners.Add(string.Create(
                        CultureInfo.InvariantCulture,
                        $"{Text(listener, "name")}://{Text(listener, "host")}:{Number(listener, "port")}"));
                }
            }

            replicas.Add(new QuorumReplicaView(
                (int)Number(replica, "nodeId"),
                Text(replica, "directoryId"),
                Number(replica, "logEndOffset"),
                Number(replica, "lastFetchTimestamp"),
                Number(replica, "lastCaughtUpTimestamp"),
                listeners));
        }

        return replicas;
    }

    private static string Text(JsonElement element, string name) =>
        element.TryGetProperty(name, out var value) && value.ValueKind == JsonValueKind.String ? value.GetString() ?? "" : "";

    private static long Number(JsonElement element, string name)
    {
        if (!element.TryGetProperty(name, out var value))
            return 0;
        return value.ValueKind switch
        {
            JsonValueKind.Number => value.GetInt64(),
            JsonValueKind.String when long.TryParse(value.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed) => parsed,
            _ => 0,
        };
    }
}
