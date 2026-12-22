namespace Kuestenlogik.Surgewave.Plugins;

/// <summary>
/// The roles that a token gives the right to change one area with, on the broker's REST and gRPC API as on the pages of
/// Control. The role of the administrator, whose name is a setting, may change everything.
/// </summary>
public static class SurgewaveRoles
{
    /// <summary>Topics with their configuration, consumer groups with their offsets, queues and key-value buckets.</summary>
    public const string Topics = "surgewave-topics";

    /// <summary>Connectors and sources of change data capture.</summary>
    public const string Connectors = "surgewave-connectors";

    /// <summary>Pipelines.</summary>
    public const string Pipelines = "surgewave-pipelines";

    /// <summary>ACLs.</summary>
    public const string Acls = "surgewave-acl";

    /// <summary>Subjects of the schema registry with their schemas, compatibility and links.</summary>
    public const string Schemas = "surgewave-schemas";

    /// <summary>Quotas.</summary>
    public const string Quotas = "surgewave-quotas";

    /// <summary>Plugin packages and WebAssembly plugins, but not which keys and repositories are trusted.</summary>
    public const string Plugins = "surgewave-plugins";

    /// <summary>
    /// What an application does with records: producing, committing offsets, taking part in a consumer group, transactions,
    /// and the entries of a key-value bucket. No page of Control asks for it.
    /// </summary>
    public const string Clients = "surgewave-clients";
}
