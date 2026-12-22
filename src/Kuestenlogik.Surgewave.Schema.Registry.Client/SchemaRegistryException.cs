using System.Net;

namespace Kuestenlogik.Surgewave.Schema.Registry.Client;

/// <summary>A request the schema registry refused or could not answer.</summary>
/// <param name="message">What the registry said.</param>
/// <param name="statusCode">The status of its answer.</param>
/// <param name="errorCode">The registry's own error code, such as 42201 for an invalid schema; 0 where it gave none.</param>
public sealed class SchemaRegistryException(string message, HttpStatusCode statusCode, int errorCode) : Exception(message)
{
    /// <summary>The status of the registry's answer.</summary>
    public HttpStatusCode StatusCode { get; } = statusCode;

    /// <summary>The registry's own error code, such as 42201 for an invalid schema; 0 where it gave none.</summary>
    public int ErrorCode { get; } = errorCode;
}
