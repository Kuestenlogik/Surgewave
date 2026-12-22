using System.ComponentModel.DataAnnotations;
using Kuestenlogik.Surgewave.Core.Configuration;

namespace Kuestenlogik.Surgewave.Api.Mcp;

/// <summary>
/// Configuration of the MCP server, bound from the <c>Surgewave:Mcp</c> section.
/// </summary>
public sealed class McpConfig : IValidatableConfig
{
    /// <summary>Configuration section name.</summary>
    public const string SectionName = "Surgewave:Mcp";

    /// <summary>Enable the MCP server. Default: false (opt-in).</summary>
    public bool Enabled { get; set; }

    /// <summary>The HTTP path of the MCP server. Default: "/mcp".</summary>
    [Required]
    [RegularExpression("^/.+", ErrorMessage = "Path must start with '/' and name a path.")]
    public string Path { get; set; } = "/mcp";

    /// <summary>
    /// The web origins that may call the server, as <c>https://agent.example.com</c>. A request a browser sends for any
    /// other page is refused, so that a page someone opens cannot reach a broker on their machine or network by a name
    /// it has pointed there. Clients that are no browsers send no origin and are not affected. Default: none.
    /// </summary>
    public IReadOnlyList<string> AllowedOrigins { get; set; } = [];

    /// <inheritdoc />
    public IReadOnlyList<string> Validate() => ConfigValidator.ValidateDataAnnotations(this);
}
