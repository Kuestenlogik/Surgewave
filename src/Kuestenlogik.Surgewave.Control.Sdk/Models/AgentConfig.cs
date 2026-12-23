using System.ComponentModel.DataAnnotations;
using Kuestenlogik.Surgewave.Core.Configuration;

namespace Kuestenlogik.Surgewave.Control.Models;

/// <summary>
/// Saved agent configuration for the Agent Design Studio UI.
/// </summary>
public sealed class AgentConfig : IValidatableConfig
{
    /// <summary>Id it is known by.</summary>
    [Required]
    [MinLength(1)]
    public string Id { get; init; } = Guid.NewGuid().ToString("N");

    /// <summary>Name of the agent.</summary>
    [Required]
    [MinLength(1)]
    public required string Name { get; set; }

    /// <summary>What the agent is for.</summary>
    public string? Description { get; set; }

    /// <summary>When it was created.</summary>
    public DateTimeOffset CreatedAt { get; init; } = DateTimeOffset.UtcNow;

    /// <summary>Whether the agent is running.</summary>
    public bool IsDeployed { get; set; }

    /// <summary>Pipeline the agent runs in; null until it is deployed.</summary>
    public string? PipelineId { get; set; }

    // Persona
    /// <summary>How the agent presents itself.</summary>
    public AgentPersona Persona { get; set; } = new();

    // Core behavior
    /// <summary>What the agent is told before every conversation.</summary>
    public string SystemPrompt { get; set; } = "";

    /// <summary>Blocks of instructions that are added to the system prompt.</summary>
    public List<string> Instructions { get; set; } = []; // reusable instruction blocks

    /// <summary>Conversations that show the agent how to answer.</summary>
    public List<FewShotExample> Examples { get; set; } = []; // few-shot examples

    // Model
    /// <summary>Name of the language model.</summary>
    [Required]
    [MinLength(1)]
    public string Model { get; set; } = "gpt-4";

    /// <summary>Who runs the language model.</summary>
    [Required]
    [MinLength(1)]
    public string Provider { get; set; } = "openai";

    /// <summary>Key for the provider.</summary>
    public string? ApiKey { get; set; }

    /// <summary>How freely the model chooses its words: 0 is strict, 2 is wild.</summary>
    [Range(0.0, 2.0)]
    public double Temperature { get; set; } = 0.7;

    /// <summary>How often the agent may call tools before it has to answer.</summary>
    [Range(1, 100)]
    public int MaxTurns { get; set; } = 5;

    // Tools (new structured list)
    /// <summary>Tools the agent may use.</summary>
    public List<AgentToolConfig> ToolConfigs { get; set; } = [];

    // Legacy tools (kept for backward compatibility with saved configs)
    /// <summary>Names of tools, as older configurations have them; new ones use <see cref="ToolConfigs"/>.</summary>
    public List<string> Tools { get; set; } = [];

    // Knowledge Base
    /// <summary>What the agent can look things up in.</summary>
    public List<KnowledgeSource> KnowledgeSources { get; set; } = [];

    // Output
    /// <summary>The form of the agent's answers.</summary>
    public AgentOutputConfig Output { get; set; } = new();

    // Guardrails
    /// <summary>What the agent refuses to take or to say.</summary>
    public AgentGuardrailConfig Guardrails { get; set; } = new();

    // Workflow Rules
    /// <summary>What happens on certain messages without asking the model.</summary>
    public List<WorkflowRule> WorkflowRules { get; set; } = [];

    // Memory
    /// <summary>Whether the agent remembers earlier conversations.</summary>
    public bool MemoryEnabled { get; set; }

    /// <inheritdoc />
    public IReadOnlyList<string> Validate() => ConfigValidator.ValidateDataAnnotations(this);
}

/// <summary>
/// Agent persona configuration for display and behavioral tone.
/// </summary>
public sealed class AgentPersona
{
    /// <summary>Name the agent goes by.</summary>
    public string? DisplayName { get; set; }

    /// <summary>Name of an icon, or an emoji.</summary>
    public string? Avatar { get; set; } // MudBlazor icon name or emoji

    /// <summary>How the agent speaks: Professional, Casual, Technical or Friendly.</summary>
    public string Tonality { get; set; } = "Professional"; // Professional, Casual, Technical, Friendly

    /// <summary>Language the agent answers in, such as <c>en</c>; <c>auto</c> follows the user.</summary>
    public string Language { get; set; } = "auto"; // auto, en, de, etc.
}

/// <summary>
/// A few-shot example demonstrating expected agent behavior.
/// </summary>
public sealed class FewShotExample
{
    /// <summary>What a user says.</summary>
    public required string UserMessage { get; set; }

    /// <summary>What the agent should answer.</summary>
    public required string AssistantResponse { get; set; }
}

/// <summary>
/// Structured tool configuration for an agent.
/// </summary>
public sealed class AgentToolConfig
{
    /// <summary>Name of the tool.</summary>
    public required string Name { get; set; }

    /// <summary>Kind of tool: <c>mcp</c>, <c>surgewave-topic</c> or <c>http</c>.</summary>
    public required string Type { get; set; } // "mcp", "surgewave-topic", "http"

    /// <summary>Address of the MCP server or HTTP endpoint.</summary>
    public string? Uri { get; set; } // MCP server URI or HTTP endpoint

    /// <summary>Topic the tool works on, for a <c>surgewave-topic</c> tool.</summary>
    public string? TopicName { get; set; } // for surgewave-topic tools

    /// <summary>What the tool does, as the model reads it.</summary>
    public string? Description { get; set; }
}

/// <summary>
/// Knowledge source for agent RAG/context augmentation.
/// </summary>
public sealed class KnowledgeSource
{
    /// <summary>Name of the source.</summary>
    public required string Name { get; set; }

    /// <summary>Kind of source: <c>topic</c>, <c>document</c> or <c>url</c>.</summary>
    public required string Type { get; set; } // "topic", "document", "url"

    /// <summary>Topic to read, for a <c>topic</c> source.</summary>
    public string? TopicName { get; set; }

    /// <summary>The text itself, for a <c>document</c> source.</summary>
    public string? Content { get; set; } // inline text content

    /// <summary>Address to read from, for a <c>url</c> source.</summary>
    public string? Url { get; set; }
}

/// <summary>
/// Output format and constraints for the agent.
/// </summary>
public sealed class AgentOutputConfig
{
    /// <summary>Form of the answer: <c>text</c>, <c>json</c> or <c>markdown</c>.</summary>
    public string Format { get; set; } = "text"; // "text", "json", "markdown"

    /// <summary>JSON Schema the answer has to follow.</summary>
    public string? JsonSchema { get; set; } // JSON Schema for structured output

    /// <summary>How long the answer may be; null for no limit.</summary>
    public int? MaxLength { get; set; }
}

/// <summary>
/// Guardrail configuration for agent safety.
/// </summary>
public sealed class AgentGuardrailConfig
{
    /// <summary>Whether personal data is looked for.</summary>
    public bool PiiDetection { get; set; }

    /// <summary>Whether insults and the like are filtered.</summary>
    public bool ToxicityFilter { get; set; }

    /// <summary>Whether attempts to talk the agent out of its instructions are looked for.</summary>
    public bool PromptInjectionDetection { get; set; }

    /// <summary>How long a message to the agent may be; null for no limit.</summary>
    public int? MaxInputLength { get; set; }

    /// <summary>How long an answer may be; null for no limit.</summary>
    public int? MaxOutputLength { get; set; }
}

/// <summary>
/// Conditional workflow rule for agent behavior.
/// </summary>
public sealed class WorkflowRule
{
    /// <summary>Name of the rule.</summary>
    public required string Name { get; set; }

    /// <summary>
    /// What sets the rule off, such as <c>contains:keyword</c>, <c>intent:greeting</c> or <c>regex:pattern</c>.
    /// </summary>
    public required string Trigger { get; set; } // "contains:keyword", "intent:greeting", "regex:pattern"

    /// <summary>
    /// What then happens, such as <c>use-tool:name</c>, <c>respond:text</c>, <c>escalate</c> or <c>reject</c>.
    /// </summary>
    public required string Action { get; set; } // "use-tool:toolName", "respond:text", "escalate", "reject"

    /// <summary>What the action needs to know.</summary>
    public string? ActionParameter { get; set; }
}
