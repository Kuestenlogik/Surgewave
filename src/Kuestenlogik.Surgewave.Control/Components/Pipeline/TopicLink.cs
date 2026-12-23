using Blazor.Diagrams.Core.Anchors;
using Blazor.Diagrams.Core.Models;

namespace Kuestenlogik.Surgewave.Control.Components.Pipeline;

/// <summary>
/// Custom link model representing a topic-based connection between pipelines.
/// </summary>
public sealed class TopicLink : LinkModel
{
    /// <summary>Creates a link between two ports.</summary>
    public TopicLink(PortModel sourcePort, PortModel targetPort)
        : base(sourcePort, targetPort)
    {
    }

    /// <summary>Creates a link between two anchors.</summary>
    public TopicLink(Anchor source, Anchor target) : base(source, target)
    {
    }

    /// <summary>Name of the topic.</summary>
    public required string TopicName { get; init; }

    /// <summary>Whether records are flowing over it.</summary>
    public bool IsActive { get; set; }
}
