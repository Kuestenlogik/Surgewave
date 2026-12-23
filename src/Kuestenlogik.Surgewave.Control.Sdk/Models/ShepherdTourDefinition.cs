namespace Kuestenlogik.Surgewave.Control.Models;

/// <summary>A guided tour.</summary>
public sealed class ShepherdTourDefinition
{
    /// <summary>Id of the tour.</summary>
    public required string Id { get; init; }

    /// <summary>Name of the tour.</summary>
    public required string Title { get; init; }

    /// <summary>Its steps, in order.</summary>
    public required List<ShepherdStep> Steps { get; init; }
}

/// <summary>A step of a guided tour.</summary>
public sealed class ShepherdStep
{
    /// <summary>Id of the step.</summary>
    public required string Id { get; init; }

    /// <summary>Headline of the step.</summary>
    public required string Title { get; init; }

    /// <summary>What the step says.</summary>
    public required string Text { get; init; }

    /// <summary>CSS selector of what it points at; null shows it in the middle.</summary>
    public string? Element { get; init; }

    /// <summary>Side it is shown on.</summary>
    public string Position { get; init; } = "bottom";
}
