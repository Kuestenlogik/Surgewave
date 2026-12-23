namespace Kuestenlogik.Surgewave.Control.Models.Pipeline;

/// <summary>State a pipeline is in.</summary>
public enum PipelineStatus
{
    /// <summary>It has never run.</summary>
    Draft,

    /// <summary>It is running.</summary>
    Running,

    /// <summary>It was stopped.</summary>
    Stopped,

    /// <summary>It stopped with an error.</summary>
    Failed
}
