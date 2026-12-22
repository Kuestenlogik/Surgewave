namespace Kuestenlogik.Surgewave.Control.Services.Alerting;

/// <summary>
/// Which of the instances of Control that share their state evaluates the alert rules (#67): each of them would send
/// every notification again.
/// </summary>
public interface IAlertEvaluationTurn
{
    /// <summary>Whether it is this one.</summary>
    bool IsMine { get; }
}
