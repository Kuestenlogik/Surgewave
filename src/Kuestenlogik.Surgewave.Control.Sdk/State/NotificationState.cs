namespace Kuestenlogik.Surgewave.Control.State;

/// <summary>Passes notes from anywhere to whoever shows them.</summary>
public class NotificationState
{
    /// <summary>There is something to show.</summary>
    public event Action<string, NotificationType>? OnNotification;

    /// <summary>Shows that something worked.</summary>
    public void ShowSuccess(string message) => OnNotification?.Invoke(message, NotificationType.Success);

    /// <summary>Shows that something failed.</summary>
    public void ShowError(string message) => OnNotification?.Invoke(message, NotificationType.Error);

    /// <summary>Shows that something should be looked at.</summary>
    public void ShowWarning(string message) => OnNotification?.Invoke(message, NotificationType.Warning);

    /// <summary>Shows something good to know.</summary>
    public void ShowInfo(string message) => OnNotification?.Invoke(message, NotificationType.Info);
}

/// <summary>Kind of note.</summary>
public enum NotificationType
{
    /// <summary>Something worked.</summary>
    Success,

    /// <summary>Something failed.</summary>
    Error,

    /// <summary>Something should be looked at.</summary>
    Warning,

    /// <summary>Something is good to know.</summary>
    Info
}
