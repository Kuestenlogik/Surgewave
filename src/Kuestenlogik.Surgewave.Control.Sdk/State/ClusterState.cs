namespace Kuestenlogik.Surgewave.Control.State;

/// <summary>The cluster the pages show.</summary>
public class ClusterState
{
    private string? _selectedClusterId;

    /// <summary>Id of the cluster the pages show; null for the first.</summary>
    public string? SelectedClusterId
    {
        get => _selectedClusterId;
        set
        {
            if (_selectedClusterId != value)
            {
                _selectedClusterId = value;
                OnChange?.Invoke();
            }
        }
    }

    /// <summary>Another cluster was chosen.</summary>
    public event Action? OnChange;
}
