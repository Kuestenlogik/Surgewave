using System.Text.Json;
using Kuestenlogik.Surgewave.Control.Components.Pipeline;

namespace Kuestenlogik.Surgewave.Control.Services;

/// <summary>
/// Manages undo/redo state and clipboard for pipeline editor.
/// </summary>
public sealed class PipelineEditorState
{
    private readonly Stack<PipelineSnapshot> _undoStack = new();
    private readonly Stack<PipelineSnapshot> _redoStack = new();
    private readonly List<ClipboardNode> _clipboard = [];

    /// <summary>How many steps can be undone.</summary>
    public const int MaxUndoSteps = 50;

    /// <summary>Whether there is a step to undo.</summary>
    public bool CanUndo => _undoStack.Count > 0;

    /// <summary>Whether there is a step to do again.</summary>
    public bool CanRedo => _redoStack.Count > 0;

    /// <summary>Whether nodes were copied.</summary>
    public bool HasClipboard => _clipboard.Count > 0;

    /// <summary>How many nodes were copied.</summary>
    public int ClipboardCount => _clipboard.Count;

    /// <summary>Something can be undone, done again or pasted that could not before, or the other way round.</summary>
    public event Action? StateChanged;

    /// <summary>
    /// Saves the current state for undo.
    /// </summary>
    public void SaveState(IEnumerable<ConnectorNode> nodes, IEnumerable<PipelineLink> links, string description)
    {
        var snapshot = new PipelineSnapshot
        {
            Description = description,
            Timestamp = DateTime.UtcNow,
            Nodes = nodes.Select(SerializeNode).ToList(),
            Links = links.Select(SerializeLink).ToList()
        };

        _undoStack.Push(snapshot);
        _redoStack.Clear(); // Clear redo stack on new action

        // Limit stack size
        while (_undoStack.Count > MaxUndoSteps)
        {
            // Remove oldest items by converting to list and back
            var items = _undoStack.ToList();
            items.RemoveAt(items.Count - 1);
            _undoStack.Clear();
            foreach (var item in items.AsEnumerable().Reverse())
            {
                _undoStack.Push(item);
            }
        }

        StateChanged?.Invoke();
    }

    /// <summary>
    /// Restores the previous state (undo).
    /// </summary>
    public PipelineSnapshot? Undo(IEnumerable<ConnectorNode> currentNodes, IEnumerable<PipelineLink> currentLinks)
    {
        if (!CanUndo) return null;

        // Save current state to redo stack
        var currentSnapshot = new PipelineSnapshot
        {
            Description = "Current state",
            Timestamp = DateTime.UtcNow,
            Nodes = currentNodes.Select(SerializeNode).ToList(),
            Links = currentLinks.Select(SerializeLink).ToList()
        };
        _redoStack.Push(currentSnapshot);

        var previous = _undoStack.Pop();
        StateChanged?.Invoke();
        return previous;
    }

    /// <summary>
    /// Restores the next state (redo).
    /// </summary>
    public PipelineSnapshot? Redo(IEnumerable<ConnectorNode> currentNodes, IEnumerable<PipelineLink> currentLinks)
    {
        if (!CanRedo) return null;

        // Save current state to undo stack
        var currentSnapshot = new PipelineSnapshot
        {
            Description = "Current state",
            Timestamp = DateTime.UtcNow,
            Nodes = currentNodes.Select(SerializeNode).ToList(),
            Links = currentLinks.Select(SerializeLink).ToList()
        };
        _undoStack.Push(currentSnapshot);

        var next = _redoStack.Pop();
        StateChanged?.Invoke();
        return next;
    }

    /// <summary>
    /// Copies nodes to the clipboard.
    /// </summary>
    public void CopyNodes(IEnumerable<ConnectorNode> nodes)
    {
        var nodeList = nodes.ToList();
        _clipboard.Clear();

        foreach (var node in nodeList)
        {
            _clipboard.Add(new ClipboardNode
            {
                ConnectorType = node.ConnectorType,
                Label = node.Label,
                Config = new Dictionary<string, string>(node.Config),
                RelativeX = 0,
                RelativeY = 0,
                SubPipelineId = node.SubPipelineId,
                SubPipelineName = node.SubPipelineName
            });
        }

        // Calculate relative positions from first node
        if (_clipboard.Count > 1)
        {
            var firstNode = nodeList[0];
            var baseX = firstNode.Position?.X ?? 0;
            var baseY = firstNode.Position?.Y ?? 0;

            for (var i = 0; i < nodeList.Count; i++)
            {
                _clipboard[i].RelativeX = (nodeList[i].Position?.X ?? 0) - baseX;
                _clipboard[i].RelativeY = (nodeList[i].Position?.Y ?? 0) - baseY;
            }
        }

        StateChanged?.Invoke();
    }

    /// <summary>
    /// Cuts nodes (copies and marks for deletion).
    /// </summary>
    public void CutNodes(IEnumerable<ConnectorNode> nodes)
    {
        CopyNodes(nodes);
        // Caller is responsible for deleting the nodes
    }

    /// <summary>
    /// Gets nodes from clipboard for pasting.
    /// </summary>
    public IReadOnlyList<ClipboardNode> GetClipboardNodes() => _clipboard.AsReadOnly();

    /// <summary>
    /// Clears all state.
    /// </summary>
    public void Clear()
    {
        _undoStack.Clear();
        _redoStack.Clear();
        _clipboard.Clear();
        StateChanged?.Invoke();
    }

    private static SerializedNode SerializeNode(ConnectorNode node) => new()
    {
        NodeId = node.NodeId,
        ConnectorType = node.ConnectorType,
        Label = node.Label,
        X = node.Position?.X ?? 0,
        Y = node.Position?.Y ?? 0,
        Config = new Dictionary<string, string>(node.Config),
        IsSource = node.IsSource,
        IsSink = node.IsSink,
        SubPipelineId = node.SubPipelineId,
        SubPipelineName = node.SubPipelineName
    };

    private static SerializedLink SerializeLink(PipelineLink link) => new()
    {
        ConnectionId = link.ConnectionId,
        SourceNodeId = (link.Source?.Model as ConnectorNode)?.NodeId ?? "",
        TargetNodeId = (link.Target?.Model as ConnectorNode)?.NodeId ?? "",
        InternalTopic = link.InternalTopic
    };
}

/// <summary>
/// Represents a snapshot of the pipeline state.
/// </summary>
public sealed class PipelineSnapshot
{
    /// <summary>What was done, as shown for undo.</summary>
    public required string Description { get; init; }

    /// <summary>When it was done.</summary>
    public DateTime Timestamp { get; init; }

    /// <summary>The nodes at that time.</summary>
    public required List<SerializedNode> Nodes { get; init; }

    /// <summary>The links at that time.</summary>
    public required List<SerializedLink> Links { get; init; }
}

/// <summary>
/// Serialized node for undo/redo.
/// </summary>
public sealed class SerializedNode
{
    /// <summary>Id of the node in the pipeline.</summary>
    public required string NodeId { get; init; }

    /// <summary>Kind of connector, such as its class name.</summary>
    public required string ConnectorType { get; init; }

    /// <summary>Name shown on the node.</summary>
    public string? Label { get; init; }

    /// <summary>Distance from the left edge of the canvas.</summary>
    public double X { get; init; }

    /// <summary>Distance from the top edge of the canvas.</summary>
    public double Y { get; init; }

    /// <summary>Configuration of the connector.</summary>
    public required Dictionary<string, string> Config { get; init; }

    /// <summary>Whether it brings records into the pipeline.</summary>
    public bool IsSource { get; init; }

    /// <summary>Whether it takes records out of the pipeline.</summary>
    public bool IsSink { get; init; }

    /// <summary>Pipeline the node stands for; null for a connector.</summary>
    public string? SubPipelineId { get; init; }

    /// <summary>Name of the pipeline the node stands for; null for a connector.</summary>
    public string? SubPipelineName { get; init; }
}

/// <summary>
/// Serialized link for undo/redo.
/// </summary>
public sealed class SerializedLink
{
    /// <summary>Id of the connection in the pipeline.</summary>
    public required string ConnectionId { get; init; }

    /// <summary>Node the records come from.</summary>
    public required string SourceNodeId { get; init; }

    /// <summary>Node the records go to.</summary>
    public required string TargetNodeId { get; init; }

    /// <summary>Topic the records pass through; null until the pipeline has one.</summary>
    public string? InternalTopic { get; init; }
}

/// <summary>
/// Node data in clipboard.
/// </summary>
public sealed class ClipboardNode
{
    /// <summary>Kind of connector, such as its class name.</summary>
    public required string ConnectorType { get; init; }

    /// <summary>Name shown on the node.</summary>
    public string? Label { get; init; }

    /// <summary>Configuration of the connector.</summary>
    public required Dictionary<string, string> Config { get; init; }

    /// <summary>Distance to the right of the leftmost copied node.</summary>
    public double RelativeX { get; set; }

    /// <summary>Distance below the topmost copied node.</summary>
    public double RelativeY { get; set; }

    /// <summary>Pipeline the node stands for; null for a connector.</summary>
    public string? SubPipelineId { get; init; }

    /// <summary>Name of the pipeline the node stands for; null for a connector.</summary>
    public string? SubPipelineName { get; init; }
}
