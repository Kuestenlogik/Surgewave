using System.Text.Json;
using Kuestenlogik.Surgewave.Control.Models;
using Kuestenlogik.Surgewave.Control.Services.State;

namespace Kuestenlogik.Surgewave.Control.Services.Security;

/// <summary>
/// The roles as shared documents: one for each role and one for each assignment, so that two instances that assign roles
/// to the same user do not undo each other.
/// </summary>
public sealed class RoleDocuments : IStateDocuments<RoleManagementState>
{
    private const string Role = "roles/";
    private const string Assignment = "assignments/";

    /// <inheritdoc/>
    public IReadOnlyList<string> Prefixes { get; } = [Role, Assignment];

    /// <inheritdoc/>
    public IReadOnlyDictionary<string, string> Divide(RoleManagementState state)
    {
        ArgumentNullException.ThrowIfNull(state);
        var documents = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var role in state.Roles)
        {
            // Who has the role is in the assignments.
            documents[Role + role.Name] = JsonSerializer.Serialize(new RoleDefinition
            {
                Name = role.Name,
                Description = role.Description,
                Permissions = role.Permissions,
                IsBuiltIn = role.IsBuiltIn,
                CreatedAt = role.CreatedAt,
            });
        }

        foreach (var (user, roles) in state.UserRoles)
        {
            // Users are told apart without regard to case.
            foreach (var role in roles)
                documents[$"{Assignment}{Uri.EscapeDataString(user.ToUpperInvariant())}/{role}"] = JsonSerializer.Serialize(new Assigned(user, role));
        }
        return documents;
    }

    /// <inheritdoc/>
    public RoleManagementState Assemble(IReadOnlyDictionary<string, string> documents)
    {
        ArgumentNullException.ThrowIfNull(documents);
        var state = new RoleManagementState();
        var assignments = new List<Assigned>();
        foreach (var (key, json) in documents)
        {
            if (key.StartsWith(Role, StringComparison.Ordinal))
                state.Roles.Add(JsonSerializer.Deserialize<RoleDefinition>(json)!);
            else
                assignments.Add(JsonSerializer.Deserialize<Assigned>(json)!);
        }
        state.Roles.Sort((a, b) => a.CreatedAt.CompareTo(b.CreatedAt));

        // An assignment that crossed the deletion of its role assigns nothing. One of a built-in role may have no
        // document of the role: only a changed one is written.
        foreach (var (user, role) in assignments.OrderBy(a => a.User, StringComparer.Ordinal).ThenBy(a => a.Role, StringComparer.Ordinal))
        {
            if (!RolePermissions.IsBuiltInName(role) && state.Roles.All(r => r.Name != role))
                continue;
            if (!state.UserRoles.TryGetValue(user, out var roles))
                state.UserRoles[user] = roles = [];
            roles.Add(role);
        }
        return RoleStore.Normalize(state);
    }

    private sealed record Assigned(string User, string Role);
}
