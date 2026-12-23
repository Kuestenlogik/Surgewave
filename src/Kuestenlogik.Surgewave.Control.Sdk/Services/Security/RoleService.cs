using System.Text.Json;
using Kuestenlogik.Surgewave.Control.Models;
using Kuestenlogik.Surgewave.Control.Services.State;

namespace Kuestenlogik.Surgewave.Control.Services.Security;

/// <summary>
/// Default <see cref="IRoleService"/>. Singleton: the RoleManagement page and
/// the claims transformation share one state, stored on every mutation in the
/// file of this instance or where all instances see it (#67). Built-in roles
/// are guaranteed to exist. All reads return deep clones so callers cannot
/// mutate shared state, and none waits for a change that is being stored.
/// </summary>
public sealed class RoleService : IRoleService
{
    private readonly StateHolder<RoleManagementState> _state;
    private readonly ILogger<RoleService>? _logger;

    /// <summary>Creates the service over a store.</summary>
    public RoleService(IStateStore<RoleManagementState> store, ILogger<RoleService>? logger = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        _logger = logger;
        _state = new StateHolder<RoleManagementState>(store, Clone, EnsureBuiltInRoles);
        _state.Changed += () => Changed?.Invoke();
    }

    /// <inheritdoc/>
    public event Action? Changed;

    /// <inheritdoc/>
    public IReadOnlyList<RoleDefinition> GetRoles() => Clone(_state.Current).Roles;

    /// <inheritdoc/>
    public IReadOnlyDictionary<string, IReadOnlyList<string>> GetUserRoles() =>
        _state.Current.UserRoles.ToDictionary(
            kvp => kvp.Key,
            kvp => (IReadOnlyList<string>)[.. kvp.Value],
            StringComparer.OrdinalIgnoreCase);

    /// <inheritdoc/>
    public IReadOnlyList<string> GetRolesForUser(string user)
    {
        if (string.IsNullOrWhiteSpace(user))
            return [];

        return _state.Current.UserRoles.TryGetValue(user, out var roles) ? [.. roles] : [];
    }

    /// <inheritdoc/>
    public IReadOnlyCollection<string> GetPermissionsForUser(string user)
    {
        if (string.IsNullOrWhiteSpace(user))
            return [];

        var state = _state.Current;
        if (!state.UserRoles.TryGetValue(user, out var roleNames) || roleNames.Count == 0)
            return [];

        var permissions = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var role in state.Roles.Where(r => roleNames.Contains(r.Name)))
            permissions.UnionWith(role.Permissions ?? []); // defense in depth against a null list
        return permissions;
    }

    /// <inheritdoc/>
    public bool SaveRole(RoleDefinition role)
    {
        ArgumentNullException.ThrowIfNull(role);
        if (string.IsNullOrWhiteSpace(role.Name))
            throw new ArgumentException("Role name is required", nameof(role));

        return Stored(_state.Update(state =>
        {
            var existing = state.Roles.FirstOrDefault(r => r.Name == role.Name);
            if (existing is not null)
            {
                // Built-in roles keep their identity; only description/permissions change.
                existing.Description = role.Description;
                existing.Permissions = [.. role.Permissions];
            }
            else
            {
                state.Roles.Add(new RoleDefinition
                {
                    Name = role.Name,
                    Description = role.Description,
                    Permissions = [.. role.Permissions],
                    Members = [.. role.Members],
                    IsBuiltIn = false,
                });
            }
            return true;
        }));
    }

    /// <inheritdoc/>
    public bool DeleteRole(string roleName)
    {
        if (string.IsNullOrWhiteSpace(roleName) || RolePermissions.IsBuiltInName(roleName))
            return false;

        var update = _state.Update(state =>
        {
            if (state.Roles.RemoveAll(r => r.Name == roleName) == 0)
                return false;

            foreach (var user in state.UserRoles.Keys.ToList())
                Unassign(state, user, roleName);
            return true;
        });
        return update.Changed && Stored(update);
    }

    /// <inheritdoc/>
    public bool AssignRole(string user, string roleName)
    {
        if (string.IsNullOrWhiteSpace(user) || string.IsNullOrWhiteSpace(roleName))
            return false;

        var exists = true;
        var update = _state.Update(state =>
        {
            exists = state.Roles.Any(r => r.Name == roleName);
            if (!exists)
                return false; // never assign a role that does not exist

            if (!state.UserRoles.TryGetValue(user, out var roles))
                state.UserRoles[user] = roles = [];
            if (roles.Contains(roleName))
                return false; // already assigned, nothing to persist

            roles.Add(roleName);
            SyncMembers(state);
            return true;
        });
        return exists && Stored(update);
    }

    /// <inheritdoc/>
    public bool RemoveRole(string user, string roleName)
    {
        if (string.IsNullOrWhiteSpace(user) || string.IsNullOrWhiteSpace(roleName))
            return false;

        var update = _state.Update(state =>
        {
            if (!Unassign(state, user, roleName))
                return false;
            SyncMembers(state);
            return true;
        });
        return update.Changed && Stored(update);
    }

    /// <inheritdoc/>
    public bool ReplaceAll(RoleManagementState state)
    {
        ArgumentNullException.ThrowIfNull(state);

        var replacement = RoleStore.Normalize(state);
        EnsureBuiltInRoles(replacement);
        return Stored(_state.Update(current =>
        {
            current.Roles = replacement.Roles;
            current.UserRoles = replacement.UserRoles;
            return true;
        }));
    }

    private bool Stored((bool Changed, bool Stored) update)
    {
        if (!update.Stored && _state.IsShared)
            _logger?.LogError("A change of the roles could not be shared with the other instances and was not made");
        else if (!update.Stored)
            _logger?.LogError("Role state mutation was not persisted to disk; it will be lost on restart");
        return update.Stored;
    }

    private static bool Unassign(RoleManagementState state, string user, string roleName)
    {
        if (!state.UserRoles.TryGetValue(user, out var roles) || !roles.Remove(roleName))
            return false;
        if (roles.Count == 0)
            state.UserRoles.Remove(user);
        return true;
    }

    private static void EnsureBuiltInRoles(RoleManagementState state)
    {
        foreach (var name in new[] { RolePermissions.Admin, RolePermissions.Operator, RolePermissions.Developer, RolePermissions.Viewer })
        {
            if (state.Roles.Any(r => r.Name == name))
                continue;

            state.Roles.Add(new RoleDefinition
            {
                Name = name,
                Description = RolePermissions.BuiltInDescriptions[name],
                Permissions = [.. RolePermissions.BuiltInPermissions[name]],
                IsBuiltIn = true,
            });
        }
        SyncMembers(state);
    }

    /// <summary>Rebuild each role's Members list from the authoritative user→role map.</summary>
    private static void SyncMembers(RoleManagementState state)
    {
        foreach (var role in state.Roles)
        {
            role.Members = state.UserRoles
                .Where(kvp => kvp.Value.Contains(role.Name))
                .Select(kvp => kvp.Key)
                .ToList();
        }
    }

    // Normalized for the comparer of the users, which JSON does not carry.
    private static RoleManagementState Clone(RoleManagementState state) =>
        RoleStore.Normalize(JsonSerializer.Deserialize<RoleManagementState>(JsonSerializer.Serialize(state))!);
}
