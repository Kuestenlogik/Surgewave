namespace Kuestenlogik.Surgewave.Plugins;

/// <summary>
/// As metadata of an endpoint: the roles of which one is enough to change something there, beside the administrator's.
/// Without it only the administrator may. Reading takes a token and no role.
/// </summary>
/// <remarks>What only reads although its verb says otherwise has <see cref="ActsAs"/> as well.</remarks>
/// <param name="roles">The roles, those of <see cref="SurgewaveRoles"/> or others.</param>
public sealed class ChangesTakeRole(params string[] roles)
{
    /// <summary>The roles of which one is enough.</summary>
    public IReadOnlyList<string> Roles { get; } = roles;
}
