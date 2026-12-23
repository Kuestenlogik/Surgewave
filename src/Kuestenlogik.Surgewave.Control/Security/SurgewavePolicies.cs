using Kuestenlogik.Surgewave.Plugins;
using Microsoft.AspNetCore.Authorization;
using Microsoft.Extensions.DependencyInjection;

namespace Kuestenlogik.Surgewave.Control.Security;

/// <summary>
/// Defines authorization policy names and registers them for Surgewave Control RBAC.
/// </summary>
public static class SurgewavePolicies
{
    /// <summary>May create, change and delete topics.</summary>
    public const string TopicsManage = nameof(TopicsManage);

    /// <summary>May create, change and delete connectors.</summary>
    public const string ConnectorsManage = nameof(ConnectorsManage);

    /// <summary>May create, change and run pipelines.</summary>
    public const string PipelinesManage = nameof(PipelinesManage);

    /// <summary>May change access control lists.</summary>
    public const string AclManage = nameof(AclManage);

    /// <summary>May register and delete schemas.</summary>
    public const string SchemasManage = nameof(SchemasManage);

    /// <summary>May change quotas.</summary>
    public const string QuotasManage = nameof(QuotasManage);

    /// <summary>May install and remove plugins.</summary>
    public const string PluginsManage = nameof(PluginsManage);

    /// <summary>
    /// Administering the RBAC system itself (roles + assignments) — admin-only,
    /// NOT satisfied by any feature role. The RoleManagement console is gated on
    /// this so a feature-scoped delegate (e.g. surgewave-acl) cannot grant itself
    /// the admin role.
    /// </summary>
    public const string RoleManage = nameof(RoleManage);

    /// <summary>
    /// The configuration of the brokers: admin-only as well, on the page as on the broker, for which no feature role is
    /// enough either.
    /// </summary>
    public const string BrokersManage = nameof(BrokersManage);

    /// <summary>
    /// Feature-specific role names each policy grants (alongside the configured
    /// admin role). These are the canonical role claims the store-backed RBAC
    /// maps its permissions onto — see RolePermissionMapping.
    /// </summary>
    public const string TopicsRole = SurgewaveRoles.Topics;

    /// <summary>Role that comes with <see cref="ConnectorsManage"/>.</summary>
    public const string ConnectorsRole = SurgewaveRoles.Connectors;

    /// <summary>Role that comes with <see cref="PipelinesManage"/>.</summary>
    public const string PipelinesRole = SurgewaveRoles.Pipelines;

    /// <summary>Role that comes with <see cref="AclManage"/>.</summary>
    public const string AclRole = SurgewaveRoles.Acls;

    /// <summary>Role that comes with <see cref="SchemasManage"/>.</summary>
    public const string SchemasRole = SurgewaveRoles.Schemas;

    /// <summary>Role that comes with <see cref="QuotasManage"/>.</summary>
    public const string QuotasRole = SurgewaveRoles.Quotas;

    /// <summary>Role that comes with <see cref="PluginsManage"/>.</summary>
    public const string PluginsRole = SurgewaveRoles.Plugins;

    /// <summary>
    /// Registers all Surgewave authorization policies.
    /// Each policy allows the admin role plus the feature-specific role.
    /// </summary>
    public static AuthorizationBuilder AddSurgewavePolicies(this AuthorizationBuilder builder, SurgewaveAuthConfig config)
    {
        var adminRole = config.AdminRole;

        builder.AddPolicy(TopicsManage, p => p.RequireRole(adminRole, TopicsRole));
        builder.AddPolicy(ConnectorsManage, p => p.RequireRole(adminRole, ConnectorsRole));
        builder.AddPolicy(PipelinesManage, p => p.RequireRole(adminRole, PipelinesRole));
        builder.AddPolicy(AclManage, p => p.RequireRole(adminRole, AclRole));
        builder.AddPolicy(SchemasManage, p => p.RequireRole(adminRole, SchemasRole));
        builder.AddPolicy(QuotasManage, p => p.RequireRole(adminRole, QuotasRole));
        builder.AddPolicy(PluginsManage, p => p.RequireRole(adminRole, PluginsRole));

        // RBAC administration and the brokers are admin-only — deliberately no feature role.
        builder.AddPolicy(RoleManage, p => p.RequireRole(adminRole));
        builder.AddPolicy(BrokersManage, p => p.RequireRole(adminRole));

        return builder;
    }
}
