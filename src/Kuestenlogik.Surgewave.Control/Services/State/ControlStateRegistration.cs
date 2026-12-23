using Kuestenlogik.Surgewave.Control.Models;
using Kuestenlogik.Surgewave.Control.Services.Alerting;
using Kuestenlogik.Surgewave.Control.Services.Security;

namespace Kuestenlogik.Surgewave.Control.Services.State;

/// <summary>Where the roles and the alerting of this host are kept: in its files, or in a topic all instances share.</summary>
public static class ControlStateRegistration
{
    /// <summary>
    /// Registers the stores for roles and alerts: files, or topics of the broker when
    /// <see cref="SharedStateOptions"/> names one.
    /// </summary>
    public static IServiceCollection AddControlState(this IServiceCollection services, IConfiguration configuration, string contentRoot)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configuration);

        var rolesPath = Path.Combine(contentRoot, configuration["Surgewave:Roles:StorePath"] ?? Path.Combine("data", "roles.json"));
        var alertsPath = Path.Combine(contentRoot, configuration["Surgewave:Alerting:StorePath"] ?? Path.Combine("data", "alerts.json"));
        services.AddSingleton(sp => new RoleStore(rolesPath, sp.GetRequiredService<ILogger<RoleStore>>()));
        services.AddSingleton(sp => new AlertingStore(alertsPath, sp.GetRequiredService<ILogger<AlertingStore>>()));

        var options = configuration.GetSection(SharedStateOptions.Section).Get<SharedStateOptions>() ?? new SharedStateOptions();
        if (!options.Enabled)
        {
            services.AddSingleton<IStateStore<RoleManagementState>>(sp => sp.GetRequiredService<RoleStore>());
            services.AddSingleton<IStateStore<AlertingStateDocument>>(sp => sp.GetRequiredService<AlertingStore>());
            return services;
        }

        options.Validate();
        var roles = new RoleDocuments();
        var alerting = new AlertingDocuments();
        services.AddSingleton(sp => new TopicDocuments(
            options,
            () => roles.Divide(sp.GetRequiredService<RoleStore>().Load())
                .Concat(alerting.Divide(sp.GetRequiredService<AlertingStore>().Load()))
                .ToDictionary(StringComparer.Ordinal),
            sp.GetRequiredService<ILogger<TopicDocuments>>()));
        services.AddSingleton<ISharedDocuments>(sp => sp.GetRequiredService<TopicDocuments>());
        services.AddHostedService(sp => sp.GetRequiredService<TopicDocuments>());
        services.AddSingleton<IStateStore<RoleManagementState>>(sp =>
            new SharedStateStore<RoleManagementState>(sp.GetRequiredService<ISharedDocuments>(), roles));
        services.AddSingleton<IStateStore<AlertingStateDocument>>(sp =>
            new SharedStateStore<AlertingStateDocument>(sp.GetRequiredService<ISharedDocuments>(), alerting));

        services.AddSingleton(sp => new GroupEvaluationTurn(options, sp.GetRequiredService<ILogger<GroupEvaluationTurn>>()));
        services.AddSingleton<IAlertEvaluationTurn>(sp => sp.GetRequiredService<GroupEvaluationTurn>());
        services.AddHostedService(sp => sp.GetRequiredService<GroupEvaluationTurn>());
        return services;
    }
}
