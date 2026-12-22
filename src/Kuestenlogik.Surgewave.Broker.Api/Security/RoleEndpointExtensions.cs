using Kuestenlogik.Surgewave.Plugins;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Routing;

namespace Kuestenlogik.Surgewave.Broker.Security;

/// <summary>Gives endpoints that another assembly maps their <see cref="ChangesTakeRole"/>.</summary>
internal static class RoleEndpointExtensions
{
    /// <summary>
    /// What is mapped to the answer takes <paramref name="role"/> or the administrator's for a change. The endpoints named
    /// by <paramref name="onlyRead"/> change nothing, whatever their verb.
    /// </summary>
    public static IEndpointRouteBuilder WhereChangesTake(
        this IEndpointRouteBuilder endpoints, string role, IReadOnlyCollection<string>? onlyRead = null)
    {
        var group = endpoints.MapGroup("").WithMetadata(new ChangesTakeRole(role));
        if (onlyRead is not null)
        {
            // At the end, where the endpoints have their names.
            ((IEndpointConventionBuilder)group).Finally(endpoint =>
            {
                if (endpoint.Metadata.OfType<IEndpointNameMetadata>().LastOrDefault() is { } name && onlyRead.Contains(name.EndpointName))
                    endpoint.Metadata.Add(new ActsAs(HttpMethods.Get));
            });
        }
        return group;
    }
}
