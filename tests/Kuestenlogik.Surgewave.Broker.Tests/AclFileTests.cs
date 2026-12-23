using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>The rules of a broker in its file, and while they change.</summary>
[Trait("Category", TestCategories.Unit)]
public sealed class AclFileTests : IDisposable
{
    private readonly string _directory = Directory.CreateTempSubdirectory("surgewave-acls-").FullName;

    private string FilePath => Path.Combine(_directory, "acls.txt");

    public void Dispose() => Directory.Delete(_directory, recursive: true);

    /// <summary>A pattern with alternatives has the separator of the file in it, and was cut there when it was read.</summary>
    [Theory]
    [InlineData("^(salaries|bonus)$", AclPatternType.Regex)]
    [InlineData("100%7C", AclPatternType.Literal)]
    [InlineData("a\nUser:guest|*|Topic|Literal|*|All|Allow", AclPatternType.Literal)]
    public void ARuleIsTheSameAfterARestart(string resource, AclPatternType pattern)
    {
        var rule = new AclEntry
        {
            Principal = "User:gu|est", ResourceType = AclResourceType.Topic, ResourceName = resource, PatternType = pattern,
            Operation = AclOperation.Read, Permission = AclPermission.Deny,
        };
        var before = new AclAuthorizer(aclFilePath: FilePath);
        before.AddAcl(rule);
        before.SaveToFile();

        Assert.Equal(rule, Assert.Single(new AclAuthorizer(aclFilePath: FilePath).ListAcls()));
    }

    [Fact]
    public void APatternWrittenByHandKeepsItsAlternatives()
    {
        File.WriteAllText(FilePath, "User:guest|*|Topic|Regex|^(salaries|bonus)$|Read|Deny\n");

        var rule = Assert.Single(new AclAuthorizer(aclFilePath: FilePath).ListAcls());

        Assert.Equal("^(salaries|bonus)$", rule.ResourceName);
        Assert.Equal(AclPermission.Deny, rule.Permission);
    }

    /// <summary>Removing one rule took all of them out and put the others back, and who asked meanwhile was let in.</summary>
    [Fact]
    public async Task ADenialHoldsWhileAnotherRuleIsRemoved()
    {
        var authorizer = new AclAuthorizer(allowIfNoAclFound: true);
        authorizer.AddAcl(Rule("User:guest", AclPermission.Deny));
        for (var i = 0; i < 200; i++)
            authorizer.AddAcl(Rule($"User:{i}", AclPermission.Allow));

        var changing = Task.Run(() =>
        {
            for (var i = 0; i < 2000; i++)
            {
                authorizer.RemoveAcls(acl => acl.Principal == "User:7");
                authorizer.AddAcl(Rule("User:7", AclPermission.Allow));
            }
        }, TestContext.Current.CancellationToken);
        var letIn = 0;
        while (!changing.IsCompleted)
        {
            if (authorizer.Authorize("User:guest", "*", AclResourceType.Topic, "salaries", AclOperation.Read).IsAllowed)
                letIn++;
        }

        await changing;
        Assert.Equal(0, letIn);
        Assert.Equal(201, authorizer.AclCount);
    }

    [Fact]
    public void ARuleThereIsAlreadyIsNotAddedAgain()
    {
        var authorizer = new AclAuthorizer();
        authorizer.AddAcl(Rule("User:shop", AclPermission.Allow));
        authorizer.AddAcl(Rule("User:shop", AclPermission.Allow));

        Assert.Equal(1, authorizer.AclCount);
    }

    private static AclEntry Rule(string principal, AclPermission permission) => new()
    {
        Principal = principal, ResourceType = AclResourceType.Topic, ResourceName = "salaries",
        Operation = AclOperation.Read, Permission = permission,
    };
}
