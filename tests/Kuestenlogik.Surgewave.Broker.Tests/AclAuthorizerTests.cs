using Kuestenlogik.Surgewave.Broker.Security;
using Kuestenlogik.Surgewave.Testing;
using Xunit;

namespace Kuestenlogik.Surgewave.Broker.Tests;

/// <summary>
/// Tests for the AclAuthorizer class.
/// </summary>
[Trait("Category", TestCategories.Unit)]
public class AclAuthorizerTests
{
    #region Host Pattern Tests

    [Theory]
    [InlineData("10.0.0.0/8", "10.1.2.3", true)]
    [InlineData("10.0.0.0/8", "11.0.0.1", false)]
    // The network's own address and the broadcast address are in the range, as in Kafka (KIP-1276).
    [InlineData("192.168.1.0/24", "192.168.1.0", true)]
    [InlineData("192.168.1.0/24", "192.168.1.255", true)]
    [InlineData("192.168.1.0/24", "192.168.2.0", false)]
    [InlineData("192.168.1.7/32", "192.168.1.7", true)]
    [InlineData("192.0.0.0/2", "203.0.113.9", true)]
    // IPv6, and an IPv4 client in the mapped form a dual-stack listener names it by.
    [InlineData("::1/128", "::1", true)]
    [InlineData("fd00::/8", "fd12:3456::1", true)]
    [InlineData("fd00::/8", "fe80::1", false)]
    [InlineData("10.0.0.0/8", "::ffff:10.1.2.3", true)]
    [InlineData("10.0.0.0/8", "::ffff:11.0.0.1", false)]
    [InlineData("10.1.2.3", "::ffff:10.1.2.3", true)]
    [InlineData("10.0.0.0/8", "::1", false)]
    // What is no address is in no network.
    [InlineData("10.0.0.0/8", "*", false)]
    public void Authorize_HostPattern_HoldsTheClientAgainstIt(string pattern, string client, bool allowed)
    {
        var authorizer = new AclAuthorizer(allowIfNoAclFound: false);
        authorizer.AddAcl(HostAcl(pattern, AclPermission.Allow));

        Assert.Equal(allowed, ReadFrom(authorizer, client));
    }

    [Theory]
    [InlineData("10.0.0.0/33")]
    [InlineData("10.0.0/8/8")]
    [InlineData("pods/8")]
    [InlineData("/")]
    public void Authorize_HostPatternThatIsNoNetwork_FailsClosed(string pattern)
    {
        Assert.NotNull(HostAcl(pattern, AclPermission.Allow).Validate());

        var allowing = new AclAuthorizer(allowIfNoAclFound: false);
        allowing.AddAcl(HostAcl(pattern, AclPermission.Allow));
        Assert.False(ReadFrom(allowing, "10.1.2.3"));

        // A denial that cannot be held to a host is not dropped: it denies everybody.
        var denying = new AclAuthorizer(allowIfNoAclFound: false);
        denying.AddAcl(HostAcl("*", AclPermission.Allow));
        denying.AddAcl(HostAcl(pattern, AclPermission.Deny));
        Assert.False(ReadFrom(denying, "10.1.2.3"));
    }

    [Theory]
    [InlineData("*")]
    [InlineData("10.1.2.3")]
    [InlineData("10.0.0.0/8")]
    [InlineData("fd00::/8")]
    public void Validate_HostPattern_Accepted(string pattern) =>
        Assert.Null(HostAcl(pattern, AclPermission.Allow).Validate());

    private static AclEntry HostAcl(string host, AclPermission permission) => new()
    {
        Principal = "User:alice",
        Host = host,
        ResourceType = AclResourceType.Topic,
        ResourceName = "test-topic",
        Operation = AclOperation.Read,
        Permission = permission
    };

    private static bool ReadFrom(AclAuthorizer authorizer, string client) =>
        authorizer.Authorize("User:alice", client, AclResourceType.Topic, "test-topic", AclOperation.Read).IsAllowed;

    #endregion

    #region Implied Operations

    [Theory]
    [InlineData(AclOperation.Read, AclOperation.Describe, true)]
    [InlineData(AclOperation.Write, AclOperation.Describe, true)]
    [InlineData(AclOperation.Delete, AclOperation.Describe, true)]
    [InlineData(AclOperation.Alter, AclOperation.Describe, true)]
    [InlineData(AclOperation.AlterConfigs, AclOperation.DescribeConfigs, true)]
    [InlineData(AclOperation.Create, AclOperation.Describe, false)]
    [InlineData(AclOperation.Alter, AclOperation.DescribeConfigs, false)]
    [InlineData(AclOperation.Describe, AclOperation.Read, false)]
    [InlineData(AclOperation.Write, AclOperation.Read, false)]
    public void Authorize_AnOperation_TakesSeeingTheResourceAlong(AclOperation granted, AclOperation asked, bool allowed)
    {
        var authorizer = new AclAuthorizer(allowIfNoAclFound: false);
        authorizer.AddAcl(Rule(granted, AclPermission.Allow));

        Assert.Equal(allowed, May(authorizer, asked));
        Assert.False(authorizer.Authorize("User:alice", "10.0.0.1", AclResourceType.Topic, "another-topic", asked).IsAllowed);
    }

    [Fact]
    public void Authorize_ADenial_CoversNoOtherOperation()
    {
        var authorizer = new AclAuthorizer(allowIfNoAclFound: false);
        authorizer.AddAcl(Rule(AclOperation.Write, AclPermission.Deny));
        authorizer.AddAcl(Rule(AclOperation.Read, AclPermission.Allow));
        Assert.True(May(authorizer, AclOperation.Describe));

        // Seeing it can be denied by itself, whatever else is allowed.
        authorizer.AddAcl(Rule(AclOperation.Describe, AclPermission.Deny));
        Assert.False(May(authorizer, AclOperation.Describe));
    }

    private static AclEntry Rule(AclOperation operation, AclPermission permission) => new()
    {
        Principal = "User:alice", ResourceType = AclResourceType.Topic, ResourceName = "test-topic", Operation = operation, Permission = permission,
    };

    private static bool May(AclAuthorizer authorizer, AclOperation operation) =>
        authorizer.Authorize("User:alice", "10.0.0.1", AclResourceType.Topic, "test-topic", operation).IsAllowed;

    #endregion

    #region Basic Authorization Tests

    [Fact]
    public void Authorize_NoAcls_DenyByDefault()
    {
        // Arrange
        var authorizer = new AclAuthorizer(allowIfNoAclFound: false);

        // Act
        var result = authorizer.Authorize(
            "User:alice",
            "*",
            AclResourceType.Topic,
            "test-topic",
            AclOperation.Read);

        // Assert
        Assert.False(result.IsAllowed);
        Assert.Contains("No ACL found", result.Reason);
    }

    [Fact]
    public void Authorize_NoAcls_AllowIfConfigured()
    {
        // Arrange
        var authorizer = new AclAuthorizer(allowIfNoAclFound: true);

        // Act
        var result = authorizer.Authorize(
            "User:alice",
            "*",
            AclResourceType.Topic,
            "test-topic",
            AclOperation.Read);

        // Assert
        Assert.True(result.IsAllowed);
        Assert.Contains("default allow", result.Reason);
    }

    [Fact]
    public void Authorize_AllowAcl_Succeeds()
    {
        // Arrange
        var authorizer = new AclAuthorizer(allowIfNoAclFound: false);
        authorizer.AddAcl(new AclEntry
        {
            Principal = "User:alice",
            ResourceType = AclResourceType.Topic,
            ResourceName = "test-topic",
            Operation = AclOperation.Read,
            Permission = AclPermission.Allow
        });

        // Act
        var result = authorizer.Authorize(
            "User:alice",
            "*",
            AclResourceType.Topic,
            "test-topic",
            AclOperation.Read);

        // Assert
        Assert.True(result.IsAllowed);
    }

    [Fact]
    public void Authorize_DenyAcl_Denied()
    {
        // Arrange
        var authorizer = new AclAuthorizer(allowIfNoAclFound: true);
        authorizer.AddAcl(new AclEntry
        {
            Principal = "User:alice",
            ResourceType = AclResourceType.Topic,
            ResourceName = "test-topic",
            Operation = AclOperation.Read,
            Permission = AclPermission.Deny
        });

        // Act
        var result = authorizer.Authorize(
            "User:alice",
            "*",
            AclResourceType.Topic,
            "test-topic",
            AclOperation.Read);

        // Assert
        Assert.False(result.IsAllowed);
        Assert.Contains("Denied by ACL", result.Reason);
    }

    [Fact]
    public void Authorize_DenyTakesPrecedenceOverAllow()
    {
        // Arrange
        var authorizer = new AclAuthorizer(allowIfNoAclFound: false);
        authorizer.AddAcl(new AclEntry
        {
            Principal = "User:alice",
            ResourceType = AclResourceType.Topic,
            ResourceName = "test-topic",
            Operation = AclOperation.Read,
            Permission = AclPermission.Allow
        });
        authorizer.AddAcl(new AclEntry
        {
            Principal = "User:alice",
            ResourceType = AclResourceType.Topic,
            ResourceName = "test-topic",
            Operation = AclOperation.Read,
            Permission = AclPermission.Deny
        });

        // Act
        var result = authorizer.Authorize(
            "User:alice",
            "*",
            AclResourceType.Topic,
            "test-topic",
            AclOperation.Read);

        // Assert
        Assert.False(result.IsAllowed);
        Assert.Contains("Denied by ACL", result.Reason);
    }

    #endregion

    #region Super User Tests

    [Fact]
    public void Authorize_SuperUser_AlwaysAllowed()
    {
        // Arrange
        var authorizer = new AclAuthorizer(
            allowIfNoAclFound: false,
            superUsers: ["User:admin"]);

        // Act - admin should be allowed even without any ACLs
        var result = authorizer.Authorize(
            "User:admin",
            "*",
            AclResourceType.Topic,
            "test-topic",
            AclOperation.Read);

        // Assert
        Assert.True(result.IsAllowed);
        Assert.Contains("Super user", result.Reason);
    }

    [Fact]
    public void Authorize_SuperUser_BypassesDenyAcl()
    {
        // Arrange
        var authorizer = new AclAuthorizer(
            allowIfNoAclFound: false,
            superUsers: ["User:admin"]);

        authorizer.AddAcl(new AclEntry
        {
            Principal = "User:admin",
            ResourceType = AclResourceType.Topic,
            ResourceName = "test-topic",
            Operation = AclOperation.Read,
            Permission = AclPermission.Deny
        });

        // Act - super user should bypass even explicit deny
        var result = authorizer.Authorize(
            "User:admin",
            "*",
            AclResourceType.Topic,
            "test-topic",
            AclOperation.Read);

        // Assert
        Assert.True(result.IsAllowed);
    }

    #endregion

    #region Pattern Matching Tests

    [Fact]
    public void Authorize_WildcardPrincipal_MatchesAll()
    {
        // Arrange
        var authorizer = new AclAuthorizer(allowIfNoAclFound: false);
        authorizer.AddAcl(new AclEntry
        {
            Principal = "User:*",
            ResourceType = AclResourceType.Topic,
            ResourceName = "public-topic",
            Operation = AclOperation.Read,
            Permission = AclPermission.Allow
        });

        // Act
        var result = authorizer.Authorize(
            "User:anyuser",
            "*",
            AclResourceType.Topic,
            "public-topic",
            AclOperation.Read);

        // Assert
        Assert.True(result.IsAllowed);
    }

    [Fact]
    public void Authorize_WildcardResource_MatchesAll()
    {
        // Arrange
        var authorizer = new AclAuthorizer(allowIfNoAclFound: false);
        authorizer.AddAcl(new AclEntry
        {
            Principal = "User:alice",
            ResourceType = AclResourceType.Topic,
            ResourceName = "*",
            Operation = AclOperation.Read,
            Permission = AclPermission.Allow
        });

        // Act
        var result = authorizer.Authorize(
            "User:alice",
            "*",
            AclResourceType.Topic,
            "any-topic",
            AclOperation.Read);

        // Assert
        Assert.True(result.IsAllowed);
    }

    [Fact]
    public void Authorize_PrefixedPattern_MatchesPrefix()
    {
        // Arrange
        var authorizer = new AclAuthorizer(allowIfNoAclFound: false);
        authorizer.AddAcl(new AclEntry
        {
            Principal = "User:alice",
            ResourceType = AclResourceType.Topic,
            ResourceName = "team-a-",
            PatternType = AclPatternType.Prefixed,
            Operation = AclOperation.Read,
            Permission = AclPermission.Allow
        });

        // Act - topic with matching prefix
        var result1 = authorizer.Authorize(
            "User:alice",
            "*",
            AclResourceType.Topic,
            "team-a-events",
            AclOperation.Read);

        // topic without matching prefix
        var result2 = authorizer.Authorize(
            "User:alice",
            "*",
            AclResourceType.Topic,
            "team-b-events",
            AclOperation.Read);

        // Assert
        Assert.True(result1.IsAllowed);
        Assert.False(result2.IsAllowed);
    }

    [Fact]
    public void Authorize_AllOperation_MatchesAnyOperation()
    {
        // Arrange
        var authorizer = new AclAuthorizer(allowIfNoAclFound: false);
        authorizer.AddAcl(new AclEntry
        {
            Principal = "User:alice",
            ResourceType = AclResourceType.Topic,
            ResourceName = "test-topic",
            Operation = AclOperation.All,
            Permission = AclPermission.Allow
        });

        // Act
        var readResult = authorizer.Authorize(
            "User:alice", "*", AclResourceType.Topic, "test-topic", AclOperation.Read);
        var writeResult = authorizer.Authorize(
            "User:alice", "*", AclResourceType.Topic, "test-topic", AclOperation.Write);
        var describeResult = authorizer.Authorize(
            "User:alice", "*", AclResourceType.Topic, "test-topic", AclOperation.Describe);

        // Assert
        Assert.True(readResult.IsAllowed);
        Assert.True(writeResult.IsAllowed);
        Assert.True(describeResult.IsAllowed);
    }

    #endregion

    #region ACL Management Tests

    [Fact]
    public void AddAcl_IncreasesAclCount()
    {
        // Arrange
        var authorizer = new AclAuthorizer();

        // Act
        authorizer.AddAcl(AclAuthorizer.CommonAcls.AllowTopicRead("User:alice", "test-topic"));
        authorizer.AddAcl(AclAuthorizer.CommonAcls.AllowTopicWrite("User:bob", "test-topic"));

        // Assert
        Assert.Equal(2, authorizer.AclCount);
    }

    [Fact]
    public void ListAcls_ReturnsAllAcls()
    {
        // Arrange
        var authorizer = new AclAuthorizer();
        authorizer.AddAcl(AclAuthorizer.CommonAcls.AllowTopicRead("User:alice", "test-topic"));
        authorizer.AddAcl(AclAuthorizer.CommonAcls.AllowTopicWrite("User:bob", "test-topic"));

        // Act
        var acls = authorizer.ListAcls().ToList();

        // Assert
        Assert.Equal(2, acls.Count);
    }

    [Fact]
    public void ListAcls_WithFilter_ReturnsMatchingAcls()
    {
        // Arrange
        var authorizer = new AclAuthorizer();
        authorizer.AddAcl(AclAuthorizer.CommonAcls.AllowTopicRead("User:alice", "test-topic"));
        authorizer.AddAcl(AclAuthorizer.CommonAcls.AllowTopicWrite("User:bob", "test-topic"));

        // Act
        var aliceAcls = authorizer.ListAcls(a => a.Principal == "User:alice").ToList();

        // Assert
        Assert.Single(aliceAcls);
        Assert.Equal("User:alice", aliceAcls[0].Principal);
    }

    [Fact]
    public void RemoveAcls_RemovesMatchingAcls()
    {
        // Arrange
        var authorizer = new AclAuthorizer();
        authorizer.AddAcl(AclAuthorizer.CommonAcls.AllowTopicRead("User:alice", "test-topic"));
        authorizer.AddAcl(AclAuthorizer.CommonAcls.AllowTopicWrite("User:alice", "test-topic"));
        authorizer.AddAcl(AclAuthorizer.CommonAcls.AllowTopicRead("User:bob", "test-topic"));

        // Act
        var removed = authorizer.RemoveAcls(a => a.Principal == "User:alice");

        // Assert
        Assert.Equal(2, removed);
        Assert.Equal(1, authorizer.AclCount);
    }

    #endregion

    #region Common ACLs Helper Tests

    [Fact]
    public void CommonAcls_AllowTopicRead_CreatesCorrectAcl()
    {
        // Act
        var acl = AclAuthorizer.CommonAcls.AllowTopicRead("User:alice", "test-topic");

        // Assert
        Assert.Equal("User:alice", acl.Principal);
        Assert.Equal(AclResourceType.Topic, acl.ResourceType);
        Assert.Equal("test-topic", acl.ResourceName);
        Assert.Equal(AclOperation.Read, acl.Operation);
        Assert.Equal(AclPermission.Allow, acl.Permission);
    }

    [Fact]
    public void CommonAcls_AllowTopicPrefixRead_CreatesCorrectAcl()
    {
        // Act
        var acl = AclAuthorizer.CommonAcls.AllowTopicPrefixRead("User:alice", "team-a-");

        // Assert
        Assert.Equal(AclPatternType.Prefixed, acl.PatternType);
    }

    #endregion

    #region AclEntry Tests

    [Fact]
    public void AclEntry_Matches_CaseInsensitive()
    {
        // Arrange
        var acl = new AclEntry
        {
            Principal = "User:Alice",
            ResourceType = AclResourceType.Topic,
            ResourceName = "Test-Topic",
            Operation = AclOperation.Read,
            Permission = AclPermission.Allow
        };

        // Act
        var matches = acl.Matches(
            "user:alice",  // different case
            "*",
            AclResourceType.Topic,
            "test-topic",  // different case
            AclOperation.Read);

        // Assert
        Assert.True(matches);
    }

    [Fact]
    public void AclEntry_ToString_ReturnsReadableString()
    {
        // Arrange
        var acl = new AclEntry
        {
            Principal = "User:alice",
            ResourceType = AclResourceType.Topic,
            ResourceName = "test-topic",
            Operation = AclOperation.Read,
            Permission = AclPermission.Allow
        };

        // Act
        var str = acl.ToString();

        // Assert
        Assert.Contains("User:alice", str);
        Assert.Contains("Topic", str);
        Assert.Contains("Read", str);
        Assert.Contains("Allow", str);
    }

    [Fact]
    public void AclEntry_Validate_ValidEntry_ReturnsNull()
    {
        // Arrange
        var acl = new AclEntry
        {
            Principal = "User:alice",
            ResourceType = AclResourceType.Topic,
            ResourceName = "test-topic",
            Operation = AclOperation.Read,
            Permission = AclPermission.Allow
        };

        // Act
        var error = acl.Validate();

        // Assert
        Assert.Null(error);
    }

    #endregion
}
