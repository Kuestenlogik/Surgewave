# ACL Authorization

Access Control Lists for resource authorization.

## Overview

ACLs control:
- **Who** (principal) can perform
- **What** (operation) on
- **Which** (resource)

## Configuration

```json
{
  "Surgewave": {
    "Security": {
      "AclEnabled": true,
      "SuperUsers": ["User:admin"],
      "AclFile": "/data/surgewave/acls.txt",
      "AllowIfNoAclFound": false
    }
  }
}
```

`AclFile` is where the ACLs are kept; without it they are gone after a restart. The broker reads it at its start and writes
it whenever an ACL is added or removed, one ACL per line, so the first rights can be put there before the broker runs:

```
# principal|host|resource type|pattern type|resource name|operation|permission
User:shop|*|Topic|Prefixed|orders.|Write|Allow
User:billing|*|Group|Literal|billing|Read|Allow
```

In a name, the broker writes `|` as `%7C` and `%` as `%25`, and reads them so; a resource name or pattern may have a `|` as
it is. Where the file cannot be written, the answer to the change says so: it is in effect until the restart.

A client that did not sign in is `User:anonymous`. Without SASL that is every client. With SASL, the broker answers it
only where [`AllowAnonymous`](sasl.md#anonymous-access) says so.

## What is checked

Every request of the Kafka protocol and of the native protocol is held against the ACLs before it is carried out. What a client lacks the right to is
answered with the error code of the resource (`TOPIC_AUTHORIZATION_FAILED`, `GROUP_AUTHORIZATION_FAILED`,
`TRANSACTIONAL_ID_AUTHORIZATION_FAILED`, `CLUSTER_AUTHORIZATION_FAILED`), and the broker logs the refusal. A request that
names several topics is carried out for those the client has the right to. Lists of topics, groups and transactions
leave out what the client may not describe.

| To | Right |
|----|-------|
| Produce | `write` on the topic |
| Produce in a transaction | also `write` on the transactional id |
| Consume in a group | `read` on the topic, `read` on the group |
| Commit offsets in a transaction | `write` on the transactional id, `read` on the group and the topic |
| See a topic, ask for its offsets | `describe` on the topic |
| See a group and its offsets | `describe` on the group |
| Create a topic, also by writing to a missing one | `create` on the cluster or on the topic |
| Add partitions to a topic | `alter` on the topic |
| Delete a topic or its records | `delete` on the topic |
| Delete a group | `delete` on the group |
| Delete the offsets of a group | `delete` on the group, `read` on the topic |
| See the configuration of a topic or a group | `describe-configs` on it |
| Change the configuration of a topic or a group | `alter-configs` on it |
| See or change the configuration of a broker, or client quotas | `describe-configs`, `alter-configs` on the cluster |
| List ACLs, SCRAM users, log directories, reassignments | `describe` on the cluster |
| Change ACLs, SCRAM users, leaders, reassignments, features | `alter` on the cluster |
| Make a delegation token for another principal | `alter` on the cluster |
| What brokers ask of one another | `cluster-action` on the cluster |

- `read`, `write`, `delete` and `alter` on a resource include `describe` on it, and `alter-configs` includes
  `describe-configs`, when an ACL allows them. An ACL that denies covers the operation it names and no other.
- An idempotent producer without a transactional id takes no right beyond `write` on its topics.

> [!WARNING]
> The replication port is for brokers: it checks no client, so no client may reach it.

### In the native protocol

The Surgewave client and the `surgewave` tool speak the native protocol. The rights are those of the table above, with
these differences:

- A request is carried out as a whole or not at all, and refused with `AuthorizationFailed`, or `GroupAuthorizationFailed`
  for a group.
- A key-value bucket is the topic `_kv_<bucket>`, an object store the topic `_kv__obj_<store>`: `read` on it to get,
  list and watch, `write` to put and delete, `create` to make the bucket. Emptying a bucket is `write`, deleting it `delete`.
- Schemas are for everyone who may connect to read. To register one takes `write`, to delete one `delete`, and to set its
  compatibility `alter-configs`, each on a `topic` with the name of the subject. A prefixed ACL for `orders` covers the
  subject `orders-value` as well. The compatibility of all subjects is `alter-configs` on the cluster.
- Connectors and plugins take `describe` on the cluster to be listed, `describe-configs` to show a connector's
  configuration, and `alter` for everything else.

## CLI Usage

### List ACLs

```bash
surgewave acls list
surgewave acls list --principal User:alice
surgewave acls list --resource-type topic --resource my-topic
```

### Add ACL

```bash
# Allow user to read from topic
surgewave acls add \
    --principal User:alice \
    --resource-type topic \
    --resource my-topic \
    --operation read \
    --permission allow

# Allow user to produce to all topics
surgewave acls add \
    --principal User:producer \
    --resource-type topic \
    --resource "*" \
    --operation write \
    --permission allow

# Allow consumer group access
surgewave acls add \
    --principal User:consumer \
    --resource-type group \
    --resource my-group \
    --operation read \
    --permission allow
```

### Remove ACL

```bash
surgewave acls remove \
    --principal User:alice \
    --resource-type topic \
    --resource my-topic
```

## Resource Types

| Type | Description |
|------|-------------|
| `topic` | Topic access |
| `group` | Consumer group |
| `cluster` | Cluster operations |
| `transactional-id` | Transaction access |

## Operations

| Operation | Resources | Description |
|-----------|-----------|-------------|
| `read` | topic, group | Consume/fetch |
| `write` | topic | Produce |
| `create` | topic, cluster | Create topics |
| `delete` | topic, group | Delete |
| `alter` | topic, cluster | Add partitions, change ACLs and the cluster |
| `describe` | all | View metadata |
| `describe-configs` | topic, group, cluster | View configuration |
| `alter-configs` | topic, group, cluster | Change configuration |
| `cluster-action` | cluster | What brokers ask of one another |
| `all` | all | All operations |

## Pattern Types

### Literal

Exact match:

```bash
surgewave acls add \
    --principal User:app \
    --resource-type topic \
    --resource orders \
    --pattern-type literal \
    --operation read
```

### Prefixed

Prefix match:

```bash
surgewave acls add \
    --principal User:app \
    --resource-type topic \
    --resource "app." \
    --pattern-type prefixed \
    --operation all
```

Matches: `app.orders`, `app.events`, `app.logs`

## Host Patterns

`--host` restricts an ACL to where the client connects from. It is `*` for any host (the default), an IP address, or a
network in CIDR notation (KIP-1276), which is what holds where addresses rotate:

```bash
surgewave acls add \
    --principal User:app \
    --resource-type topic \
    --resource orders \
    --operation read \
    --host 10.0.0.0/8
```

- The whole range counts, its first and last address included: `10.0.0.0/8` allows `10.1.2.3` and not `11.0.0.1`.
- IPv6 networks work the same way (`fd00::/8`). A client whose IPv4 address arrives in its IPv6 form
  (`::ffff:10.1.2.3`) is held against the IPv4 pattern.
- An ACL whose network cannot be read is refused when it is created. One that reached the ACL file by another way fails
  closed: an allowing rule applies to nobody, a denying one to everybody.

## Common Patterns

### Producer

```bash
# Write to specific topics
surgewave acls add --principal User:producer \
    --resource-type topic --resource orders \
    --operation write
```

### Consumer

```bash
# Read from topics
surgewave acls add --principal User:consumer \
    --resource-type topic --resource orders \
    --operation read

# Consumer group
surgewave acls add --principal User:consumer \
    --resource-type group --resource order-processors \
    --operation read
```

### Admin

```bash
# Create topics
surgewave acls add --principal User:admin \
    --resource-type cluster --resource kafka-cluster \
    --operation create

# Change the configuration of every topic
surgewave acls add --principal User:admin \
    --resource-type topic --resource "*" \
    --operation alter-configs
```

### Transactional Producer

```bash
surgewave acls add --principal User:tx-producer \
    --resource-type transactional-id --resource my-tx-id \
    --operation write
```

## Super Users

Super users bypass all ACL checks:

```json
{
  "Surgewave": {
    "Security": {
      "SuperUsers": ["User:admin", "User:root"]
    }
  }
}
```

## API Access

### Create ACLs

```csharp
var entries = new List<AclEntry>
{
    new()
    {
        ResourceType = AclResourceType.Topic,
        ResourceName = "my-topic",
        PatternType = AclPatternType.Literal,
        Principal = "User:alice",
        Host = "*",
        Operation = AclOperation.Read,
        Permission = AclPermission.Allow
    }
};

await client.Admin.CreateAclsAsync(entries);
```

### Describe ACLs

```csharp
var result = await client.Admin.DescribeAclsAsync(
    resourceType: AclResourceType.Topic,
    resourceName: "my-topic");
```

## Authorization Flow

```
Request arrives
    ↓
Is user super user? → Yes → Allow
    ↓ No
Find matching ACLs
    ↓
Any DENY ACL matches? → Yes → Deny
    ↓ No
Any ALLOW ACL matches? → Yes → Allow
    ↓ No
AllowIfNoAclFound (false: Deny)
```

## Best Practices

1. **Principle of least privilege** - Grant minimum required
2. **Use prefixes** - Group resources by application
3. **Super users sparingly** - Only for admin tasks
4. **Audit regularly** - Review ACL changes
5. **Deny by default** - Explicit allows only

## Next Steps

- [Clustering](../clustering/index.md) - Multi-broker security
- [Monitoring](../monitoring/index.md) - Security metrics
