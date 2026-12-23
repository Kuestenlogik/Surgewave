# SASL Authentication

Simple Authentication and Security Layer for client authentication.

## Supported Mechanisms

| Mechanism | Security | Use Case |
|-----------|----------|----------|
| PLAIN | Low | Development, internal |
| SCRAM-SHA-256 | High | Production |
| SCRAM-SHA-512 | Highest | High security |

## Configuration

### PLAIN

Simple username/password:

```json
{
  "Surgewave": {
    "Security": {
      "SaslEnabled": true,
      "SaslMechanisms": ["PLAIN"],
      "Users": ["admin:admin-secret", "producer:prod-secret", "consumer:cons-secret"]
    }
  }
}
```

### SCRAM-SHA-256 and SCRAM-SHA-512

Salted Challenge Response: the password does not go over the connection. SCRAM-SHA-512 is the same with a longer hash.

```json
{
  "Surgewave": {
    "Security": {
      "SaslEnabled": true,
      "SaslMechanisms": ["SCRAM-SHA-256", "SCRAM-SHA-512"],
      "Users": ["admin:admin-secret"]
    }
  }
}
```

The users of the configuration sign in with every mechanism that is on. Everything after the first colon is the password.

## Client Configuration

### Surgewave.Client

The native protocol has no sign-in yet, and SASL does not keep its clients out. Where every client has to sign in, let
clients reach the broker through a proxy or a network that passes the Kafka protocol only.

### Confluent.Kafka

```csharp
var config = new ProducerConfig
{
    BootstrapServers = "localhost:9092",
    SecurityProtocol = SecurityProtocol.SaslPlaintext,
    SaslMechanism = SaslMechanism.ScramSha256,
    SaslUsername = "app",
    SaslPassword = "app-secret"
};
```

## SASL Handshake

```mermaid
sequenceDiagram
  participant Client
  participant Server
  Client->>Server: SaslHandshake(SCRAM-SHA-256)
  Server-->>Client: SaslHandshake Response
  Client->>Server: SaslAuthenticate(client-first)
  Server-->>Client: SaslAuthenticate(server-first)
  Client->>Server: SaslAuthenticate(client-final)
  Server-->>Client: SaslAuthenticate(success)
```

## User Management

SCRAM users are added, changed and removed while the broker runs, by who has [`alter` on the cluster](acl.md), with the
tools of Kafka:

```bash
kafka-configs.sh --bootstrap-server localhost:9092 --command-config admin.properties \
    --alter --add-config 'SCRAM-SHA-512=[iterations=4096,password=app-secret]' \
    --entity-type users --entity-name app
```

The broker keeps them in memory: after a restart only the users of the configuration are left, and a broker of a cluster
does not tell the others. Users that have to last belong in `Users`, on every broker. For PLAIN, `CredentialsFile` names a
file with one `username:passwordHash:salt` per line instead.

## Anonymous Access

With `SaslEnabled`, a client of the Kafka protocol has to sign in before anything else: until then the broker answers
`ApiVersions` and the sign-in itself, and closes the connection on every other request, with a warning in its log.

To move clients over one after the other, let those that do not sign in through for a while:

```json
{
  "Surgewave": {
    "Security": {
      "SaslEnabled": true,
      "AllowAnonymous": true
    }
  }
}
```

They are `User:anonymous` to the [ACLs](acl.md). The brokers of a cluster do not sign in with one another: they talk over
the replication port, which only they should reach.

## Troubleshooting

### Authentication Failed

```
Error: Authentication failed for user 'app'
```

- Verify username/password
- Check that `Users` holds `username:password`, and that the user was not added to a broker that restarted since
- Ensure mechanism matches

### Unsupported Mechanism

```
Error: Unsupported SASL mechanism
```

- Check `SaslMechanisms` in server config
- Verify client uses supported mechanism

## Best Practices

1. **Use SCRAM** over PLAIN in production
2. **Strong passwords** - Min 16 characters
3. **Separate accounts** - Per application
4. **Audit logins** - Monitor auth events

## Next Steps

- [TLS](tls.md) - Encrypt connections
- [ACL](acl.md) - Access control
