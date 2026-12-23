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

```csharp
await using var client = await new SurgewaveClientBuilder("localhost:9092")
    .WithSasl(SaslMechanism.ScramSha256, "app", "app-secret")
    .BuildAsync();
```

`SurgewaveNativeClient`, `SurgewaveProducerOptions` and `SurgewaveConsumerOptions` have a property `Sasl` for the same:

```csharp
await using var client = new SurgewaveNativeClient("localhost:9092")
{
    Sasl = SaslOptions.From("SCRAM-SHA-256", "app", "app-secret")
};
```

The client signs in on every connection it opens, to other brokers of the cluster too. When the broker does not take the
user or the mechanism, connecting fails with a `BrokerAuthenticationException` and is not tried again. The native protocol
knows PLAIN and SCRAM, and has no TLS yet: over a network that others can read, use SCRAM.

### The surgewave tool

```bash
export SURGEWAVE_SASL_USERNAME=admin
export SURGEWAVE_SASL_PASSWORD=admin-secret
export SURGEWAVE_SASL_MECHANISM=SCRAM-SHA-256
surgewave topics list
```

`--sasl-username`, `--sasl-password` and `--sasl-mechanism` do the same for one command. Other users of the machine can
read a password on the command line, but not one in a variable.

### Connect, Streams and the others

| What | Where its user is set |
|------|-----------------------|
| Connect in the broker, and the standalone worker | [`Surgewave:Connect:SaslUsername`](../reference/config-reference.md#surgewaveconnect), `SaslPassword`, `SaslMechanism` |
| Surgewave Streams | `StreamsConfig.Sasl` |
| Linq queries | `SurgewaveQueryOptions.Sasl` |
| Gateway | `SaslUsername`, `SaslPassword`, `SaslMechanism` of each entry in `Gateway:Clusters` |
| Edge | `SaslUsername`, `SaslPassword`, `SaslMechanism` beside `CloudBrokerAddress` |
| Control, shared state | [`Surgewave:SharedState:SaslUsername`](../reference/config-reference.md#surgewavesharedstate-surgewave-control), `SaslPassword`, `SaslMechanism` |
| Control, connector marketplace | `Surgewave:SaslUsername`, `Surgewave:SaslPassword`, `Surgewave:SaslMechanism` |

With ACLs, each of these users needs the [rights](acl.md#what-is-checked) to what it does.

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

`ScramCredentialsFile` is where the broker keeps them, without the passwords; without it only the users of the
configuration are left after a restart. The broker creates the file, reads it at its start, and refuses a change it cannot
write there. A user that is in `Users` as well has the password that was set last while the broker ran; removed, it is back
after a restart, for as long as `Users` names it. A broker of a cluster does not tell the others: make the change on each. For PLAIN, `CredentialsFile` names a
file with one `username:passwordHash:salt` per line instead.

## Anonymous Access

With `SaslEnabled`, a client has to sign in before anything else. Until then the broker answers a client of the Kafka
protocol `ApiVersions` and the sign-in itself, and closes the connection on every other request, with a warning in its
log. A client of the native protocol it answers `Ping` and the sign-in, and everything else with `AuthenticationFailed`.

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
