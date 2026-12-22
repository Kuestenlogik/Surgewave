# Several instances of Control

Surgewave Control has a state of its own: the roles and who has them, the alert rules, the notification channels and the
alerts that were sent. One instance keeps it in two files, `data/roles.json` and `data/alerts.json`
(`Surgewave:Roles:StorePath`, `Surgewave:Alerting:StorePath`). Several instances keep it in a topic of the brokers.

## Set it up

Every instance gets the same three settings:

```json
{
  "Surgewave": {
    "SharedState": {
      "BootstrapServers": "broker-1:9092,broker-2:9092,broker-3:9092",
      "Key": "a secret of at least 32 characters",
      "ReplicationFactor": 3
    }
  }
}
```

Give the key as an environment variable, `Surgewave__SharedState__Key`, from where you keep secrets:

```bash
openssl rand -base64 32
```

The first instance creates the topic `__surgewave_control`, compacted and with one partition, and writes into it what it has
in its files. From then on the topic is the state and the files are no longer used. An instance that is added later takes
nothing from its files.

With the Helm chart:

```bash
kubectl create secret generic control-state --from-literal=key="$(openssl rand -base64 32)"
helm upgrade surgewave deployments/helm/surgewave --reuse-values \
  --set control.replicaCount=2 \
  --set control.sharedState.enabled=true \
  --set control.sharedState.existingSecret=control-state
```

One instance benefits as well: its state survives the loss of its disk.

## What to expect

- A change on one instance is on the others within moments. The instance that makes it waits until it is in the topic.
- Two instances that change different roles, assignments, rules or channels at the same time both succeed. Of two changes
  to the same one, the later stays.
- One instance evaluates the alert rules and sends the notifications. The page *Alerts* of the others shows
  *By another instance*. When that instance ends, another takes over, after ten seconds if it ended without a word.
- While no broker can be reached, the roles stay in force as they were last seen, and cannot be changed. The alert that the
  broker is down is still sent.
- An instance that starts while no broker can be reached knows no assigned roles until it has read the topic. Roles from the
  identity provider work.

The instances use the native protocol on the brokers' client port, without TLS and without SASL. If your client port
requires either, keep to one instance.

## What the key protects

Whoever may write to the topic could otherwise make themselves an administrator of Control, and whoever may read it could use
the webhook addresses of the notification channels. The documents are therefore encrypted and authenticated with AES-256-GCM.
A record that was not written with the key is ignored, and the log of Control names its offset.

Three things the key does not hide or prevent:

- The names of roles and users are in the keys of the records, which are not encrypted.
- Somebody with write access can send an old record of the topic again, and so bring back an earlier version of a role or an
  assignment.
- Alerts of the history can be deleted.

So allow the topic to Control alone where ACLs are on. To change the key, stop all instances, delete the topic, and start one
instance with the new key and the files you want it to begin with.

## In front of the instances

- **Sticky sessions.** A page lives in the instance that made it. The load balancer has to send a browser to the same
  instance each time. The service of the Helm chart does that by client address once there is more than one replica; with an
  ingress, use its cookie affinity.
- **Data Protection keys.** With authentication on, an instance can read the sign-in cookie of another only if both have the
  same [ASP.NET Core Data Protection](https://learn.microsoft.com/aspnet/core/security/data-protection/configuration/overview)
  keys. Without them, a user signs in again when the instance changes.
