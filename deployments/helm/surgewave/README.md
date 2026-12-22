# Surgewave Helm Chart

Deploy Kuestenlogik.Surgewave -- a high-performance, Kafka-compatible event streaming platform -- on Kubernetes.

## Quick Start

```bash
# Install a 3-broker cluster
helm install surgewave deployments/helm/surgewave/ \
  --namespace surgewave \
  --create-namespace

# Or use the install script
./deployments/scripts/install.sh --replicas 3 --namespace surgewave
```

Kubernetes 1.28 or later is required: the broker id is the pod's ordinal, read from the
`apps.kubernetes.io/pod-index` label.

## How the cluster forms

A broker is ready — `/health/ready` answers 200, clients are answered — only once it has caught up
with the metadata log. That takes a leader, and a leader takes a majority of the brokers: of three,
the first one alone is live and not ready; as soon as a second one runs, both are ready; the third
starts or rejoins at any time. The chart is built around that:

| What | Why |
|------|-----|
| `podManagementPolicy: Parallel` | With `OrderedReady` the first pod would never become ready and the second would never start. Updates still replace one pod at a time. |
| Headless service with `publishNotReadyAddresses: true` | The brokers find each other by pod DNS name before they are ready. |
| `Surgewave__BrokerId` from the pod ordinal, `Surgewave__Host` = `<pod>.<release>-headless.<namespace>.svc.<clusterDomain>` | A numeric id and a stable name per pod; the name is what clients and the other brokers are told. The listener binds every interface (`Surgewave__BindAddress`). |
| `ClusterNodes` and `ControllerQuorumVoters` generated for `broker.replicaCount` | The same two lists on every broker; every broker votes. |
| Startup and liveness probe on `/health/live`, readiness probe on `/health/ready` | Liveness never fails for want of a quorum, so a broker that waits for its peers is not restarted; a broker that is not ready is only taken out of the client service. |
| PodDisruptionBudget, `maxUnavailable: 1` | Two of three brokers keep the quorum. |

The broker binds its HTTP endpoint a few seconds after its process starts, whether or not it finds
another broker, and is ready once a majority of the brokers runs.
`startupProbe.periodSeconds × failureThreshold` has to cover the start; raise it for pods with a
small CPU limit.

Clients in the cluster bootstrap from the client service (`<release>:9092`) and are then told the
pod names. For clients outside of it see [Clients outside the cluster](#clients-outside-the-cluster).

The broker's two HTTP endpoints are on the headless, the client and the external service as well.
They are served without TLS unless `security.tls.http.enabled` is set, and a cleartext endpoint serves HTTP/2, which gRPC needs, or HTTP/1.1:
gRPC is on `<release>:9094` (`broker.ports.grpcHttp2`), and REST, `/health` and `/metrics` are on
`<release>:9093` (`broker.ports.grpc`), which the probes, the ServiceMonitor and the Control UI use.

## Clients outside the cluster

A client connects to every broker itself, so each broker needs an address of its own outside, and has to
tell it to the clients that come from there. `service.external.enabled` gives each broker a second
listener, `EXTERNAL`, and a service `<release>-external-<id>`, with `<release>-external` in front of
all of them to bootstrap from. Clients inside the cluster are told the pod names as before.

```bash
# Node ports: broker <id> is on port 31092 + <id> of the node its pod runs on
helm upgrade surgewave deployments/helm/surgewave --namespace surgewave --reset-then-reuse-values \
  --set service.external.enabled=true --set service.external.type=NodePort

# A load balancer per broker, with DNS names kept by external-dns; bootstrap from broker-bootstrap.example.com
helm upgrade surgewave deployments/helm/surgewave --namespace surgewave --reset-then-reuse-values \
  --set service.external.enabled=true \
  --set 'service.external.advertisedHost=broker-{id}.example.com' \
  --set 'service.external.annotations.external-dns\.alpha\.kubernetes\.io/hostname=broker-{id}.example.com'
```

Without DNS names it takes two steps: `service.external.enabled=true` creates the load balancers, and
once they have their addresses these are set, in the order of the broker ids, with
`--set 'service.external.advertisedHosts={203.0.113.10,203.0.113.11,203.0.113.12}'`. Until then the
brokers have no such listener and tell every client the pod names.

| Parameter | Description | Default |
|-----------|-------------|---------|
| `service.external.enabled` | A listener and services for clients outside the cluster | `false` |
| `service.external.type` | `LoadBalancer` or `NodePort` | `LoadBalancer` |
| `service.external.port` | Client port of the load balancers | `9092` |
| `service.external.advertisedHost` | Name of a broker outside, `{id}` being its id. Empty with `NodePort`: the address of the pod's node | `""` |
| `service.external.advertisedHosts` | One address per broker instead, in the order of their ids | `[]` |
| `service.external.nodePort` | Node port of broker 0; broker `<id>` is on this plus its id | `31092` |
| `service.external.annotations` | Of all these services; `{id}` is the broker id, `bootstrap` on `<release>-external` | `{}` |

`security.tls.enabled` and `security.sasl.enabled` hold for both listeners. A certificate has to name
the addresses outside as well.

## Configuration

All configuration is done via `values.yaml` or `--set` flags.

### Broker

| Parameter | Description | Default |
|-----------|-------------|---------|
| `broker.replicaCount` | Number of brokers, see [Number of brokers](#number-of-brokers) | `3` |
| `broker.initialVoters` | Number of brokers the cluster was formed with; empty is read from the installed release | `""` |
| `broker.confirmRemoval` | The brokers a smaller `replicaCount` takes away hold no partitions and no vote | `false` |
| `broker.image.repository` | Broker image repository | `ghcr.io/kuestenlogik/surgewave-broker` |
| `broker.image.tag` | Broker image tag; empty is the chart's `appVersion` | `""` |
| `broker.resources.requests.cpu` | CPU request | `500m` |
| `broker.resources.requests.memory` | Memory request | `1Gi` |
| `broker.resources.limits.cpu` | CPU limit | `2` |
| `broker.resources.limits.memory` | Memory limit | `4Gi` |
| `broker.storage.size` | PVC size per broker | `10Gi` |
| `broker.storage.storageClassName` | Storage class (empty = default) | `""` |
| `broker.ports.kafka` | Client port (native protocol, Kafka with the plugin) | `9092` |
| `broker.ports.grpc` | REST port; also `/health` and `/metrics`, and gRPC with TLS | `9093` |
| `broker.ports.grpcHttp2` | gRPC port (HTTP/2); also REST with TLS | `9094` |
| `broker.ports.replication` | Inter-broker port | `10092` |
| `broker.ports.external` | Port of the listener for clients outside the cluster, see [above](#clients-outside-the-cluster) | `19092` |
| `broker.ports.mqtt` | MQTT protocol port | `1883` |
| `broker.config.autoTopicCreation` | Auto-create topics | `true` |
| `broker.config.defaultPartitions` | Default partitions per topic | `3` |
| `broker.config.defaultReplicationFactor` | Default replication factor | `3` |
| `broker.config.minInsyncReplicas` | Minimum in-sync replicas for a write | `2` |
| `broker.config.logRetentionHours` | Log retention (hours) | `168` |
| `clusterDomain` | The cluster's DNS domain, part of the name each broker is told | `cluster.local` |

### Probes and disruption

| Parameter | Description | Default |
|-----------|-------------|---------|
| `startupProbe.periodSeconds` / `failureThreshold` | How long a broker may take to bind its HTTP endpoint | `5` / `60` |
| `livenessProbe.periodSeconds` / `failureThreshold` | `/health/live` | `10` / `3` |
| `readinessProbe.periodSeconds` / `failureThreshold` | `/health/ready` | `5` / `3` |
| `podDisruptionBudget.enabled` | Create a PodDisruptionBudget | `true` |
| `podDisruptionBudget.maxUnavailable` | Brokers that may be down through a voluntary disruption | `1` |

### Control UI

| Parameter | Description | Default |
|-----------|-------------|---------|
| `control.enabled` | Deploy the Control UI | `true` |
| `control.image.repository` | Control UI image repository | `ghcr.io/kuestenlogik/surgewave-control` |
| `control.image.tag` | Control UI image tag; empty is the chart's `appVersion` | `""` |
| `control.replicaCount` | Control UI replicas | `1` |
| `control.sharedState.enabled` | Keep roles and alert rules in a topic of the brokers, for several replicas | `false` |
| `control.sharedState.existingSecret` | Secret with the entry `key`, at least 32 characters, that encrypts the topic | `""` |
| `control.sharedState.topic` | The topic | `__surgewave_control` |
| `control.port` | Control UI HTTP port | `5050` |
| `control.ingress.enabled` | Create Ingress for Control UI | `false` |
| `control.ingress.hostname` | Ingress hostname | `surgewave.local` |

### Features

| Parameter | Description | Default |
|-----------|-------------|---------|
| `schemaRegistry.enabled` | Enable Schema Registry | `true` |
| `connect.enabled` | Enable the Connect worker embedded in the brokers. One broker runs the connectors and pipelines, the others pass requests on to it, and another takes over when it fails | `false` |
| `features.mqtt.enabled` | Enable MQTT protocol | `false` |
| `features.graphql.enabled` | Enable GraphQL API | `false` |
| `features.mcp.enabled` | Enable the MCP server for AI agents | `false` |
| `features.dataMesh.enabled` | Enable Data Mesh | `false` |
| `features.multiTenancy.enabled` | Enable Multi-Tenancy | `false` |

### Security

| Parameter | Description | Default |
|-----------|-------------|---------|
| `security.tls.certSecret` | Kubernetes TLS secret with the brokers' certificate | `""` |
| `security.tls.caKey` | Key of that secret with a private certificate authority, `ca.crt` with cert-manager | `""` |
| `security.tls.http.enabled` | REST, gRPC, health and metrics over HTTPS; needs `certSecret` | `false` |
| `security.tls.enabled` | TLS on the listener of the Kafka and the native protocol | `false` |
| `security.sasl.enabled` | Enable SASL authentication | `false` |
| `security.rbac.create` | Create RBAC resources | `true` |

### Monitoring

| Parameter | Description | Default |
|-----------|-------------|---------|
| `monitoring.enabled` | Enable metrics endpoint | `true` |
| `monitoring.serviceMonitor.enabled` | Create Prometheus ServiceMonitor | `false` |
| `monitoring.serviceMonitor.interval` | Scrape interval | `30s` |

## Examples

### Production Cluster

```bash
helm install surgewave deployments/helm/surgewave/ \
  --namespace surgewave \
  --create-namespace \
  --set broker.resources.requests.cpu=2 \
  --set broker.resources.requests.memory=4Gi \
  --set broker.resources.limits.cpu=4 \
  --set broker.resources.limits.memory=8Gi \
  --set broker.storage.size=100Gi \
  --set antiAffinity=hard \
  --set monitoring.serviceMonitor.enabled=true
```

### With Custom Values File

```yaml
# production-values.yaml
broker:
  replicaCount: 3
  resources:
    requests:
      cpu: "2"
      memory: "4Gi"
    limits:
      cpu: "4"
      memory: "8Gi"
  storage:
    size: 100Gi
    storageClassName: ssd

control:
  ingress:
    enabled: true
    hostname: surgewave.example.com
    annotations:
      cert-manager.io/cluster-issuer: letsencrypt-prod
    tls:
      - secretName: surgewave-control-tls
        hosts:
          - surgewave.example.com

monitoring:
  serviceMonitor:
    enabled: true

security:
  tls:
    certSecret: surgewave-tls   # names surgewave.surgewave.svc and *.surgewave-headless.surgewave.svc.cluster.local
    caKey: ca.crt
    enabled: true
    http:
      enabled: true
```

```bash
helm install surgewave deployments/helm/surgewave/ -f production-values.yaml --namespace surgewave --create-namespace
```

### Development (Single Broker)

```bash
helm install surgewave-dev deployments/helm/surgewave/ \
  --namespace surgewave-dev \
  --create-namespace \
  --set broker.replicaCount=1 \
  --set broker.config.defaultReplicationFactor=1 \
  --set broker.config.minInsyncReplicas=1 \
  --set broker.resources.requests.cpu=250m \
  --set broker.resources.requests.memory=512Mi \
  --set broker.storage.size=5Gi \
  --set podDisruptionBudget.enabled=false
```

A single broker is its own quorum and is ready alone; the chart then sets no `ClusterNodes` and no
`ControllerQuorumVoters`.

### With MQTT and GraphQL

```bash
helm install surgewave deployments/helm/surgewave/ \
  --namespace surgewave \
  --create-namespace \
  --set features.mqtt.enabled=true \
  --set features.graphql.enabled=true
```

## Number of brokers

`broker.replicaCount` brokers form a new cluster, and every one of them votes on metadata; use an odd
number.

**More brokers.** Raise the number on the running release. The new brokers join, hold replicas of new
topics, and follow the metadata log without a vote; the others restart one at a time. Then give them
their votes, one after the other, and move partitions to them:

```bash
helm upgrade surgewave deployments/helm/surgewave --namespace surgewave \
  --reset-then-reuse-values --set broker.replicaCount=5 --wait
surgewave cluster raft add-voter 3 --broker-url http://surgewave.surgewave.svc:9093
surgewave cluster raft add-voter 4 --broker-url http://surgewave.surgewave.svc:9093
```

The upgrade keeps `ControllerQuorumVoters` as it was: from the start of the cluster on the metadata log
says who votes, and brokers restarted with other voters would let two halves each elect a leader. The
chart reads the number from the installed ConfigMap. Tools that render it without the cluster, Argo CD
or `helm template`, need it said: set `broker.initialVoters` to the number the cluster was formed with.

**Fewer brokers.** The brokers with the highest numbers go. Move their partitions to the others, take
their votes (`surgewave cluster raft remove-voter 4`), and only then lower the number, with
`broker.confirmRemoval=true`; without it the chart refuses. Topics that have more replicas than brokers
are left cannot get all of them.

`kubectl scale` alone adds no broker to the lists of the others and is undone by the next upgrade.

## Upgrading

```bash
# Rolling upgrade: one broker at a time, each ready before the next
# --reset-then-reuse-values keeps what the release was installed with; without it every value
# that is not named, the number of brokers among them, is the default again
helm upgrade surgewave deployments/helm/surgewave/ --reset-then-reuse-values \
  --set broker.image.tag=0.6.1

# Or use the upgrade script
./deployments/scripts/upgrade.sh --set broker.image.tag=0.6.1
```

## Uninstalling

```bash
# Remove release (keeps PVCs)
helm uninstall surgewave -n surgewave

# Remove release and PVCs
./deployments/scripts/uninstall.sh --delete-pvcs

# Remove namespace
kubectl delete namespace surgewave
```

## Architecture

```
                    +-------------------+
                    |  Control UI       |
                    |  (Deployment)     |
                    +--------+----------+
                             |
                    +--------+----------+
                    |  Control Service  |
                    |  (ClusterIP)      |
                    +-------------------+

+---------------------------------------------------+
|              Client Service (ClusterIP)            |
+---------------------------------------------------+
                         |
+---------------------------------------------------+
|            Headless Service (DNS)                  |
+---------------------------------------------------+
     |              |              |
+----+----+   +-----+---+   +-----+---+
| surgewave-0 |   | surgewave-1 |   | surgewave-2 |
| (PVC)   |   | (PVC)   |   | (PVC)   |
+---------+   +---------+   +---------+
     StatefulSet (Raft Consensus)
```
