# Helm Chart

Deploy Surgewave using the Helm chart in `deployments/helm/surgewave`.

## Installation

```bash
helm install surgewave ./deployments/helm/surgewave \
  --namespace surgewave --create-namespace
kubectl rollout status -n surgewave statefulset/surgewave
```

This installs three brokers and the Control UI. Kubernetes 1.28 or later is required: the broker id
is the pod's ordinal, which the chart reads from the `apps.kubernetes.io/pod-index` label.

## What the chart sets up

- A **StatefulSet** with `podManagementPolicy: Parallel`. A broker is ready only once it has caught
  up with the metadata log, which takes a majority of the brokers; with the default `OrderedReady` the
  first pod would never become ready and the second would never start. Updates still replace one pod
  at a time.
- A **headless service** with `publishNotReadyAddresses: true`, through which the brokers find each
  other before they are ready, and a **client service** that routes to ready brokers only. Both
  carry the client port and the broker's two HTTP ports, see [Ports](#ports).
- Per pod: `Surgewave__BrokerId` (the ordinal) and `Surgewave__Host`, the pod's DNS name
  `<pod>.<release>-headless.<namespace>.svc.<clusterDomain>`, which clients and the other brokers are
  told.
- For all pods: `ClusterNodes` and `ControllerQuorumVoters`, generated for `broker.replicaCount`
  brokers. Every broker votes.
- A **startup probe** and a **liveness probe** on `/health/live`, a **readiness probe** on
  `/health/ready`. Liveness never fails for want of a quorum; a broker that waits for its peers is not
  restarted.
- A **PodDisruptionBudget** with `maxUnavailable: 1`.
- The **Control UI**, pointed at the brokers' REST endpoint through the client service.

[Kubernetes Deployment](kubernetes.md) explains each of these.

## Configuration

The values that matter for a cluster; `values.yaml` lists all of them.

```yaml
broker:
  replicaCount: 3
  image:
    repository: ghcr.io/kuestenlogik/surgewave-broker
    tag: ""            # the chart's appVersion
  storage:
    size: 10Gi
    storageClassName: ""   # the cluster's default
  ports:
    kafka: 9092
    grpc: 9093         # REST, /health, /metrics; with TLS gRPC as well
    grpcHttp2: 9094    # gRPC; with TLS REST as well
    replication: 10092
  config:
    defaultPartitions: 3
    defaultReplicationFactor: 3
    minInsyncReplicas: 2

clusterDomain: cluster.local

startupProbe:
  periodSeconds: 5
  timeoutSeconds: 3
  failureThreshold: 60

podDisruptionBudget:
  enabled: true
  maxUnavailable: 1
```

### Ports

The broker has two HTTP endpoints, and the chart binds both, names both as container ports and
carries both on the headless service, the client service and, with `service.external.enabled`, the
external one.

| Value | Port name | Default | Without TLS, as installed | With TLS |
|-------|-----------|---------|---------------------------|----------|
| `broker.ports.grpc` | `grpc` | 9093 | REST, `/health`, `/metrics` over HTTP/1.1 | gRPC and REST over HTTPS |
| `broker.ports.grpcHttp2` | `grpc-http2` | 9094 | gRPC over HTTP/2 | gRPC and REST over HTTPS |

A cleartext endpoint serves HTTP/2, which gRPC needs, or HTTP/1.1, so without TLS the two are two
ports: a gRPC client in the cluster connects to `http://<release>:9094`, and REST clients, the
probes, the ServiceMonitor and the Control UI use port 9093.

`security.tls.http.enabled` with a TLS secret in `security.tls.certSecret` switches the endpoints,
the probes, the ServiceMonitor and the Control UI to HTTPS; see
[TLS on Kubernetes](tls.md#on-kubernetes).

### Clients outside the cluster

`service.external.enabled` gives every broker a second client listener, whose clients are told the
broker's address outside the cluster, and a service of its own; the clients inside are told the pod
names as before. The address is the node's with `service.external.type=NodePort`, a name with the broker
id in it (`service.external.advertisedHost=broker-{id}.example.com`), or one per load balancer
(`service.external.advertisedHosts`). The [chart's README](https://github.com/Kuestenlogik/Surgewave/blob/main/deployments/helm/surgewave/README.md#clients-outside-the-cluster)
has the commands and all values;
[Listeners for clients of different networks](../setup/configuration.md#listeners-for-clients-of-different-networks)
explains the listener.

### Startup probe

The broker binds its HTTP endpoint a few seconds after its process starts, whether or not it finds
another broker. `startupProbe.periodSeconds × failureThreshold` (five minutes by default) has to
cover that start; raise it for pods with a small CPU limit rather than lowering it.

### Number of brokers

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

### Kafka Connect

`connect.enabled` turns on the Connect worker embedded in each broker. The worker starts once its
broker accepts clients, and the broker's readiness does not wait for it. Each worker reads and
writes its stores through its own broker: with more than one broker, only the worker on the broker
that leads the partitions of `surgewave-connect-configs` and `_surgewave-pipelines` has the stored
connectors and pipelines; on the others it starts without them and answers a change to a pipeline
with 500.

## Custom Values

### Production

```yaml
# prod-values.yaml
broker:
  replicaCount: 3
  resources:
    requests:
      cpu: "2"
      memory: 4Gi
    limits:
      cpu: "4"
      memory: 8Gi
  storage:
    size: 100Gi
    storageClassName: fast-ssd

antiAffinity: hard

monitoring:
  serviceMonitor:
    enabled: true
```

```bash
helm install surgewave ./deployments/helm/surgewave -f prod-values.yaml \
  --namespace surgewave --create-namespace
```

### Development

```yaml
# dev-values.yaml
broker:
  replicaCount: 1
  resources:
    requests:
      cpu: 250m
      memory: 512Mi
  storage:
    size: 5Gi
  config:
    defaultReplicationFactor: 1
    minInsyncReplicas: 1

podDisruptionBudget:
  enabled: false
```

A single broker is its own quorum and is ready alone.

## Upgrade

```bash
# Upgrade with new values
helm upgrade surgewave ./deployments/helm/surgewave -f prod-values.yaml -n surgewave

# Another broker version: one pod at a time, each ready before the next
helm upgrade surgewave ./deployments/helm/surgewave --set broker.image.tag=0.6.1 -n surgewave
kubectl rollout status -n surgewave statefulset/surgewave
```

## Uninstall

```bash
helm uninstall surgewave -n surgewave

# The volume claims stay; delete them to delete the data
kubectl delete pvc -n surgewave -l app.kubernetes.io/name=surgewave
```

## Chart Structure

```
surgewave/
├── Chart.yaml
├── values.yaml
├── templates/
│   ├── _helpers.tpl
│   ├── broker-configmap.yaml
│   ├── broker-service.yaml
│   ├── broker-statefulset.yaml
│   ├── control-deployment.yaml
│   ├── control-ingress.yaml
│   ├── control-service.yaml
│   ├── pdb.yaml
│   ├── rbac.yaml
│   ├── serviceaccount.yaml
│   └── servicemonitor.yaml
└── README.md
```

## Next Steps

- [Monitoring](../monitoring/index.md) - Observability
- [Security](../security/index.md) - Enable security
