# Docker Deployment

Deploy Surgewave using Docker containers.

The broker image is `ghcr.io/kuestenlogik/surgewave-broker` (also `kuestenlogik/surgewave-broker` on
Docker Hub). The Compose files under `deployments/docker/` are the reference; this page explains what
they set and why.

## What the image starts with

The image starts without any configuration:

```bash
docker run -d -p 9092:9092 -p 9093:9093 -p 9094:9094 -v surgewave-data:/app/data ghcr.io/kuestenlogik/surgewave-broker:0.6.0
```

That is one broker, its own quorum, which a client on the Docker host reaches on `localhost:9092`
over the Kafka wire protocol and the native protocol, on `http://localhost:9093` over REST and on
`http://localhost:9094` over gRPC.

| The image | What it means |
|-----------|---------------|
| holds the Kafka protocol plugin in `/app/plugins` | The broker speaks Kafka and the native protocol on port 9092. `/app/plugins` is what the image ships and is replaced with it; do not mount a volume over it. Plugins you install go to `/app/data/plugins`, which the broker searches after it. |
| runs as uid 1654, the unprivileged user of the .NET images | No `user:` is needed. `/app/data`, `/app/data/raft`, `/app/data/plugins` and `/app/logs` exist in the image and belong to that user, and a fresh named volume mounted on one of them takes that owner. A volume mounted on any other path belongs to root, and a bind-mounted host directory keeps the owner it has on the host: make it writable for uid 1654. A volume an earlier deployment wrote as root is given to that user once, see [A volume written as root](#a-volume-written-as-root). |
| sets nothing about TLS | `appsettings.json` switches TLS off (`Surgewave:GrpcUseTls`), which an image without a certificate needs: REST, `/health` and `/metrics` are served in cleartext on port 9093 and gRPC on port 9094, and the broker says so in a warning at every start. To serve them over HTTPS, set `Surgewave__GrpcUseTls=true` and a certificate, as environment variables or in a mounted `appsettings.Production.json`: see [TLS in the container image](tls.md#in-the-container-image). |
| keeps `Surgewave__Host` at `localhost` | The listener binds every interface, and clients are told `localhost:9092`. That suits a client on the Docker host with the port published. |

## A volume written as root

Before 0.6.0 the Compose files ran the broker as root (`user: "0:0"`), and a named volume written
that way belongs to root. The image's user cannot write to it, and the broker ends its start with

```
The data directory '/app/data' is not writable for user 'app': Access to the path '/app/data/.write-probe-…' is denied. …
```

Give the volume to uid 1654 once, with the broker stopped. The image holds `chown`:

```bash
docker run --rm --user 0 --entrypoint chown -v surgewave-data:/app/data \
  ghcr.io/kuestenlogik/surgewave-broker:0.6.0 -R 1654 /app/data
```

A volume mounted on `/app/logs` is given the same way.

## What a broker in a network of containers needs

A client in another container is told `localhost` too and then looks for the broker in its own
container. A broker that other containers use says its name:

| Setting | Value | Why |
|---------|-------|-----|
| `Surgewave__Host` | the container's DNS name, e.g. `surgewave-1` | The name clients and the other brokers are told to connect to. |
| `Surgewave__BindAddress` | `0.0.0.0` | The address the client listener binds. Without it the listener binds `Host`, which then has to be an IP address or `localhost`. |

A client on the Docker host does not know that name. It gets a listener of its own, on another port, which tells it
`localhost`, as both Compose files have it:

```yaml
environment:
  Surgewave__Listeners__0__Name: EXTERNAL
  Surgewave__Listeners__0__Port: 19092
  Surgewave__Listeners__0__AdvertisedHost: localhost
```

See [Listeners for clients of different networks](../setup/configuration.md#listeners-for-clients-of-different-networks).

## Single broker

`deployments/docker/docker-compose.yml`:

```bash
docker compose -f deployments/docker/docker-compose.yml up -d --wait surgewave-broker
```

A single broker is its own quorum and is ready alone. The file publishes the image's ports as they
are: 9092 for the Kafka wire protocol and the native protocol, 9093 for REST, `/health` and
`/metrics`, 9094 for gRPC. Clients on the Docker host use `localhost:19092`, clients in the Compose
network `surgewave-broker:9092`.

Without a service name the command starts the Control UI on port 5050 as well. The file holds three more
services under the profile `local`, whose images no release publishes; its header says how to build
them:

| Service | Port | The broker is named in |
|---------|------|------------------------|
| Gateway | 8082; HTTPS on 8443 with `Kestrel__Endpoints__Https__Certificate__Path` | `Gateway__Clusters__<cluster>__BrokerHost` and `__BrokerPort` |
| Connect worker | 8083 on this machine alone, or `ASPNETCORE_URLS` | `Surgewave__Connect__BootstrapServers` |
| Marketplace | 8081 | - |

## 3-node cluster

`deployments/docker/docker-compose.cluster.yml`:

```bash
docker compose -f deployments/docker/docker-compose.cluster.yml up -d --wait
```

Every broker carries the same two lists and its own id and name:

```yaml
environment:
  Surgewave__BrokerId: 1
  Surgewave__Host: surgewave-1
  Surgewave__BindAddress: 0.0.0.0
  # Who exists: id:host:port:replicationPort
  Surgewave__ClusterNodes: 1:surgewave-1:9092:10092,2:surgewave-2:9092:10092,3:surgewave-3:9092:10092
  # Who votes on metadata: id@host:replicationPort
  Surgewave__ControllerQuorumVoters: 1@surgewave-1:10092,2@surgewave-2:10092,3@surgewave-3:10092
```

`ClusterNodes` without `ControllerQuorumVoters` is a startup error, and an entry of `ClusterNodes`
without the leading broker id is not read.

### Ports

Ports 9093 and 9094 of the Docker host are the client ports of brokers 2 and 3, so the brokers of
this file bind their two HTTP endpoints elsewhere, REST on 9095 and gRPC on 9098:

```yaml
environment:
  Surgewave__GrpcPort: 9095
  Kestrel__Endpoints__Grpc__Url: http://*:9095
  Kestrel__Endpoints__GrpcHttp3__Url: http://*:9098
```

| Broker | Kafka and native protocol, from the host | REST, `/health`, `/metrics` | gRPC | Replication | Kafka and native protocol, tells the service names |
|--------|---------------------------|-----------------------------|------|-------------|------|
| `surgewave-1` | 19092 | 9095 | 9098 | 10092 | 9092 |
| `surgewave-2` | 19093 | 9096 | 9099 | 10093 | 9093 |
| `surgewave-3` | 19094 | 9097 | 9100 | 10094 | 9094 |

These are the ports on the Docker host. Inside the Compose network every broker is reached under
its name on the ports it binds: `surgewave-2:9092`, `http://surgewave-2:9095`, and
`http://surgewave-2:9098` for gRPC. A cleartext endpoint serves HTTP/2, which gRPC needs, or
HTTP/1.1, which is why REST and gRPC are two ports; a gRPC call to the REST port ends with
`HTTP_1_1_REQUIRED`. With [TLS](tls.md#in-the-container-image) both ports of a broker serve gRPC and
REST over HTTPS, on the same host ports.

### Ready takes a quorum

A broker is ready — `/health/ready` answers 200, the health check passes, clients are answered — only
once it has caught up with the metadata log and the controller has registered it. That takes a leader,
and a leader takes a majority of the voters:

- one broker of three alone is live (`/health/live`) and not ready;
- as soon as a second one runs, both are ready;
- the third starts, or comes back, at any time.

So the brokers are started together and **no broker depends on another broker's health**
(`depends_on: condition: service_healthy`): the first one would wait for a broker that cannot become
healthy alone. Services that use the cluster may wait for a healthy broker.

A cluster started from nothing is ready within seconds of the second broker's start, and so is a
single broker that restarts next to two running ones. A broker's HTTP endpoint, `/health/live`
included, is bound a few seconds after its process starts, whether or not another broker runs.

### Clients

Clients in the Compose network use `surgewave-1:9092` and are told the service names of the brokers.
Clients on the Docker host use `localhost:19092` and are told `localhost:19092`, `19093` and `19094`:
the brokers have a second listener for them, whose advertised port is 19091 plus the broker id.

### Embedded Connect

The cluster file switches the embedded Connect worker off (`Surgewave__Connect__Enabled=false`);
the image's `appsettings.json` has it on. Switch it on for every broker or for none.

With it on, one broker of the cluster runs the connectors and pipelines: the leader of the
partition of `surgewave-connect-configs`. Every other broker passes the requests of the Connect API
(`/v3/connectors`, `/v3/clusters/{id}/connectors`, gRPC) and of `/api/pipelines` on to it, so any
broker can be asked. When that broker stops or fails, the partition's next leader starts the
connectors and pipelines that are stored. Until it has, and while the cluster starts, these requests
are answered with 503; the readiness of a broker does not wait for it.

- What is stored has to be on more than one broker for that. The worker creates its topics with
  `DefaultReplicationFactor` replicas on a broker of a cluster, or with
  `Surgewave__Connect__InternalTopicReplicationFactor`. Topics that an earlier version created have one
  replica each: raise it with a reassignment of `surgewave-connect-configs`,
  `surgewave-connect-offsets`, `surgewave-connect-status` and `_surgewave-pipelines`.
- The brokers reach each other at `Surgewave__Host` and the port of the REST endpoint. Over HTTPS a
  broker trusts what its host trusts, its own certificate, and certificates of
  `Surgewave__InterBrokerCaCertificatePath`. The credentials of the caller are checked by both brokers.
- The connectors move as a whole; they are not spread over the brokers. For that, run Connect as its
  own worker against the cluster.
- A broker that has lost the partition and does not know it yet still runs its connectors for that
  moment. A record can be delivered twice then.

## Health checks

The image holds no `curl`. The broker executable asks its own health endpoint, on the address the
broker is configured with:

```yaml
healthcheck:
  test: ["CMD", "dotnet", "/app/surgewave-broker.dll", "health", "ready"]
  interval: 10s
  timeout: 5s
  retries: 5
  start_period: 30s
```

`health ready` exits 0 when the broker serves clients, `health live` when the process answers at all.

| Endpoint | Answers 200 when |
|----------|------------------|
| `/health/live` | the HTTP endpoint is bound; never fails for want of a quorum |
| `/health/ready` | the broker has caught up with the metadata log, is registered with the controller and unfenced |
| `/health` | as `/health/ready`, with the broker id, the Raft state and the leader as JSON |

## Environment variables

Any setting of the `Surgewave` section is an environment variable with `__` between the levels; see
the [configuration reference](../reference/config-reference.md).

| Variable | Default | Description |
|----------|---------|-------------|
| `Surgewave__BrokerId` | 0 | Broker id, unique in the cluster |
| `Surgewave__Host` | localhost | Name or address clients and brokers are told |
| `Surgewave__BindAddress` | - | Address the client listener binds; `Host` when unset |
| `Surgewave__Port` | 9092 | Client port (native protocol, Kafka with the plugin) |
| `Surgewave__GrpcPort` | 9093 | REST port, and a gRPC port with TLS |
| `Kestrel__Endpoints__GrpcHttp3__Url` | `https://*:9094` | The second HTTP endpoint: gRPC without TLS, gRPC and REST with it. The scheme follows `Surgewave__GrpcUseTls` |
| `Surgewave__ReplicationPort` | 10092 | Inter-broker port |
| `Surgewave__DataDirectory` | ./data | Data path (`/app/data` in the image) |
| `Surgewave__AutoCreateTopics` | true | Auto-create topics |
| `Surgewave__ClusterNodes` | - | Brokers of the cluster, `id:host:port:replicationPort` |
| `Surgewave__ControllerQuorumVoters` | - | Voters, `id@host:replicationPort` |

## Commands

```bash
# Start and wait until the health checks pass
docker compose -f deployments/docker/docker-compose.cluster.yml up -d --wait

# View logs
docker compose -f deployments/docker/docker-compose.cluster.yml logs -f surgewave-1

# Stop
docker compose -f deployments/docker/docker-compose.cluster.yml down

# Stop and remove volumes
docker compose -f deployments/docker/docker-compose.cluster.yml down -v
```

## Next Steps

- [Kubernetes](kubernetes.md) - Production orchestration
- [Helm](helm.md) - Package management
