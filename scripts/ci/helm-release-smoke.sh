#!/usr/bin/env bash
# Changes an installed release of the Helm chart the way its README describes: two more brokers
# that get a vote, the same two taken away again, and REST and gRPC switched to HTTPS under a
# private certificate authority, with the Control UI asking the brokers over it.
#
#   scripts/ci/helm-release-smoke.sh <namespace> <release>
#
# The release has three brokers and no Control UI, and is named "surgewave" or the like: its
# StatefulSet has the release's name. Uses the current kubectl context, helm, openssl and curl.
#
# Environment:
#   SURGEWAVE_CLI_IMAGE      image of the surgewave CLI the cluster can run, required
#   SURGEWAVE_CONTROL_IMAGE  image of the Control UI the cluster can run, as <repository>:<tag>, required
#   ROLLOUT_TIMEOUT          how long a rollout may take (default: 300s)
set -euo pipefail

namespace="$1" release="$2"
: "${SURGEWAVE_CLI_IMAGE:?}" "${SURGEWAVE_CONTROL_IMAGE:?}"
timeout="${ROLLOUT_TIMEOUT:-300s}"
root="$(cd "$(dirname "$0")/../.." && pwd)"
work="$(mktemp -d)"
client=surgewave-smoke-voters
forwards=()

k() { kubectl --namespace "$namespace" "$@"; }
# Its state is asked over the native protocol, its voters are changed over REST.
raft() {
    k exec "$client" -- dotnet surgewave.dll --yes --format plain --bootstrap-server "$release:9092" \
        --broker-url "http://$release:9093" cluster raft "$@"
}
rolled_out() { k rollout status "statefulset/$release" --timeout="$timeout" || fail "rollout: $*"; }
voters() { raft | grep -c $'^voter\t'; }

fail() {
    echo "FAILED: $*" >&2
    k get pods -o wide >&2 || true
    for pod in $(k get pods -o name); do k logs "$pod" --tail 30 >&2 || true; done
    exit 1
}

cleanup() {
    for pid in "${forwards[@]}"; do kill "$pid" 2> /dev/null || true; done
    k delete pod "$client" --ignore-not-found --wait=false > /dev/null 2>&1 || true
    rm -r "$work"
}
trap cleanup EXIT

upgrade() { "$root/deployments/scripts/upgrade.sh" --namespace "$namespace" --release "$release" "$@"; }
configured() { k get configmap "$release-config" -o "jsonpath={.data.$1}" | tr ',' '\n' | grep -c .; }

k run "$client" --restart=Never --image="$SURGEWAVE_CLI_IMAGE" --image-pull-policy=IfNotPresent --command -- sleep infinity
k wait --for=condition=Ready "pod/$client" --timeout="$timeout" || fail "the CLI pod did not start"

echo "== five brokers instead of three"
upgrade --set broker.replicaCount=5 > /dev/null || fail "the upgrade to five brokers"
rolled_out "five brokers"
[[ "$(configured Surgewave__ClusterNodes)" == 5 ]] || fail "the brokers are not told all five"
[[ "$(configured Surgewave__ControllerQuorumVoters)" == 3 ]] || fail "the upgrade changed the voters the cluster was formed with"
for id in 3 4; do
    raft add-voter "$id" || fail "broker $id got no vote"
done
[[ "$(voters)" == 5 ]] || fail "five voters expected: $(raft)"
echo "ok: two brokers joined and vote"

echo "== three again"
if upgrade --set broker.replicaCount=3 > "$work/refused" 2>&1; then
    fail "the chart took brokers away without broker.confirmRemoval"
fi
grep -q confirmRemoval "$work/refused" || fail "refused for another reason: $(cat "$work/refused")"
for id in 4 3; do
    raft remove-voter "$id" || fail "broker $id kept its vote"
done
upgrade --set broker.replicaCount=3 --set broker.confirmRemoval=true > /dev/null || fail "the upgrade to three brokers"
rolled_out "three brokers"
[[ "$(voters)" == 3 ]] || fail "three voters expected: $(raft)"
echo "ok: refused without a confirmation, done with it"

echo "== HTTPS"
host="$release.$namespace.svc"
openssl req -x509 -newkey rsa:2048 -nodes -days 2 -subj /CN=smoke-ca -keyout "$work/ca.key" -out "$work/ca.crt" 2> /dev/null
openssl req -newkey rsa:2048 -nodes -subj "/CN=$release" -keyout "$work/tls.key" -out "$work/tls.csr" 2> /dev/null
printf 'subjectAltName=DNS:%s,DNS:*.%s-headless.%s.svc.cluster.local' "$host" "$release" "$namespace" > "$work/names"
openssl x509 -req -days 2 -in "$work/tls.csr" -CA "$work/ca.crt" -CAkey "$work/ca.key" -CAcreateserial \
    -extfile "$work/names" -out "$work/tls.crt" 2> /dev/null
k create secret generic "$release-tls" --from-file="$work/tls.crt" --from-file="$work/tls.key" --from-file="$work/ca.crt"
upgrade --set "security.tls.certSecret=$release-tls" --set security.tls.caKey=ca.crt --set security.tls.http.enabled=true \
    --set control.enabled=true --set "control.image.repository=${SURGEWAVE_CONTROL_IMAGE%:*}" \
    --set "control.image.tag=${SURGEWAVE_CONTROL_IMAGE##*:}" > /dev/null || fail "the upgrade to HTTPS"
rolled_out "HTTPS"
k rollout status "deployment/$release-control" --timeout="$timeout" || fail "rollout of the Control UI"

k port-forward "service/$release" 19093:9093 > /dev/null & forwards+=($!)
k port-forward "service/$release-control" 15050:5050 > /dev/null & forwards+=($!)
curl --fail --silent --show-error --retry 30 --retry-all-errors --retry-delay 1 --cacert "$work/ca.crt" \
    --connect-to "$host:9093:localhost:19093" "https://$host:9093/health/ready" > /dev/null || fail "REST over HTTPS"
echo "ok: REST over HTTPS with the certificate of the secret"
page="$(curl --fail --silent --show-error --retry 30 --retry-all-errors --retry-delay 1 http://localhost:15050/brokers)" \
    || fail "the Control UI does not answer"
[[ "$page" == *"$release-0.$release-headless"* ]] || fail "the Control UI does not show the brokers"
echo "ok: the Control UI shows the brokers"
