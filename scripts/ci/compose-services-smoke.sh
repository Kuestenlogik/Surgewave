#!/usr/bin/env bash
# Brings up every service of deployments/docker/docker-compose.yml, the profile "local"
# included, and asks each for something it needs the broker or its own data for.
#
#   scripts/ci/compose-services-smoke.sh
#
# Environment: SURGEWAVE_BROKER_IMAGE, SURGEWAVE_CONTROL_IMAGE and SURGEWAVE_LOCAL_TAG as in the
# Compose file. Its ports have to be free. The containers and volumes are removed at the end.
set -euo pipefail

compose() { docker compose --project-name surgewave-smoke --file "$(dirname "$0")/../../deployments/docker/docker-compose.yml" --profile local --profile cli "$@"; }

cleanup() { compose down --volumes --remove-orphans > /dev/null 2>&1 || true; }
trap cleanup EXIT

fail() {
    echo "FAILED: $1" >&2
    compose ps --all >&2 || true
    compose logs --tail 40 >&2 || true
    exit 1
}

# expect <what> <url> <text in the answer>: within a minute, the services need a moment to connect.
expect() {
    local answer=""
    for _ in $(seq 60); do
        if answer="$(curl --fail --silent --show-error "$2" 2>&1)" && [[ "$answer" == *"$3"* ]]; then
            echo "ok: $1"
            return
        fi
        sleep 1
    done
    fail "$1: $2 answered ${answer:0:400}"
}

compose up --detach --wait surgewave-broker surgewave-gateway surgewave-connect surgewave-control surgewave-marketplace \
    || fail "the services did not start"

compose run --rm surgewave-cli topics create orders --partitions 2 --bootstrap-server surgewave-broker:9092 > /dev/null \
    || fail "the CLI did not create a topic"
echo "ok: the CLI creates a topic"

# A client on the Docker host, which does not know the service names, is told where it reaches the broker.
told="$(docker run --rm --network host "surgewave/surgewave-cli:${SURGEWAVE_LOCAL_TAG:-dev}" cluster nodes --format json --bootstrap-server localhost:19092)" \
    || fail "the CLI on the host did not reach the broker"
[[ "$told" == *localhost* && "$told" != *surgewave-broker* ]] || fail "a client on the host is told $told"
echo "ok: a client on the Docker host is told localhost:19092"

expect "the broker is ready" http://localhost:9093/health/ready ""
expect "the gateway lists the topic" http://localhost:8082/v3/topics orders
expect "the Connect worker names its connectors" http://localhost:8083/v3/connector-plugins class
expect "the Control UI shows the broker" http://localhost:5050/brokers "surgewave-broker:9092"
expect "the marketplace answers" http://localhost:8081/health running
