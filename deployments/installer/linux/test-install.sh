#!/bin/bash
# Installs a package on this machine and checks what it installed: run as root on a disposable machine with systemd
# (a CI runner, a container started with an init). Leaves the machine without Surgewave.
# Usage: ./test-install.sh <package.deb|package.rpm>
set -euo pipefail

PACKAGE="$(readlink -f "$1")"
CONFIG=/etc/surgewave/appsettings.json

fail() {
    echo "FAILED: $1" >&2
    systemctl status surgewave-broker surgewave-control --no-pager -l >&2 || true
    journalctl -u surgewave-broker -u surgewave-control --no-pager -n 80 >&2 || true
    exit 1
}
pass() { echo "ok: $1"; }

# Answers within a minute: until <what> <command...>
until_ok() {
    local what="$1"; shift
    for _ in $(seq 45); do
        if "$@" >/dev/null 2>&1; then pass "$what"; return; fi
        sleep 1
    done
    fail "$what"
}

case "$PACKAGE" in
    *.deb)
        install_package() { dpkg -i --force-confold "$PACKAGE"; }
        reinstall_package() { dpkg -i --force-confold "$PACKAGE"; }
        remove_package() { dpkg -r surgewave; dpkg -P surgewave; } ;;
    *.rpm)
        install_package() { rpm -i "$PACKAGE"; }
        reinstall_package() { rpm -U --force "$PACKAGE"; }
        remove_package() { rpm -e surgewave; } ;;
    *) echo "neither a .deb nor an .rpm: $PACKAGE" >&2; exit 2 ;;
esac

install_package
[ "$(systemctl is-enabled surgewave-broker)" = enabled ] || fail "the broker is not enabled"

systemctl start surgewave-broker
until_ok "the broker is ready on the port the documentation names" curl -fsS http://localhost:9093/health/ready
[ -f /var/lib/surgewave/data/cluster.id ] || fail "the broker keeps its data in /var/lib/surgewave/data"
pass "the broker keeps its data in /var/lib/surgewave/data"
surgewave --version >/dev/null || fail "the CLI is on the path"
pass "the CLI is on the path"

# The documented file is the one that is read.
sed -i 's/localhost:9093/localhost:19093/; s/"GrpcPort": 9093/"GrpcPort": 19093/' "$CONFIG"
systemctl restart surgewave-broker
until_ok "a port changed in $CONFIG is the one in use" curl -fsS http://localhost:19093/health/ready

# And stays the operator's when the package is installed again, whose broker runs on.
reinstall_package
grep -q '"GrpcPort": 19093' "$CONFIG" || fail "an upgrade replaced $CONFIG"
pass "an upgrade keeps $CONFIG"
until_ok "the broker runs after the upgrade" curl -fsS http://localhost:19093/health/ready

systemctl start surgewave-control
until_ok "the Control UI answers" curl -fsS http://localhost:5050/health/live
until_ok "the Control UI serves its files" curl -fsS http://localhost:5050/_content/MudBlazor/MudBlazor.min.css

remove_package
[ ! -e /opt/surgewave/broker/surgewave-broker ] || fail "the broker is left after the removal"
! systemctl is-active --quiet surgewave-broker || fail "the broker runs after the removal"
pass "removed"
