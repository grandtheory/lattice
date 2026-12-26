#!/usr/bin/env bash
# Production release switch for the Lattice server on grandtheory-prod.
# Installed at /usr/local/sbin/lattice-deploy.sh; Online Deploy verifies this
# file's sha256 against the checked-in copy before using it.
set -euo pipefail

APP_ROOT=/opt/lattice
RELEASES_DIR="$APP_ROOT/releases"
CURRENT_LINK="$APP_ROOT/current"
ENV_FILE=/etc/lattice/service.env
PROPS_FILE=/etc/lattice/application.properties
SERVICE=lattice
HEALTH_URL=http://127.0.0.1:18090/actuator/health/readiness

die() {
    echo "lattice-deploy: $*" >&2
    exit 1
}

wait_healthy() {
    local i
    for i in $(seq 1 60); do
        if systemctl is-active --quiet "$SERVICE" \
            && curl -fsS --max-time 2 "$HEALTH_URL" 2>/dev/null | grep -q '"status":"UP"'; then
            return 0
        fi
        sleep 1
    done
    return 1
}

restore_previous() {
    local previous=$1
    if [ -n "$previous" ] && [ -d "$previous" ]; then
        ln -sfn "$previous" "$CURRENT_LINK.next"
        mv -Tf "$CURRENT_LINK.next" "$CURRENT_LINK"
        systemctl restart "$SERVICE" || true
        wait_healthy || true
        echo "lattice-deploy: rolled back to $previous" >&2
    fi
}

deploy() {
    local sha=${1:-} expected=${2:-}
    [[ "$sha" =~ ^[0-9a-f]{40}$ ]] || die "sha must be a 40-character lowercase hex commit"
    [[ "$expected" =~ ^[0-9a-f]{64}$ ]] || die "sha256 must be a 64-character lowercase hex digest"
    [ -d "$RELEASES_DIR" ] && [ ! -L "$RELEASES_DIR" ] || die "missing $RELEASES_DIR"
    [ -f "$ENV_FILE" ] && [ ! -L "$ENV_FILE" ] || die "missing $ENV_FILE"
    [ -f "$PROPS_FILE" ] && [ ! -L "$PROPS_FILE" ] || die "missing $PROPS_FILE"
    local incoming="$APP_ROOT/incoming-$sha.jar"
    [ -f "$incoming" ] && [ ! -L "$incoming" ] || die "missing $incoming"
    local actual
    actual="$(sha256sum "$incoming" | awk '{print $1}')"
    [ "$actual" = "$expected" ] || die "incoming jar sha256 mismatch"
    local release="$RELEASES_DIR/$sha"
    [ ! -L "$release" ] || die "refusing symlink release directory"
    install -d -o root -g root -m 755 "$release"
    install -o root -g root -m 644 "$incoming" "$release/lattice-server.jar"
    rm -f "$incoming"
    local previous=""
    if [ -L "$CURRENT_LINK" ]; then
        previous="$(readlink -f "$CURRENT_LINK" || true)"
    fi
    ln -sfn "$release" "$CURRENT_LINK.next"
    mv -Tf "$CURRENT_LINK.next" "$CURRENT_LINK"
    systemctl enable "$SERVICE" >/dev/null 2>&1 || true
    if ! systemctl restart "$SERVICE"; then
        restore_previous "$previous"
        die "service restart failed"
    fi
    if ! wait_healthy; then
        restore_previous "$previous"
        die "service did not become healthy"
    fi
    echo "lattice-deploy: deployed $sha"
}

status() {
    echo "current=$(readlink -f "$CURRENT_LINK" 2>/dev/null || echo none)"
    echo "service=$(systemctl is-active "$SERVICE" 2>/dev/null || true)"
    if curl -fsS --max-time 2 "$HEALTH_URL" 2>/dev/null; then
        echo
    else
        echo "readiness=unavailable"
    fi
}

case "${1:-}" in
    deploy)
        shift
        deploy "$@"
        ;;
    status)
        status
        ;;
    *)
        die "usage: $0 deploy <sha> <sha256> | status"
        ;;
esac
