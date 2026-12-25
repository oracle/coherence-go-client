#!/usr/bin/env bash
# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

set -euo pipefail

image=${1:?Official Coherence CE image required}
grpc=${2:?gRPC capability required}
container=coherence-ce

# Use an empty registry entry to avoid loading a credential helper or stored login.
config=$(mktemp -d)
trap 'rm -rf "$config"' EXIT
printf '%s\n' '{"auths":{"phx.ocir.io":{}}}' > "$config/config.json"
if ! docker --config "$config" pull "$image"; then
    printf 'Could not pull %s anonymously\n' "$image" >&2
    exit 1
fi

# Host networking keeps the addresses advertised by NameService reachable from Go.
docker run --pull never --detach --network host --name "$container" \
    -e COHERENCE_CLUSTER=coherence-go-ci \
    -e COHERENCE_LOCALHOST=127.0.0.1 \
    -e COHERENCE_WKA=127.0.0.1 \
    -e COHERENCE_MANAGEMENT=all \
    -e COHERENCE_GRPC_SERVER_ADDRESS=127.0.0.1 "$image"

for ((attempt = 0; attempt < 90; attempt++)); do
    if [[ $(docker inspect --format '{{.State.Running}}' "$container") != true ]]; then
        break
    fi
    # Hardened releases challenge unauthenticated requests once management is ready.
    if status=$(curl --silent --max-time 2 --output /dev/null --write-out '%{http_code}' \
        http://127.0.0.1:30000/management/coherence/cluster) &&
        [[ "$status" == 200 || "$status" == 401 ]]; then
        if [[ "$grpc" == false ]] || { (: </dev/tcp/127.0.0.1/1408) && (: </dev/tcp/127.0.0.1/7574); } 2>/dev/null; then
            printf '%s is ready (gRPC: %s)\n' "$image" "$grpc"
            exit 0
        fi
    fi
    sleep 1
done

printf '%s did not become ready\n' "$image" >&2
docker logs --tail 100 "$container" >&2
exit 1
