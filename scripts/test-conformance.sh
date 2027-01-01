#!/usr/bin/env bash
# Copyright (c) 2026 Oracle and/or its affiliates.
# Licensed under the Universal Permissive License v 1.0 as shown at
# https://oss.oracle.com/licenses/upl.

# Reuse the official image already started by the stock gRPC job. Only
# the separate storage and proxy processes see the test configurations.
set -euo pipefail
repo=${1:?Supply the pinned oracle/coherence checkout}
out=${2:?Supply the report directory}
live="$repo/prj/test/functional/grpc-client-tck/fixtures/live"
mkdir -p "$out"
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

export GO_TCK_COMMIT GO_CE_IMAGE
GO_TCK_COMMIT=$(git -C "$repo" rev-parse HEAD)
GO_CE_IMAGE=$(docker image inspect --format '{{index .RepoDigests 0}}' "${COHERENCE_IMAGE:?}")
test "$(docker inspect --format '{{.Image}}' coherence-ce)" = "$(docker image inspect --format '{{.Id}}' "$COHERENCE_IMAGE")"
docker cp coherence-ce:/app/libs "$work/libs"
printf '%s\n' "$work"/libs/*.jar | paste -sd: - > "$work/cp"

python3 -B test/pof/test_transfer.py
python3 -B test/pof/test_json_evolution.py
go -C test test -race -c -o "$work/pof.test" ./pof
(cd test/pof && "$work/pof.test" -test.run '^TestJavaFixtureSchema$' -test.v)
go -C test build -o "$work/driver" ./pof/driver
for protocol in 0 1; do
    python3 -B test/pof/interop.py "$live" "$work/cp" "$protocol" \
        --ce "${COHERENCE_VERSION:?}" --driver "$work/driver" --test-binary "$work/pof.test" \
        | tee "$out/v$protocol.jsonl"
    python3 -B test/pof/json_evolution.py "$live" "$work/cp" "$protocol" \
        --ce "$COHERENCE_VERSION" --test-binary "$work/pof.test" \
        --output "$out/json-evolution-v$protocol" | tee "$out/json-evolution-v$protocol.jsonl"
    # Use isolated clusters for steady state, primary transfer and proxy failover.
    for mode in balanced transfer; do
        python3 -B test/pof/interop.py "$live" "$work/cp" "$protocol" \
            --ce "$COHERENCE_VERSION" --test-binary "$work/pof.test" "--$mode-only" \
            | tee "$out/$mode-v$protocol.jsonl"
    done
    python3 -B test/pof/interop.py "$live" "$work/cp" "$protocol" \
        --ce "$COHERENCE_VERSION" --test-binary "$work/pof.test" \
        --failover-only --failover-stop abrupt | tee "$out/abrupt-failover-v$protocol.jsonl"
    # Older stock releases lack Java #236. Keep orderly
    # replacement strict on the explicitly selected fixed-server CI target.
    if [[ "${GO_TEST_GRACEFUL_FAILOVER:-false}" == "true" ]]; then
        python3 -B test/pof/interop.py "$live" "$work/cp" "$protocol" \
            --ce "$COHERENCE_VERSION" --test-binary "$work/pof.test" \
            --failover-only --failover-stop graceful | tee "$out/graceful-failover-v$protocol.jsonl"
    fi
done

# Use a fresh member pair for the independent S4 peer tests. The proxy
# offers both protocols. The v0 role refuses v1 on its own local relay.
export GO_S4_REVISION
GO_S4_REVISION=$(git rev-parse HEAD)
export GORACE=atexit_sleep_ms=0
go -C test build -buildvcs=true -race -o "$work/peer" ./conformance
python3 -B test/conformance/matrix.py "$live" "$work/cp" "$work/peer" \
    --ce "$COHERENCE_VERSION" | tee "$out/peer.jsonl"
