#!/usr/bin/env bash
# Runs the OCI distribution conformance suite against a running registry.
#
# Usage: scripts/conformance.sh [registry]   (default: localhost:5000)
#
# OCI_* environment variables override the defaults below, see
# https://github.com/opencontainers/distribution-spec/tree/main/conformance
set -euo pipefail

commit=97274622c11112caa21efb8c52acca3c6b8fa7f1

cd "$(dirname "${BASH_SOURCE[0]}")/.."
GOBIN="$PWD/target/conformance" go install \
    "github.com/opencontainers/distribution-spec/conformance@$commit"
rm -rf target/conformance/results

export OCI_REGISTRY="${1:-localhost:5000}" OCI_RESULTS_DIR=target/conformance/results
export OCI_TLS="${OCI_TLS:-disabled}" OCI_VERSION="${OCI_VERSION:-1.1}"

status=0
target/conformance/conformance || status=$?

results=target/conformance/results/results.yaml
if [[ ! -f $results ]]; then
    echo "error: the conformance suite wrote no results" >&2
    exit 1
fi
if grep -q ': FAIL$' "$results"; then
    status=1
fi
if ((status != 0)); then
    echo "error: conformance failed, see target/conformance/results/report.html" >&2
fi
exit "$status"
