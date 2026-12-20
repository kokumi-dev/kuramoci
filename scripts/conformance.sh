#!/usr/bin/env bash
# Builds and starts kuramoci, runs the OCI distribution conformance suite
# against it and compares the results with tests/conformance-results.yaml.
#
# OCI_* environment variables override the defaults below, see
# https://github.com/opencontainers/distribution-spec/tree/main/conformance
set -euo pipefail

commit=97274622c11112caa21efb8c52acca3c6b8fa7f1
address=127.0.0.1:5000

cd "$(dirname "${BASH_SOURCE[0]}")/.."
GOBIN="$PWD/target/conformance" go install \
    "github.com/opencontainers/distribution-spec/conformance@$commit"
cargo build --locked
rm -rf target/conformance/results target/conformance/data

target/debug/kuramoci --listen "$address" --data-dir target/conformance/data &
pid=$!
trap 'kill "$pid"' EXIT
# Wait until kuramoci accepts connections.
curl -fsS --retry 5 --retry-delay 1 --retry-connrefused -o /dev/null "http://$address/v2/"

export OCI_REGISTRY="$address" OCI_RESULTS_DIR=target/conformance/results
export OCI_TLS="${OCI_TLS:-disabled}" OCI_VERSION="${OCI_VERSION:-1.1}"

# The suite's exit status says nothing here: it fails while any test fails,
# and it is 0 when the suite cannot write results.yaml, as with OCI_FILTER_TEST.
target/conformance/conformance || true

results=target/conformance/results/results.yaml
if [[ ! -s $results ]]; then
    echo "error: the conformance suite wrote no results" >&2
    exit 1
fi

# The config section holds the settings, the apis and data sections the results.
actual=target/conformance/results/conformance-results.yaml
awk '/^[^ ]/ { keep = ($0 == "apis:" || $0 == "data:") } keep' "$results" >"$actual"
if ! diff -u tests/conformance-results.yaml "$actual"; then
    echo "error: the conformance results differ from tests/conformance-results.yaml," \
        "see target/conformance/results/report.html." >&2
    echo "If the change is intended, copy $actual to tests/conformance-results.yaml." >&2
    exit 1
fi
