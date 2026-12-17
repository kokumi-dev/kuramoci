#!/bin/bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

sudo apt-get update
sudo apt-get install -y --no-install-recommends just musl-tools

rustup target add "$(uname -m)-unknown-linux-musl"

sudo chown "$(id -u):$(id -g)" target
