# Development commands for Kuramoci. Run `just` to list them.

# The OCI specification releases Kuramoci implements.
distribution_spec := "v1.1.1"
image_spec := "v1.1.1"

# List the recipes.
default:
    @just --list

# Run the checks of the CI rust, cargo-deny and typos jobs. Warnings count as errors here.
verify: rust
    cargo deny --locked check
    typos

# Check formatting, lints and tests, as the CI rust job does. Warnings count as errors here.
rust:
    cargo fmt --check
    CARGO_BUILD_WARNINGS=deny cargo clippy --locked --all-targets
    CARGO_BUILD_WARNINGS=deny cargo test --locked

# Check the GitHub workflows and Dependabot config for security problems, as CI does.
zizmor:
    zizmor --persona pedantic .

# Build the container image for this machine's platform.
image tag="kuramoci:dev":
    docker build --tag {{ tag }} .

# Download the OCI specifications Kuramoci implements into target/spec.
spec:
    rm -rf target/spec
    mkdir -p target/spec/distribution-spec target/spec/image-spec
    curl -fsSL https://github.com/opencontainers/distribution-spec/archive/refs/tags/{{ distribution_spec }}.tar.gz | tar -xz --strip-components=1 -C target/spec/distribution-spec
    curl -fsSL https://github.com/opencontainers/image-spec/archive/refs/tags/{{ image_spec }}.tar.gz | tar -xz --strip-components=1 -C target/spec/image-spec

# Run the OCI conformance suite against kuramoci, or a registry on plain HTTP at OCI_REGISTRY, and compare with tests/conformance-results.yaml. OCI_* variables override the defaults.
conformance:
    scripts/conformance.sh
