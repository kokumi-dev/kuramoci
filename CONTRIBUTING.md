# Contributing to Kuramoci

## Setup

You need Rust through [rustup](https://rustup.rs). It reads
`rust-toolchain.toml` and installs the Rust version CI uses. You also need
[just](https://github.com/casey/just),
[cargo-deny](https://github.com/EmbarkStudios/cargo-deny) and
[typos](https://github.com/crate-ci/typos), plus
[zizmor](https://github.com/zizmorcore/zizmor) if you change the GitHub
workflows, [Docker](https://docs.docker.com/get-started/get-docker/) to build
the container image with `just image`, and [Go](https://go.dev) to run the OCI
conformance suite with `just conformance`.

The devcontainer in `.devcontainer/` comes with all of them. Using it is
optional.

## Checks

Run `just verify` before you push. It runs the checks of the CI `rust`,
`cargo-deny` and `typos` jobs, with warnings counted as errors. After changing `.github/`, also run
`just zizmor`.

CI also runs the OCI conformance suite, against the binary and against the
container image, and fails when the results differ from
`tests/conformance-results.yaml`. If your change makes a conformance test pass
or fail, run `just conformance` and update that file as its output says.

## Commits

- Write commit messages as
  [Conventional Commits](https://www.conventionalcommits.org/), for example
  `fix(storage): keep partial uploads after a restart`.
- Sign off every commit with `git commit -s`. The sign-off certifies the
  [Developer Certificate of Origin](https://developercertificate.org), and a
  check on every pull request rejects commits without it.

## Pull requests

- Keep a pull request to one topic and about 400 changed lines at most, not
  counting generated files such as `Cargo.lock`. Split larger work into steps.
- Tests come with the change.
- For a larger change, open an issue first and agree on the approach.

## AI-assisted contributions

AI tools are welcome. You are the author: you understand every line and sign
off the DCO yourself. Say in the pull request which tools you used and for
what. Do not name AI tools as commit authors or in commit trailers.

## Security

Report vulnerabilities privately, as described in [SECURITY.md](SECURITY.md).
