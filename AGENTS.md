# Agent instructions

Kuramoci is an OCI registry written in Rust. [CONTRIBUTING.md](CONTRIBUTING.md)
applies to you, including its AI policy. In addition:

## Checks

- Run `just verify` before you call a change done. After changing `.github/`,
  also run `just zizmor`.
- Report what you ran, what passed, and what you did not check.
- Never weaken, skip or delete a test, limit or check to make something pass,
  and do not loosen the lint, cargo-deny, typos or CI settings. Stop and explain
  the problem instead.

## Tests

- Test behaviour end to end first: start `kuramoci` and use it over HTTP, as a
  client would, with the tests in `tests/`. Keep unit tests short and precise.

## Writing

- Write everything as if the repository were public: no secrets, no internal
  remarks, and nothing from your conversation in code comments, commits or
  pull request descriptions.
- Comment inside code only for a reason the code cannot show, such as a hyper
  quirk, a bound or the spec section that asks for it. Doc comments on items
  are not limited by this.
- Write "Kuramoci" in prose and `kuramoci` for the command, crate and image.
- A target such as a throughput or memory figure stays a goal until a
  reproducible test shows it. Do not present it as achieved.

## Design

- Read the OCI specification rather than relying on memory: `just spec`
  downloads the releases Kuramoci implements to `target/spec/`. Name the
  section you implement.
- Do not copy code from other registries.
- Add a dependency only when needed, and give the reason in the pull request.
- Record an open design choice as a decision record in `docs/adr/`.

## Git

- Do not push, merge, tag or publish unless asked.
- Never add a `Signed-off-by` line: the DCO sign-off is the human author's.
- Do not name AI tools in commit trailers.
