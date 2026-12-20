# 5. Retention: what garbage collection keeps

- Status: accepted
- Date: 2026-12-20

## Context

[ADR 2](0002-garbage-collection.md) removes the manifests and blobs that no root
reaches, and leaves the retention policy open: which untagged manifests and
referrers are roots.

- Tags such as `latest` move with each release. Each move leaves the previous
  manifest without a tag, and nobody on site cleans up. Disks are small.
- On a site without an upstream registry, pushed content is the only copy.
- A client pulls by tag in steps: it resolves the tag to a manifest, then
  fetches that manifest and its blobs by digest.
- Referrers, such as signatures, SBOMs and attestations, are manifests with a
  `subject`. A registry "MUST initially accept" one whose subject does not
  exist yet, "allowing clients to push a manifest and referrers to that
  manifest in either order" ([OCI Distribution Specification v1.1.1](https://github.com/opencontainers/distribution-spec/blob/v1.1.1/spec.md),
  "Push"). Referrers are listed per repository ("Listing Referrers").

Other registries differ. CNCF Distribution 3.1 keeps untagged manifests unless
its offline garbage collection runs with `--delete-untagged`. zot 2.1 removes
untagged manifests one hour after their push by default, and keeps referrers
even without a subject. GitLab removes a manifest that no tag, index or
referrer references one day after it was pushed or lost its tag. Harbor
deletes accessories with their subject.

## Decision

1. **No manifest is a root beyond those ADR 2 names.** An untagged manifest
   that no root reaches is removed once its grace period ends, whether it lost
   its tag or was pushed by digest only.
2. **A manifest that loses its last tag, because the tag moved or was deleted,
   counts as received at that moment.** It stays a root for one grace period,
   so that a pull that resolved the tag just before can finish. This is kept in
   memory like the other recent roots (ADR 2, point 2).
3. **A kept manifest keeps** the manifests it lists that its repository holds,
   the blobs it references, and its referrers: the manifests of its repository
   whose `subject` is its digest. A referrer whose subject is not kept, because
   it was deleted, removed or never pushed, is removed once its grace period
   ends.
4. **Reachability is per repository**, as rows are (ADR 1, point 2). A blob row
   that no manifest of its repository keeps is removed, and the blob file stays
   while another repository keeps a row of it.

## Alternatives

- **Untagged manifests kept until deleted**, as Distribution keeps them by
  default. Rollback by digest keeps working, but every move of a tag adds a
  manifest and its layers that only a delete removes, and nobody on site
  deletes.
- **The previous manifest of each tag kept**, one rollback step counted rather
  than timed. A restart does not matter, but the database needs a history of
  tags.
- **Untagged manifests kept for a retention period longer than the grace
  period.** Timed in memory, a site that restarts more often than the period
  never frees them. Timed in the database, it needs the wall clock, which
  ADR 2, point 2 avoids.
- **Referrers as roots**, as in zot. Signatures and SBOMs of deleted images
  stay until a client deletes them.

## Consequences

- An image pushed by digest only, without a tag and not listed by a kept index,
  is removed after its grace period. To keep an image, tag it.
- After a tag moves, the previous image can be pulled by digest for one grace
  period, then not.
- A referrer pushed before its subject is kept only if the subject arrives
  within the referrer's grace period.
- An index pushed to a tag of the referrers tag schema (`<alg>-<ref>`) by a
  client that does not use the referrers API is tagged, so it keeps the
  manifests it lists like any other tag.

## Not decided here

- What cached repositories give up first when the disk runs low.
