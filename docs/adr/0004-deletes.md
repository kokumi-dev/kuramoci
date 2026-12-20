# 4. Deletes

- Status: accepted
- Date: 2026-12-20

## Context

[ADR 2](0002-garbage-collection.md) removes what no root reaches, and leaves
open which deletes Kuramoci supports. Cleanup jobs and tools delete old tags
and manifests over the API. Without deletes, a site can give up pushed content
only through the retention policy ([ADR 5](0005-retention.md)).

The [OCI Distribution Specification v1.1.1](https://github.com/opencontainers/distribution-spec/blob/v1.1.1/spec.md)
lets a registry support deletes of tags, manifests and blobs, or refuse each
with 400 or 405 ("Content Management"). After a manifest is deleted, "a `GET`
to `/v2/<name>/manifests/<digest>` and any tag pointing to that digest will
return a 404" ("Deleting Manifests").

Deletes have to keep what the other records rely on:

- [ADR 1](0001-storage.md), point 4: a repository holds the blobs its stored
  image manifests reference.
- [ADR 3](0003-sparse-indexes.md): an index need not hold every manifest it
  lists, so that a site keeps only the platforms it runs.

Kuramoci has no authentication yet. Pushes are not authenticated either, and a
push can move any tag.

Other registries differ. CNCF Distribution 3.1 has deletes off by default, and
removes a repository's link to a blob even when a manifest references it. zot,
GitLab and Harbor refuse to delete a manifest that an index lists, with 405,
409 and 412. zot refuses to delete a blob that a manifest references, with 405
and `DENIED`.

The conformance suite deletes the tags of its test data first, then the
manifests in the reverse order of their push, then the blobs, and checks each
delete with a `HEAD` that has to answer 404. It counts a 405 as skipped, and a
400 to a blob delete as failed.

## Decision

1. **Deletes are always on.** No option turns them off. Authentication, once
   Kuramoci has it, will guard deletes and pushes alike.
2. **Deleting a tag removes only the tag** ("Deleting tags"). The manifest stays
   reachable by digest until garbage collection removes it.
3. **Deleting a manifest removes it, its references and every tag that points
   to it**, in one transaction ("Deleting Manifests").
   - An index that lists the manifest stays, now without it (ADR 3).
   - Its referrers stay until garbage collection removes them (ADR 5).
4. **A blob is deleted from a repository only if no manifest of the repository
   references it.** Otherwise the delete answers 405 with `DENIED`, the
   reason in its message, and `Allow: GET, HEAD`.
   - The check and the removal of the row run in one `BEGIN IMMEDIATE`
     transaction. A manifest push that commits after it fails the check in
     ADR 1, point 4, as after a removal by garbage collection (ADR 2, point 3).
   - After the last row of a digest, the file is deleted as ADR 2, point 4
     describes.
5. **A delete is complete when it answers** `202 Accepted`: a `HEAD` right
   after it answers 404.

## Alternatives

- **Deletes off by default, behind an option**, as in Distribution. Safer for
  a registry that others can reach without authentication, but a delete does
  no more harm than a push that moves a tag, and pushes are open already.
- **Every blob delete refused with 405.** Garbage collection frees unreferenced
  blobs anyway. But a blob pushed by mistake stays for a grace period, and the
  suite's blob delete tests stay skipped.
- **Blob deletes regardless of references**, as in Distribution. Stored
  manifests would then reference blobs that answer 404, and nobody on site
  could repair them.
- **Manifests that an index lists cannot be deleted**, as in zot, GitLab and
  Harbor. Every index stays complete, but a site cannot give up a platform it
  does not run.

## Consequences

- The suite's tag, manifest and blob delete tests can pass, since it deletes
  blobs only after the manifests that reference them.
- A cleanup job that deletes a blob before the manifests that use it gets 405,
  and has to delete the manifests first.
- Deleting a manifest frees the space of its blobs only when garbage collection
  removes them. Deleting a blob frees its file at once if no other repository
  holds it.
- The referrers of a deleted manifest are still listed until garbage collection
  removes them.

## Not decided here

- Deletes in cached repositories, which hold copies of an upstream registry.
