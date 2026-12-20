# 3. An image index need not hold every platform

- Status: accepted
- Date: 2026-12-20
- Amends: [ADR 1](0001-storage.md), point 4

## Context

[ADR 1](0001-storage.md), point 4 accepts a pushed manifest only if its
repository holds everything it references. For an image index, that is every
manifest it lists, usually one per platform.

A site needs only the platforms of its own machines. Many public images list
platforms such as arm64, ppc64le and s390x that an amd64 site never runs, and
disks and links at sites are small.

Copying some platforms under the original index keeps the index's digest, so
references by digest and signatures of the index stay valid. skopeo 1.25 does
this with `copy --multi-arch=linux/amd64`. Its documentation says that such a
copy "usually fail[s] unless the referenced per-architecture images are already
present in the destination, or the target registry supports sparse indexes".
Writing a new index that lists only the copied platforms changes the digest,
and skopeo then requires removing the signatures.

The [OCI Distribution Specification v1.1.1](https://github.com/opencontainers/distribution-spec/blob/v1.1.1/spec.md)
leaves the choice to the registry ("Push"): "A registry MAY reject a manifest
uploaded to the manifest endpoint with descriptors in other fields that
reference a manifest or blob that does not exist in the registry." zot 2.1
accepts an index whose manifests are missing. CNCF Distribution 3.1 checks every
platform by default; checking none, or only a list of platforms, are
experimental settings.

## Decision

1. **An image index is accepted even if its repository lacks some of the
   manifests it lists.** This replaces ADR 1, point 4 for the manifests that an
   OCI image index or a Docker manifest list lists, at every level of nesting.
   The rest of point 4 stays: an image manifest is accepted only if its
   repository holds its config and layers.
2. **The references of an index are recorded whether the repository holds them
   or not.** A platform manifest pushed after its index is then reachable
   through the index, and garbage collection keeps it with the index.
3. **A listed manifest that the repository does not hold is unknown**, like any
   other: a pull of it answers 404 with `MANIFEST_UNKNOWN`.

## Alternatives

- **Every listed manifest required**, as ADR 1 decided. A stored index is always
  complete, but a site has to hold every platform, and copying only some of
  them under the original digest fails.
- **A list of required platforms**, as in Distribution's experimental
  `platformlist`. The listed platforms stay guaranteed, but every site has to
  configure the list, and it does not catch an index that leaves out a listed
  platform.
- **Indexes rewritten to the platforms a site holds.** Every tool accepts them,
  but their digests differ from the original, so references by digest fail and
  the original signatures do not apply.

## Consequences

- An index no longer promises that its platforms can be pulled. A client that
  asks for a missing platform gets the index, and then a 404 for the platform's
  manifest.
- [ADR 2](0002-garbage-collection.md), point 3 relies on ADR 1, point 4 to make
  a push fail rather than lose content. For the manifests of an index that no
  longer holds: if a push takes longer than the grace period and garbage
  collection removes a platform manifest before the index arrives, the index is
  accepted without it, and the push succeeds incomplete. Blobs of image
  manifests are still protected.
- A copy of every platform out of Kuramoci fails for a sparse index.
- The conformance suite's "Sparse Manifests" test, which is off by default,
  also leaves out a layer of an image manifest. Kuramoci refuses that manifest,
  so the test stays off.

## Not decided here

- Whether a cached repository fetches the platforms it lacks from upstream, or
  serves only those it holds.
