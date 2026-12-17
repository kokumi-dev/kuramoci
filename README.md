<p align="center">
  <img src="docs/assets/kuramoci.svg" alt="Kuramoci Logo" width="400" />
</p>

<h1 align="center">Kuramoci</h1>

<p align="center">
  <em>
    Kuramoci (koo-rah-MOH-chee, Japanese: クラモチ, from kura 蔵 "storehouse" +
    mochi 持ち "holder").
    <br /><br />
    It is a small OCI registry for edge sites, built to look after itself where
    the network is unreliable and nobody is on site.
  </em>
</p>

---

> **Kuramoci is in early development and not usable yet.**

# Why Kuramoci?

Shops, factories and vehicles run containers too, and their images need regular
updates. There, the network comes and goes, power fails without warning, and
often nobody is around to repair a damaged registry. Kuramoci is meant for teams
that run many such sites, and for projects that want to bundle a small registry.

# Overview

**Kuramoci** is designed around these principles:

- **Made for bad connections.** Caches images from a central registry, continues
  interrupted downloads.
- **Runs unattended.** Finds damaged content and fetches it again, and cleans up
  before the disk is full.
- **Survives power loss.** An acknowledged push is safe on disk, by default.
- **Small and simple.** Low memory use, safe defaults, and no config file needed
  to start.

It targets full conformance with the
[OCI Distribution Spec v1.1.1](https://github.com/opencontainers/distribution-spec/blob/v1.1.1/spec.md),
checked with the official conformance suite, and stores content as defined by the
[OCI Image Spec v1.1.1](https://github.com/opencontainers/image-spec/blob/v1.1.1/spec.md).

## License

[Apache License 2.0](LICENSE)
