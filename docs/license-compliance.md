# License Compliance

Marron dependency-license checks run locally when explicitly requested. No GitHub Actions workflow is used. Optional Git hooks are disabled by default.

## Policy

The initial allowlist covers MIT, Apache-2.0, BSD-2-Clause, BSD-3-Clause, ISC, 0BSD, Zlib, BSL-1.0, CC0-1.0, Unlicense, Python-2.0, Blue Oak-1.0.0, MIT-0, Unicode-3.0, and Apache-2.0 WITH LLVM-exception. The machine-readable list is `config/license-policy.json`. Cargo's corresponding allowlist is `deny.toml`.

GPL-2.0, GPL-3.0, AGPL, and SSPL identifiers are prohibited, including `GPL-2.0-only`, `GPL-3.0-or-later`, and `AGPL-3.0-only`. A `WITH` exception clause does not remove the underlying GPL-family classification.

LGPL, MPL, EPL, CDDL, CDLA, and any license identifier outside the allowlist require individual review. They fail the default audit until reviewed. Missing metadata or an invalid SPDX expression is reported as unknown and also fails the audit.

SPDX expressions are evaluated with their operators. An `OR` expression is acceptable when at least one choice is allowlisted. Every branch of an `AND` expression must be allowed. A `WITH` expression is accepted only when the complete license-and-exception expression is explicitly allowlisted. An exception clause does not remove a prohibited base license classification. Unknown exception clauses require review.

Legacy Cargo license declarations that consist entirely of slash-separated SPDX identifiers, such as `MIT/Apache-2.0`, are normalized to an `OR` choice. Other slash-containing or invalid expressions remain unknown and require review.

## Local audit

Run the unified audit from the repository root.

```bash
./scripts/check-licenses.sh
```

The command checks `Cargo.toml` and `Cargo.lock` with all Cargo features and the resolved dependency graph, including development dependencies and target-specific packages. It checks every package entry in `frontend/pnpm-lock.yaml`, including optional platform variants and transitive dependencies.

The machine-readable report is written to `target/license-compliance/audit.json`. A complete human-readable report, including each dependency path and container package finding, is written to `target/license-compliance/audit.md`. The `target/` directory is ignored by Git. Exit status is nonzero for a prohibited, review-required, or unknown license, an invalid exception record, a missing or stale container SBOM, or an audit-tool failure.

Before the first audit, and after changing a Dockerfile, Compose image, Docker build context, or relevant source file, refresh the container inventory:

```bash
./scripts/scan-container-images.sh
./scripts/check-licenses.sh
```

The audit requires an SBOM for every Compose runtime image and every Dockerfile base image. Missing or stale image inventories fail the audit. Freshness is checked against a SHA-256 fingerprint of the container build inputs and the Marron version, so checkout timestamps do not make a valid inventory stale. The fingerprint is recorded in every image SBOM. The scan command requires Docker Engine with Compose and Anchore Syft 1.58.0 or newer. It rebuilds the Marron application images and pulls the Compose database image before scanning them. Changes to the build inputs during a scan invalidate that scan.

Both runtime images and build-only base images are included in the compliance result. GPL-family, review-required, and unknown findings in a builder image also fail the audit. Builder findings are listed separately in the JSON and Markdown reports so they can be distinguished from packages in a final runtime image.

The first audit retrieves npm license metadata from the public npm registry and caches it under `~/.cache/marron-license-compliance/npm/` or `$XDG_CACHE_HOME`. Subsequent audits reuse the cache. Use `./scripts/check-licenses.sh --no-network` for cache-only operation. Missing cache entries then become unknown findings and fail the audit. Cargo metadata and cargo-deny run offline against the committed lockfile.

## Required tools

The local lockfile audit requires Rust and Cargo compatible with the repository, `cargo-deny` 0.22.3 or newer, `pnpm` 10.30.3, Python 3.11 or newer, and PyYAML. The complete audit also requires Docker Engine/Compose, Syft, and the latest image SBOMs.

```bash
cargo install cargo-deny --version 0.22.3 --locked
corepack enable
corepack prepare pnpm@10.30.3 --activate
python3 -m pip install --user PyYAML
```

The Frontend package manager version is declared in `frontend/package.json`. Its Docker build uses the committed pnpm lockfile with `--frozen-lockfile`.

Install Syft from the official [Anchore Syft releases](https://github.com/anchore/syft/releases). The version used for the December 23, 2026 baseline was 1.58.0.

## Optional Git hooks

Hooks are not enabled by default. Enable local pre-commit and pre-push audits with:

```bash
./scripts/setup-license-hooks.sh
```

This sets repository-local `core.hooksPath` to `.githooks`. Setup refuses to replace a different existing local hooks path. Disable the Marron hooks with:

```bash
./scripts/remove-license-hooks.sh
```

The hook files remain after disabling. The audit script always works independently of Git hooks.

## SBOM generation

Install the CycloneDX tools once.

```bash
cargo install cargo-cyclonedx --version 0.5.10 --locked
npm install --global @cyclonedx/cdxgen@12.9.3
```

Generate the SBOM set with `./scripts/generate-sbom.sh`. Output is written to `target/license-compliance/sbom/`.

| File | Contents |
| --- | --- |
| `rust-all-features-all-targets.cdx.json` | Cargo dependencies across all features and target platforms, including development and build dependencies |
| `rust-runtime.cdx.json` | Cargo dependencies reachable from normal runtime dependencies |
| `frontend-full-lockfile.cdx.json` | All pnpm lockfile package variants, including development and optional packages |
| `frontend-runtime.cdx.json` | Frontend production dependency graph |

Each file includes CycloneDX metadata with the generation timestamp, Marron version, and dependency scope. Component license expressions come from Cargo package metadata or npm registry metadata. An unavailable license remains empty and is called out by the audit. These are source dependency SBOMs. Container-layer inventories are produced by the separate image scan command below.

## Third-party notices

Generate the license inventory and locally available license texts with `./scripts/generate-third-party-notices.sh`.

The default output is `target/license-compliance/THIRD-PARTY-NOTICES.txt`. It records each locked third-party package, its version, declared SPDX expression, and runtime, development, build, or optional scope. It includes license text files present in the local Cargo registry and installed Frontend package cache. Container package identifiers are listed from the image SBOMs. Complete OS package license texts are not copied into this file. License texts absent from the local source cache are listed explicitly and must be checked before a release. The December 23, 2026 baseline found 170 package license texts missing from the local caches.

## Container images

The lockfile audit covers Rust and Frontend packages. Container operating-system packages and image layers are a separate scope. Current image references are:

| Build or service | Image reference | Additional software declared by Marron |
| --- | --- | --- |
| Backend builder | `rust:1.95-bookworm` | Rust toolchain and Cargo build dependencies |
| Backend runtime | `debian:bookworm-slim` | `ca-certificates`, `curl`, and the Marron binary |
| Frontend builder | `node:20-alpine` | Corepack, pnpm, and Frontend build dependencies |
| Frontend runtime | `nginx:1.27-alpine` | Marron static Frontend files and nginx configuration |
| Database service | `postgres:18-alpine` | PostgreSQL server image |

These are mutable tags, not digest-pinned references. With Docker daemon access and Anchore Syft installed, run `./scripts/scan-container-images.sh`. It builds the `core` and `web` Compose services, pulls the `db` image, scans those images, and separately scans builder and final-stage base images. Results are written to `target/license-compliance/images/`. This scanner requires Docker daemon access and does not run as part of the lockfile audit.

## Adding a dependency

Before adding or updating a dependency:

1. Identify its exact version and SPDX license expression.
2. Review the upstream license text and any `NOTICE`, attribution, patent, trademark, or source-distribution conditions.
3. Check its complete transitive graph, optional dependencies, enabled features, platform-specific packages, and development-only dependencies.
4. Run `./scripts/check-licenses.sh` and review the JSON report.
5. Regenerate the SBOM and third-party notices before preparing a release.
6. Record any approved exception with an exact package name, version, license expression, and reason.

Avoid broad version ranges in exception records. A license change in a later version must be reviewed separately.

## License exceptions

The exception file is `config/license-exceptions.json`. It starts empty. Each entry must use this form:

```json
{
  "ecosystem": "cargo",
  "name": "example-crate",
  "version": "1.2.3",
  "license": "MPL-2.0",
  "reason": "Reviewed the source distribution and approved this exact version for the stated use."
}
```

Use `cargo` or `npm` for those lockfile ecosystems. For container package exceptions, use the package URL ecosystem value reported by Syft, such as `deb`, `apk`, or `golang`, along with the exact package name, version, and individual license identifier. The package, exact version, and license evidence must match a scanned image. Wildcards and version ranges are rejected. Keep the rationale specific enough for a release reviewer to understand the decision. Exceptions are technical allowlist records. They do not replace legal review where interpretation is needed.

## Handling findings

Do not remove or replace a dependency automatically when a prohibited or review-required license is found. Identify its package version, dependency path, direct or transitive status, and whether it is part of the runtime graph. Check the upstream license text and available alternatives. Record technical facts separately from any legal conclusion. Keep the audit failing until a dependency has been reviewed, changed through an approved development task, or covered by a narrowly scoped exception.

### Initial inventory notes

The December 23, 2026 baseline checked 328 Cargo dependencies and all 152 Frontend lockfile packages. No GPL, AGPL, or SSPL license expression was found in either lockfile ecosystem. Every Frontend package was allowlisted. No tracked `vendor`, `vendored`, or `third_party` dependency directory was found. Cargo has one review finding, `webpki-roots 1.0.12`, a transitive runtime dependency through `sea-orm 2.0.4` and `sqlx-core 0.9.1`, with SPDX license `CDLA-Permissive-2.0`. Its license text is present in the Cargo registry cache. CDLA-Permissive-2.0 is outside Marron's initial allowlist and remains a review finding. No dependency was removed or replaced as part of the compliance tooling work.

The `r-efi 6.0.0` manifest declares `MIT OR Apache-2.0 OR LGPL-2.1-or-later`. The expression has two allowlisted alternatives and is evaluated as an SPDX choice. It is not treated as an unconditional LGPL dependency.

The December 23, 2026 container baseline scanned the locally built Core and Web images, the Compose database service image, and every `FROM` base-image reference in both Dockerfiles. The three runtime images contained 232 package components. Syft metadata included GPL-family identifiers for 74 components in the Core image, 12 in the Web image, and 18 in the database image. Across the runtime images, the policy reported 104 components with GPL-family evidence, 38 requiring individual review, and 24 with unknown license metadata. The Core image had 19 unknown entries, mainly Debian package license-file digests that Syft could not map to a named license. The database image had five entries without detected license metadata, including `postgresql 18.7`, `github.com/moby/sys/user v0.4.1`, `github.com/tianon/gosu v1.20.0`, and `golang.org/x/sys v0.1.0`. No AGPL or SSPL identifiers were found in the three runtime image SBOMs.

The two builder images contained 638 package components. Their reports had 236 components with GPL-family evidence, 58 review-required components, and 110 components with unknown license metadata. The Rust builder base image reported 225 GPL-family components, including three AGPL-family entries. Those AGPL findings were `libwmf-0.2-7 0.2.12-5.1`, `libwmf-dev 0.2.12-5.1`, and `libwmflite-0.2-7 0.2.12-5.1`, each marked as a transitive image package by Syft. The Node builder base image reported 11 GPL-family components. These build-only results also fail the audit. They are kept separate from the final service-image results because the builder filesystems are not shipped as Marron runtime images.

Examples of runtime package metadata with GPL-family evidence include Debian packages `bash 5.2.15-2+b13`, `coreutils 9.1-1`, `curl 7.88.1-10+deb12u15`, and Alpine packages `busybox 1.37.0-r12` and `apk-tools 2.14.6-r3`. The database image also reported Alpine `bash 5.3.9-r2`, `busybox 1.38.0-r9`, and `apk-tools 3.0.12-r0`. These are image package findings. The JSON and Markdown audit reports include the image, package version, reported license identifiers, whether the package is marked direct or transitive in the image dependency graph, and available `required_by` relationships. The `postgresql 18.7` component in the database image did not have detected license metadata.

The Syft records include multiple license identifiers sourced from package copyright metadata. Some can relate to different files, utilities, or subcomponents within a source package. These results are evidence requiring package/file-level review and do not by themselves establish that every installed binary is distributed under every listed license. The SBOMs preserve the evidence and the image/package versions for follow-up. No dependencies or base images were removed or replaced during this implementation.

The image SBOMs are stored under `target/license-compliance/images/` and include the scanned image ID, source tag, Marron version, scan timestamp, source-tree SHA-256 fingerprint, and runtime or build-only scope. Re-run `./scripts/scan-container-images.sh` whenever a Dockerfile, Compose service image, or relevant build-context file changes. Image tags are mutable, so review the recorded image IDs for each release.
