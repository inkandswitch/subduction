# Releasing

Every package is released by pushing a tag to a commit on `main` (npm
prereleases may also come from [other branches](#prereleases-from-other-branches)). A GitHub
Actions workflow then publishes it with trusted publishing (OIDC, so no
long-lived registry token is stored), after an environment approval. Workflow
steps are single commands; the logic lives in `scripts/js-release.py` (npm) and
`cargo xtask crates` (crates).

| What | Tag | Workflow | Approval |
|---|---|---|---|
| `@automerge/subduction` (`subduction_wasm/`) | `subduction-js-v<version>` | [Publish JS package](.github/workflows/publish-js.yml) | `npm` |
| `@automerge/sedimentree` (`sedimentree_wasm/`) | `sedimentree-js-v<version>` | [Publish JS package](.github/workflows/publish-js.yml) | `npm` |
| `@automerge/automerge-subduction` (`automerge_subduction_wasm/`) | `automerge-subduction-js-v<version>` | [Publish JS package](.github/workflows/publish-js.yml) | `npm` |
| Each publishable crate, e.g. `subduction_core` | `<crate>-v<version>`, e.g. `subduction_core-v0.19.0` | [Publish crates](.github/workflows/publish-crates.yml) | `crates-io` |
| Container image `ghcr.io/inkandswitch/subduction` (`nix/docker.nix`) | `subduction_cli-v<version>` (the crate's tag) | [Container image](.github/workflows/docker.yml) | `ghcr` |

The tag's version must match the package's manifest at the tagged commit.

## npm packages

### Preparing

```sh
./scripts/js-release.py prepare subduction   # or sedimentree, automerge-subduction
```

Enter the new version when prompted. This updates `package.json`, the crate's
`Cargo.toml`, the workspace dependency, and `Cargo.lock`. Commit, merge to
`main`, and wait for CI.

### Publishing

Push the package's tag pointing to the CI-green release commit on `main`:

```sh
git tag -a subduction-js-v0.24.0 <release-commit> -m 'Release @automerge/subduction 0.24.0'
git push <remote> refs/tags/subduction-js-v0.24.0   # the inkandswitch/subduction remote
```

Stable versions publish to `latest`; prereleases such as
`subduction-js-v0.25.0-rc.1` publish to `next`.

Review the tagged commit and build artifact, then approve the `npm` environment
deployment. The run's summary shows the commit, whether it is on `main`, and the
dist-tag. The publish step checks that the tarball is the tagged package and
version, and skips the upload if npm already has that version.

### Prereleases from other branches

To let people try work that has not merged yet, publish a prerelease from the
branch it is on. Choose a prerelease name for the work, e.g. `watch`, and on the
branch run:

```sh
./scripts/js-release.py prepare subduction   # enter e.g. 0.25.0-watch.1
```

Commit the bump, push the branch to the inkandswitch/subduction remote, then tag
the commit and push the tag as above:

```sh
git tag -a subduction-js-v0.25.0-watch.1 <commit> -m 'Prerelease @automerge/subduction 0.25.0-watch.1'
git push <remote> refs/tags/subduction-js-v0.25.0-watch.1
```

It publishes to the npm dist-tag named by the first prerelease identifier, so
users install it with `npm install @automerge/subduction@watch`, and `latest`
and `next` do not move. Releasing `0.25.0-watch.2`, `.3`, … the same way
moves `watch` to each in turn.

The release workflow decides from the tagged commit:

| Commit | Version | Dist-tag |
|---|---|---|
| On `main` | stable, e.g. `0.25.0` | `latest` |
| On `main` | prerelease, e.g. `0.25.0-rc.1` | `next` |
| On another branch only | prerelease, e.g. `0.25.0-watch.1` | `watch` |
| On another branch only | stable | refused |
| On no branch of the remote | any | refused |

For a branch prerelease the first prerelease identifier must be lowercase
letters, digits and hyphens, start with a letter, and not be `latest`, `next`,
or something npm reads as a version range (`x`, `v2`). `prepare` says which
dist-tag a version would get.

Things to know:

- Tests run on pull requests, not on every branch push, so open a (draft) pull
  request for the branch to get CI before tagging. The release run itself only
  builds and smoke-tests the package.
- The `npm` approval is the only review a branch commit gets before it
  publishes. The summary marks it as not on `main`; review the commit before
  approving.
- npm versions are global and permanent: pick a prerelease name specific to the
  work, so two branches never want the same version.
- The bump commit is on the branch. If the branch merges, `main` carries the
  prerelease version until the next `prepare`, which is fine; or drop or revert
  the bump before merging.
- Dist-tags stay after the work merges. Remove an obsolete one with
  `npm dist-tag rm @automerge/subduction watch`; the versions stay installable.

Tests for the script: `python3 scripts/test_js_release.py`.

## Crates

### Preparing

```sh
cargo xtask crates prepare minor   # or major, patch
```

This bumps every crate without `publish = false` at the given level, updates
its `[workspace.dependencies]` entry, and refreshes `Cargo.lock` offline. It
then checks the result with `cargo metadata --locked`, which may download
dependency manifests that are not cached. It restores the original files if any
step fails. If you interrupt it (Ctrl-C), it does not; run
`git restore Cargo.toml Cargo.lock '*/Cargo.toml'` to undo a partial bump. It
only bumps stable versions; set prerelease versions by hand. It prints the tags
to push.

In 0.x, use `minor` for new features or breaking changes and `patch` for fixes.
The `semver` workflow on pull requests flags breaking changes, which need
`minor`. It does not flag new features; choose `minor` for those yourself.

Merge the release commit to `main` and wait for CI.

Tests for the crates tool: `cargo test -p xtask`.

### Publishing

Check out the CI-green release commit, tag the crates to release, and push the
tags:

```sh
git switch --detach <release-commit>
cargo xtask crates tag
cargo xtask crates push-tags
```

`tag` creates `<crate>-v<version>` at `HEAD` for every publishable crate whose
current version is not on crates.io yet, and refuses to move a tag that already
points elsewhere. To release only some crates, tag them by hand instead, e.g.
`git tag subduction_core-v0.19.1`.

`push-tags` checks every `<crate>-v<version>` tag at `HEAD` against its manifest
and checks that `HEAD` is on the remote's `main`, before pushing anything. It
then pushes the tags one per `git push` (GitHub starts no workflow for a single
push of more than three tags), dependencies first, so a run that starts before
the last push still sees every sibling it needs. Re-running it is a no-op for
tags already pushed.

A release run publishes every crate tagged at its commit that crates.io does not
have yet, so crates tagged together release together whichever tag's run starts
first. The run:

1. Checks that the commit is on `main`, that `Cargo.lock` is current, and that
   every publishable crate's non-dev dependency on a sibling is publishable and
   requires `^<sibling's current version>`.
2. Plans the release from the crate tags at the commit. It fails if a tag's
   version differs from the manifest, if a tagged crate has never been
   published, or if a crate to publish needs a sibling version that is neither
   on crates.io nor tagged at the commit; the error names the tag to add.
3. Runs `cargo-semver-checks` on the planned crates against crates.io.
4. Waits for approval of the `crates-io` environment. The plan is in the run's
   summary.
5. Publishes the planned crates in dependency order.

Runs for tags pushed later find their crates already published and stop at the
plan. If a run starts before all the tags arrive, it publishes the crates tagged
so far, and a later run asks for a second approval for the rest. A tag pushed
while a run waits for approval is published by its own run, not by the waiting
one.

The `crates-io` environment's required reviewers are the approval gate: anyone
who can push a tag can start a release, but only a reviewer can let it publish.

Publishing many crates is not atomic. If a run fails partway, re-run it: crates
already on crates.io are skipped. If a re-run fails because a version already
exists, wait a few minutes for the crates.io index to catch up and run it again.

## Container image

The `subduction_cli-v<version>` tag that releases the CLI crate also publishes
the container image. The run builds the image for amd64 and arm64 with Nix,
smoke-tests each (`scripts/docker-smoke-test.sh`), checks that the tag matches
the image version, and waits for approval of the `ghcr` environment. It then
pushes `:<version>-amd64` and `:<version>-arm64`, and joins them into
`:<version>`. A version without a prerelease suffix also moves `:latest`.

The image publishes with the workflow's `GITHUB_TOKEN`, so it needs no stored
secret. GHCR makes a new package private: after the first publish, make
`ghcr.io/inkandswitch/subduction` public in the package settings.

## Adding a package

Trusted publishing cannot create a package. Publish the first version of a new
crate or npm package by hand, then add a trusted publisher for it on the
registry: repository `inkandswitch/subduction`, workflow `publish-crates.yml`
with environment `crates-io` for a crate, or workflow `publish-js.yml` with
environment `npm` for an npm package.
