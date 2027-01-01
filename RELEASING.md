# Releasing

Versions follow SemVer; the git tag `vX.Y.Z` is the release trigger.

## Steps

1. Update `CHANGELOG.md`: move `[Unreleased]` entries under a new
   `[X.Y.Z] — <date>` heading, and refresh the compare links at the bottom.
   That section is the release's page on GitHub, where links are absolute.
   When it is long, it holds a page (what is new, what a project has to
   change), and `docs/changes/X.Y.Z.md` every change.
   `scripts/release-notes.sh X.Y.Z` prints it, and refuses one that GitHub
   does not take.
2. Bump `version` in `core/Cargo.toml` (and any connector crate that
   changed) to `X.Y.Z`; commit `Cargo.lock`. Give the runtime's image in
   `examples/protected/docker-compose.yml` the tag `vX.Y.Z`.
   Give `version` and `appVersion` of `deploy/helm/vejas/Chart.yaml` `X.Y.Z`
   (`e2e/helm-render.sh` holds them to `core/Cargo.toml`).
3. Commit: `release: vX.Y.Z`.
4. Tag and push:
   ```bash
   git push origin master          # wait for ci and audit, then:
   git tag -a vX.Y.Z -m "vX.Y.Z"
   git push origin vX.Y.Z
   ```

Pushing the tag runs `.github/workflows/release.yml`, which:
- ends at once, with nothing published, when `scripts/release-notes.sh`
  refuses the version;
- builds the release binary (`vejas-runtime`, Linux x86_64), stripped, and
  attaches it plus its SHA-256 to the GitHub Release;
- builds and pushes the container image to
  `ghcr.io/cpoder/vejas-runtime:vX.Y.Z` and `:latest`;
- creates the GitHub Release with the CHANGELOG section as its notes.
- ends each of the two builds with a signed statement of the commit and the
  workflow that made it (`gh attestation verify`, see `SECURITY.md`). The step
  comes last: when it fails, the release is out all the same, without it.

5. Publish what readers see. Nothing does this for you:
   ```bash
   scripts/deploy-docs.sh vX.Y.Z   # the book at vejas.dev/docs, built from the tag
   scripts/deploy-site.sh          # vejas.dev, when site/ changed
   ```
   `pages.yml` carries `site/` to GitHub Pages only. vejas.dev is a static
   directory on a box shared with production, so these two stay manual. Before this
   step existed the book stayed on 2026-08-24 through nine releases.

Master goes first because a tag publishes at once: a red `ci` on a released commit
can only be fixed forward.

## A release of corrections, while master goes on

When master already holds what the next minor version brings, cut the release
from the last commit that has the corrections alone:

1. `git switch -c release/vX.Y.Z <that commit>`, then steps 1 to 3 above on it.
2. `git push origin release/vX.Y.Z`: `ci` and `audit` run on that branch as they
   do on master. Wait for both.
3. Tag that commit, and push the tag.
4. Bring the release's section of the changelog to master in a pull request: the
   entries leave `[Unreleased]` there, and the versions follow.

## Version discipline (ADR-0030)

The public HTTP API, `docs/CONTROL.md` and `docs/SUBJECTS.md` are a
**contract**: the enterprise tier and external integrators pin a version of
them. A breaking change to any of these is at least a minor bump while `0.x`,
called out in the changelog.
