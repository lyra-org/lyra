# Development

Install [rustup](https://rustup.rs/) before working from a checkout. Cargo uses
[`rust-toolchain.toml`](../rust-toolchain.toml) to select and install the pinned Rust release and Clippy.
Local builds also require C/C++ build tools; the [Dockerfile](../Dockerfile) records the Linux
build dependencies.

Plugin test traces are stored with [Git LFS](https://git-lfs.com/). Run `git lfs install` once
before cloning, or `git lfs pull` in a checkout made without it; otherwise the traces are pointer
files and the plugin scenarios fail.

Before submitting changes, run the lint checks used by CI and the server and database tests:

```bash
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked -p lyra-server -- -D warnings
cargo test --locked -p lyra-server -p lyra-db --features docgen
```

The second Clippy run lints the server without its `testing` and `docgen` features, which
other members turn on in the workspace run. The tests run with `docgen` because it adds those
that check routes against the generated OpenAPI document, such as the reserved plugin ids, and
leaves none out.

The transcoding tests read the audio they are served back with Symphonia, aac-decoder and ropus.
Their `ffmpeg` feature reads it with FFmpeg's `ffprobe` and `ffmpeg` programs instead, and checks
that both readers agree. It needs both programs on `PATH`, from an FFmpeg built with libopus, as
of n9.1, which wrote the test inputs (see `lyra-server/tests/assets/transcoding/PROVENANCE.md`).
Run it before a release, and after changing how audio is transcoded:

```bash
cargo clippy --locked -p lyra-server --features ffmpeg --all-targets -- -D warnings
cargo test --locked -p lyra-server --features ffmpeg
```

To run Clippy with the image’s build dependencies:

```bash
docker build --target clippy .
```

Keep GitLab’s **Pipelines must succeed** merge check enabled, including on forks.

Rust formatting uses nightly separately from the pinned build toolchain:

```bash
rustup toolchain install nightly --component rustfmt
cargo +nightly fmt
```

Development builds carry only the debug information backtraces need. For a debugging session, set
`CARGO_PROFILE_DEV_DEBUG=full` to have a debugger show variables too.

When updating `rust-toolchain.toml`, resolve new lint and test failures in the same change.

See [testing](testing.md) for plugin scenarios and Luau tests, and [commit conventions](commits.md) when preparing changes.

## Cargo installation

For local development, install the build prerequisites above, then install the server from a checkout so the pinned toolchain applies:

```sh
cargo install --locked --path lyra-cli
lyra serve
```

For a frontend, build [lyra-web](https://github.com/lyra-org/lyra-web) and set `LYRA_STATIC_DIR` to its output. Settings and `config.json` are described in [configuration](https://lyra.pub/guides/configuration/).

See [plugin repositories](plugin-repositories.md) to install plugins.

## Versions and releases

The `lyra-*` crates share the server version, set once under `[workspace.package]` in the root
`Cargo.toml`. Between releases, `main` carries the next version as a numbered development
version, starting at `-dev.0`, such as `0.0.2-dev.0`, and every plugin manifest in the repository
declares the same `lyra` version. Tests check that they match.

Images of tagged versions ship the [lyra-web](https://github.com/lyra-org/lyra-web) commit in
[`web.rev`](../web.rev); other images ship lyra-web's `main` at build time. Every image records its
lyra-web commit in the `pub.lyra.web.revision` label. Images of tagged versions are built with the
release profile's fat LTO, other images with thin LTO.

Plugins reach servers only through the releases in `versions.json`, which on `main` are offered to
the development version. When a batch of changes is ready for testers, such as a settled database
change, publish a development version from `main`:

1. Bump the development number, such as `0.0.2-dev.0` to `0.0.2-dev.1`, in the workspace and
   every in-repository `lyra`, bump `version` in each plugin whose files changed since the
   previous `versions.json` entry's commit, not counting `lyra`, and set `web.rev` to the
   lyra-web commit to ship, usually its `main`.
2. Commit as `release: publish 0.0.2-dev.1`, and tag that commit `v0.0.2-dev.1`.
3. If any plugin changed, add that commit to the top of `versions.json` as described in
   [plugin repositories](plugin-repositories.md#releases), and commit as
   `plugins: release the official catalog as 0.0.2-dev.1`.
4. Push the commits and the tag together.

After a release, the first development version published is `-dev.1`; `-dev.0` only marks `main`
until then.

To release a version:

1. Set the workspace version and every in-repository `lyra` to it, bump `version` in each plugin
   whose files changed since the previous release, not counting `lyra`, and set `web.rev` to the
   lyra-web commit to ship.
2. Commit as `release: publish 0.0.2`. Run the Clippy and test runs above, the `ffmpeg` ones
   included, and tag that commit `v0.0.2` only if they pass.
3. Add that commit to the top of `versions.json`, and commit as
   `plugins: release the official catalog as 0.0.2`.
4. Move `main` to the next development version, such as `0.0.3-dev.0`, in the workspace and every
   in-repository `lyra`. Set `PREVIOUS_RELEASE` in
   [`lyra-db/src/migration.rs`](../lyra-db/src/migration.rs) to the released version, empty
   `STEPS`, delete the steps' files and `mod` lines, and commit as
   `release: start 0.0.3 development`.
5. Push the commits and the tag together.
6. In lyra-web, tag the commit that `web.rev` holds at the release with the same tag, such as
   `v0.0.2`, and push that tag. lyra-web has no tags for development versions.

CI publishes images to `registry.lyra.pub/lyra/lyra` under these tags:

| Tag | Image |
| --- | --- |
| `latest` | the newest release |
| `dev` | the newest release or development version |
| `main` | the newest commit on `main` |
| `<branch>` | the newest pipeline run by hand on that branch, with `/` replaced by `-` |
| `0.0.2`, `0.0.2-dev.1` | that version |
| `sha-<commit>` | that commit |

Tagging an older version, such as a hotfix release, moves neither `latest` nor `dev` past a newer
one. Pipelines refuse branches whose tag would be `latest`, `dev`, a version, or a `sha-` tag.

CI checks the version line, `PREVIOUS_RELEASE`, `web.rev`, and every `versions.json` entry
against the one before it with [`ci/release-checks.sh`](../ci/release-checks.sh).

The `harmony-*` crates have their own version, released when Harmony is ready rather than with
each Lyra release. Plugins depend on the server version only, so a Lyra release may ship a `-dev`
Harmony version.

## Database migrations

The database records the version and the number of migration steps that created or last migrated
it. A server opens databases from the previous release, `PREVIOUS_RELEASE` in
[`lyra-db/src/migration.rs`](../lyra-db/src/migration.rs), and from any build of its own cycle up
to its own version, running the steps in `STEPS` the database has not run yet: all of them for the
previous release, and those past its recorded count for a build of the current cycle. It refuses
newer databases, older releases, and development builds of earlier cycles, so upgrading from
`0.0.2-dev.3` to `0.0.3-dev.0` goes through `0.0.2`. While `PREVIOUS_RELEASE` is unset, before the
first release, every stamped version up to the server's own opens. CLI commands that open the
database, such as `settings reset`, refuse one the server would migrate or restamp.

Before running any step, the server copies the database and its write-ahead log beside them, named
after the stamp they hold: `lyra.db` from `0.0.3-dev.0` with one step run is copied to
`lyra.db.from-0.0.3-dev.0.steps-1` and `.lyra.db.from-0.0.3-dev.0.steps-1`, and a previous release
without a step count to `lyra.db.from-0.0.2`. Backups are never overwritten: one of the same name
with the same contents is kept as it is, and one with other contents gets a numbered sibling such
as `lyra.db.from-0.0.2.1`. A copy is written under a `.tmp` name and renamed once complete, so a
file named as a backup is never a partial one.

Any change to stored data, such as a renamed key, a new required value or a moved edge, needs a
step appended to `STEPS` that rewrites the shape before it into the one after. While
`PREVIOUS_RELEASE` is unset, before the first release, add no steps. Within a cycle `STEPS` is
append-only: once a step is on `main`, never edit, reorder or remove it, since databases already
count it as run; fix a mistake with a new step. The steps run after the current root aliases and
indexes exist, in one transaction with them and the new stamp, so a failed step leaves the database
as it was.

Steps are matched by count, not identity. Local branches that share a development version and
append different steps treat each other's databases as already migrated, so recreate the database,
or restore its backup, when switching between such branches.

### Writing a step

A step lives for one cycle: the release that ships it is the last to need it, and starting the next
cycle deletes it. Write it so that deleting it touches nothing else:

- Put each step in its own file, `lyra-db/src/migration/<change>.rs`, exposing one `run` function
  with the `Step` signature. Its `mod` line and its `STEPS` entry are the only lines outside that
  file.
- Keep it self-contained. Query agdb directly and spell out the aliases, keys and values of the
  shapes it reads and writes, rather than using stored-data types or helpers, which keep changing
  after the step lands while the step must keep doing what it did.
- Change no other code for its sake. Current code reads only the new shape, and no helper, fixture
  or optional field elsewhere exists just to serve a step.
- Keep its tests in the same file. Seed the shape before it directly, run the step, and read the
  result through the current code.

## Docker builds

Full image builds require a lyra-web commit SHA in `LYRA_WEB_GIT_HASH`. To build with the one in
`web.rev`, as CI does for tagged versions:

```sh
docker build \
  --build-arg LYRA_GIT_HASH="$(git rev-parse HEAD)" \
  --build-arg LYRA_WEB_GIT_HASH="$(cat web.rev)" \
  -t lyra:local .
```

To build with lyra-web's current `main` instead, as CI does for other pipelines, pass
`LYRA_WEB_GIT_HASH=$(git ls-remote https://github.com/lyra-org/lyra-web.git refs/heads/main | cut -f1)`.

BuildKit keeps Cargo's build directories between builds, so a build compiles only what changed. CI
keeps BuildKit's state in the runner's `/cache` volume; the pipeline after that volume is removed
builds from nothing. GitLab gives protected branches and tags a separate volume from the others, so
version tags reuse what `main` built only while `v*` is a protected tag.
