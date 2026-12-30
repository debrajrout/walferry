# Releases

Only trial versions such as `0.1.0-rc.1` exist so far. This page is for the maintainer, and shows how anyone can check a release later.

## Make a release

1. Set the version in `Cargo.toml`, run `cargo build` so that `Cargo.lock` follows, and rename `## Unreleased` in
   `CHANGELOG.md` to `## 0.1.0`.
2. When `ci` is green on `main`, push a tag:

   ```sh
   git tag v0.1.0 && git push origin v0.1.0
   ```

3. The [release workflow](.github/workflows/release.yml) builds for amd64 and arm64, runs the crash and edge-case tests
   on both, pushes the image, signs everything, and makes a **draft** release.
4. Read the draft on GitHub and publish it. The image is public as soon as the workflow has pushed it, before that.
5. Put the new version in `examples/quickstart/compose.yaml` and in the `docker run` line of `README.md`.

The tested image is the one that is pushed, and the program in the download comes out of that same image. A version
with a dash, such as `0.1.0-rc.1`, is marked as a pre-release. A version is never replaced: if something is wrong, make a new one.

To rehearse, start the workflow by hand from the Actions page. It builds and tests, but pushes and signs nothing.

## Check a release

The signature says which workflow, in which repository and from which commit, made a file. There is no secret key:
GitHub gives the workflow a certificate for a few minutes, and the signature is written to a public log.

```sh
gh attestation verify walferry-0.1.0-linux-amd64.tar.gz --repo debrajrout/walferry
gh attestation verify oci://ghcr.io/debrajrout/walferry:0.1.0 --repo debrajrout/walferry
```

## Where the program runs

Linux on amd64 and arm64, with glibc 2.34 or newer. Each release is started on Debian 12 and 13, Ubuntu 22.04 and
24.04, Rocky Linux 9 and Amazon Linux 2023. On arm64 the system must use memory pages of 4 KB, which is the default
on these systems. The licenses of everything inside are in `THIRD-PARTY-LICENSES`, next to the program.
