# Releasing

For maintainers. A version tag publishes the Docker image to two registries, with the same digest:

- `ghcr.io/thomhurst/route127-azure`, which is built, tested and signed there.
- `docker.io/tomhurst/route127-azure`, a copy. The Docker Hub account is `tomhurst`, without the second `h`.

[`release.yml`](https://github.com/thomhurst/Route127/blob/main/.github/workflows/release.yml) does the work.

## Set up once

1. In **Settings > Environments**, create `release`. Add yourself as a required reviewer, and allow only tags that match `v*`. The workflow stops when nobody has to approve.
2. Create `docker-hub`, and allow only tags that match `v*`. Add the variable `DOCKERHUB_USERNAME` with `tomhurst`, and the secret `DOCKERHUB_TOKEN` with a Docker Hub access token that can read and write. Do not store the token as a repository secret, because every workflow could read it.
3. Create the public repository `route127-azure` on Docker Hub.
4. GitHub makes a new package private. After the first run has pushed an image, open the package settings, make it public, and check that it is linked to this repository. A dry run is enough. A public package cannot become private again.

## Release

1. Optional: start **Release** by hand for a dry run. It does everything except publishing. It leaves images without a tag in the GitHub registry.
2. Tag a commit on `main`, and push the tag:

   ```bash
   git tag v1.2.3 <commit>
   git push origin v1.2.3
   ```

3. When the tests have passed, approve the `release` environment.
4. Check the release on both architectures: pull it, send and receive a message, and run the `gh attestation verify` command from the release notes.

| Git tag | Image tags |
|---|---|
| `v1.2.3` | `1.2.3`, `1.2`, `1`, `latest` |
| `v1.3.0-rc.1` | `1.3.0-rc.1` |
| `v0.4.0` | `0.4.0`, `0.4`, `latest`. There is no `0`, because minor versions can break before 1.0 |

A full version never moves. The others move only to a higher version, so a fix for an old line does not change `latest`.

The workflow does not publish the NuGet package. Use the same version for it.

## Repeat a failed release

Choose **Re-run failed jobs**, not **Re-run all jobs**. The failed jobs then use the images that were already built and tested, and skip what is already published. Running all jobs builds new images, and stops if the version is already published.

If the tag has to point to another commit, and nothing is published under the version, delete the tag and push it again. If the version is published, use the next one.

## Withdraw a bad release

Release a fixed version first, if you can. It moves `latest` and the short tags away from the bad one.

If you cannot, point the tags back at the last good version in both registries. Log in to them first:

```bash
docker/publish.sh move ghcr.io/thomhurst/route127-azure <good digest> 1.2 1 latest
docker/publish.sh move docker.io/tomhurst/route127-azure <good digest> 1.2 1 latest
```

Then edit the GitHub release: say what is wrong at the top, and mark it as a pre-release. Keep the bad version in the registries, because deleting it breaks builds that pin it. Delete it only when it is dangerous to run, such as when it contains a secret. Never use its number again.

## Security fixes

[`release-scan.yml`](https://github.com/thomhurst/Route127/blob/main/.github/workflows/release-scan.yml) compares the latest release with known fixes each week, and opens an issue when some are missing. It reads the list of software of the release, which includes the .NET packages inside the server. Dependabot proposes new base images. Merge its update, then release a patch.

## Test the tooling

```bash
python3 -B -m unittest discover -s scripts/workflows -p 'Release*Tests.py'
docker/test-publish.sh
```

The release runs both before it builds anything.
