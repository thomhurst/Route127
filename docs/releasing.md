# Releasing

For maintainers. Publishing a release on GitHub publishes, with the version from its tag:

- the Docker image `ghcr.io/thomhurst/route127-azure`, which is built, tested and signed there.
- a copy of that image with the same digest, `docker.io/tomhurst/route127-azure`. The Docker Hub account is `tomhurst`, without the second `h`.
- the NuGet packages `Route127.Azure`, `Route127.Azure.Testcontainers` and `Route127.Azure.Aspire.Hosting`. The last two start the image with their own version.

[`release-draft.yml`](https://github.com/thomhurst/Route127/blob/main/.github/workflows/release-draft.yml) keeps a draft release, and [`release.yml`](https://github.com/thomhurst/Route127/blob/main/.github/workflows/release.yml) does the rest.

## Set up once

1. On nuget.org, open **Trusted Publishing** and add a policy for the owner `thomhurst`, the repository `Route127`, the workflow file `release.yml` and the environment `release`. Let it publish new packages, and give it a glob pattern that matches every package of the release, such as `Route127.Azure*`. Otherwise a release can stop after it has published only some of them. No API key is needed.
2. On Docker Hub, create the public repository `route127-azure`, and an access token that can read and write.
3. In **Settings > Environments**, create `release`, and allow only tags that match `v*`. Add:
   - the variable `NUGET_USER`, with the name of the nuget.org profile
   - the variable `DOCKERHUB_USERNAME`, with `tomhurst`
   - the secret `DOCKERHUB_TOKEN`. Do not make it a repository secret, because every workflow could read it.
4. GitHub makes a new container package private. Start **Release** by hand once for a dry run, which pushes an image. Then open the settings of the package, make it public, and check that it is linked to this repository. A public package cannot become private again.

## Release

Each push to `main` updates the draft release: its target is the newest commit, and its notes list the merged pull requests. The suggested version is one step above the last release, such as `v1.2.4` after `v1.2.3`, or `v1.0.0-rc.2` after `v1.0.0-rc.1`. The first one is `v0.1.0`.

1. Optional: start **Release** by hand for a dry run. It builds and tests everything, and publishes nothing. It leaves images without a tag in the GitHub registry.
2. Open the draft. To release another version, change its tag, for example to `v1.3.0`. Later pushes keep a tag that is higher than the suggestion.
3. Edit the notes last, because each push to `main` writes them again.
4. Publish it. There is no other approval. The workflow tests the commit, the package and the images on both architectures before it publishes any of them, which takes a while. Until then, the release is visible but cannot be installed.
5. Check the release on both architectures: pull the image, send and receive a message, and run the `gh attestation verify` command from the notes.

| Git tag | Image tags |
|---|---|
| `v1.2.3` | `1.2.3`, `1.2`, `1`, `latest` |
| `v1.3.0-rc.1` | `1.3.0-rc.1` |
| `v0.4.0` | `0.4.0`, `0.4`, `latest`. There is no `0`, because minor versions can break before 1.0 |

A full version never moves. The others move only to a higher version, so a fix for an old line does not change `latest`.

## Repeat a failed release

Choose **Re-run failed jobs**, not **Re-run all jobs**. The failed jobs then use the images that were already built and tested, and skip what is already published. Running all jobs builds new images, and stops if the version is already published.

If the commit itself has to change, fix it on `main` and publish the next version. Say in the notes of the failed release that it was not published, or delete it when nothing was.

## Withdraw a bad release

Release a fixed version first, if you can. It moves `latest` and the short tags away from the bad one.

If you cannot, point the tags back at the last good version in both registries. Log in to them first:

```bash
docker/publish.sh move ghcr.io/thomhurst/route127-azure <good digest> 1.2 1 latest
docker/publish.sh move docker.io/tomhurst/route127-azure <good digest> 1.2 1 latest
```

Then edit the GitHub release: say what is wrong at the top, and mark it as a pre-release. Keep the bad version in the registries, because deleting it breaks builds that pin it. Delete it only when it is dangerous to run, such as when it contains a secret. Never use its number again. On nuget.org, unlist the version: it cannot be deleted.

## Security fixes

[`release-scan.yml`](https://github.com/thomhurst/Route127/blob/main/.github/workflows/release-scan.yml) compares the latest release with known fixes each week, and opens an issue when some are missing. It reads the list of software of the release, which includes the .NET packages inside the server. Dependabot proposes new base images. Merge its update, then release a patch.

## Test the tooling

```bash
python3 -B -m unittest discover -s scripts/workflows -p 'Release*Tests.py'
docker/test-publish.sh
```

The release runs both before it builds anything.
