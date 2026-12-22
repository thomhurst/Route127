# Interop scenarios

Small test programs that use the official Azure Service Bus SDKs of other languages against an emulator. All languages run the scenarios in [scenarios.md](scenarios.md). You need only Docker and Bash.

The Java SDK is different: [java](java/README.md) builds and runs Microsoft's own tests, and has a smoke test that CI runs on every pull request.

## Run

1. Start a new server container with [Config.json](Config.json), on a Docker network that the tests can join. Use a new container for each run, because a failed scenario can leave messages behind.
2. From the repository root, run every language in every version. Replace `<network>` and `<host>`.

   ```bash
   tests/interop/run.sh --network <network> \
     "Endpoint=sb://<host>:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
   ```

To run only some languages, add the names of their directories, for example `python`.

`SAS_KEY_VALUE` is literal text, not a secret. To keep the tests away from real namespaces, the runner refuses a connection string that does not contain `UseDevelopmentEmulator=true` exactly once, or that names a host with `.servicebus.` in it, such as `example.servicebus.windows.net`.

| Option | Meaning | Default |
|---|---|---|
| `--network` | Docker network of the test containers | `bridge` |
| `--results` | Directory for the result table and the container logs | `results/interop` |
| `--time-limit` | Seconds that one language may take in one version, without the image build | `600` |

The runner prints one table, scenario by SDK version, and also writes it to the job summary in GitHub Actions. The run fails when:

- a scenario failed, was skipped or is `missing`, which means that it reported no result
- a language reported fewer scenarios than `languages.txt` expects
- a scenario ran although `scenarios.md` says that it does not
- a container did not report the SDK version that was asked for, exited with an error, or reached the time limit

## Add a scenario

1. Write the test, and add its entities to `Config.json`: one queue or topic for each scenario, SDK and version, with every option written out.
2. Change its cells in `scenarios.md` to `runs`, and raise the number in `languages.txt`.

If you adapt an existing test, name the source as [THIRD-PARTY-NOTICES.md](../../THIRD-PARTY-NOTICES.md) describes.

## Add a language

1. Create a directory with a `Dockerfile`. The runner builds it with the argument `SDK_VERSION` and runs it with the environment variable `SERVICEBUS_CONNECTION_STRING`. Pin each version in a lock file.
2. Make the container print these lines, and exit with an error when a test fails:

   ```text
   sdk: <version of the installed SDK>
   scenario <number>: passed
   ```

   Print one `scenario` line for each test, as soon as it ends. Any other word than `passed` is a failure. A scenario with several tests passes when all of them pass. The runner reads the whole output, so no other line may start with `scenario <number>: `.
3. Add its entities to `Config.json`, and its columns to `scenarios.md`.
4. Add one line to `languages.txt`, and the name of the directory to the matrix in `.github/workflows/interop.yml`.

## Change the Python packages

`python/requirements.in` lists the direct dependencies. Create the lock file of a version again with `pip-compile`:

```bash
docker run --rm -v "$PWD/tests/interop/python:/work" -w /work python:3.13-slim-bookworm sh -c '
  pip install -q pip-tools
  pip-compile -q --generate-hashes --strip-extras --no-header --pip-args "--only-binary=:all:" \
    -P azure-servicebus==7.15.0 -o requirements-7.15.0.txt requirements.in'
```

## Test the tooling

```bash
tests/interop/test.sh          # the runner, with a stand-in for a language
tests/interop/test.sh python   # the Python containers, against a closed port
```

`.github/workflows/interop.yml` runs both on pull requests that change this directory. The unit tests in `tests/Route127.Azure.Admin.Tests` check `Config.json`.
