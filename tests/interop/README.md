# Interop scenarios

Small test programs that use the official Azure Service Bus SDKs of other languages against an emulator. All languages run the scenarios in [scenarios.md](scenarios.md). You need only Docker and Bash.

The Java SDK is different: [java](java/README.md) builds and runs Microsoft's own tests, and has a smoke test that CI runs on every pull request.

[tls](tls) tests the port with TLS, with a small program for each SDK. The certificate to trust is their only extra setting, except that Go also needs the name of the server:

```bash
docker build -f docker/Dockerfile -t route127-azure:local .
tests/interop/tls/run.sh
```

It covers the .NET and JavaScript SDKs over secure WebSockets, Java, Python, Go and JavaScript over AMQP, and the administration clients of Java, Python and Go. Add names such as `go` to run only some, or `--image` first to test another image. The containers share a network without internet access, because their connection strings do not have `UseDevelopmentEmulator=true`.

[connecting](connecting) has the programs of [docs/connecting.md](../../docs/connecting.md), and runs them without changes, on the network of the server so that `localhost` works:

```bash
tests/interop/connecting/run.sh
```

It needs Python 3 too, and has the same options as the TLS test. It first checks that the code on the page is the code in this directory. Lines with `docs:start` and `docs:end` mark the parts of a file that the page shows. Without them it shows the whole file. After a change, copy the code that the error prints to the page.

[azure-cli](azure-cli) shows which `az servicebus` commands of the Azure CLI work against Route127:

```bash
tests/interop/azure-cli/run.sh
```

[None of them work](../../docs/compatibility.md#azure-cli), so CI does not run it. It prints a table with the request of each command and the answer, and writes the full logs to `results/azure-cli`. The CLI cannot sign in at Route127, so a small stand-in answers the sign-in and the list of subscriptions. The Service Bus requests go to Route127. The containers have no internet access, use made-up ids and never touch your own `az` configuration. The run fails only when it cannot start, or when a command sends no request to Route127.

## Run

From the repository root, run every language in every version. This builds the Route127 image, and starts a new server container with [Config.json](Config.json):

```bash
tests/interop/route127.sh
```

To run only some languages, add the names of their directories, for example `tests/interop/route127.sh python`. To use an image that you have already built, add `--image route127-azure:local`. The log of the server is `server.log` in the results.

### Another emulator

`run.sh` runs the same scenarios against any server:

1. Start a new container of it with [Config.json](Config.json), on a Docker network that the tests can join. Use a new container for each run, because a failed scenario can leave messages behind.
2. Run the scenarios. Replace `<network>` and `<host>`.

   ```bash
   tests/interop/run.sh --network <network> \
     "Endpoint=sb://<host>:5672;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;"
   ```

   The scenarios that manage entities or rules over HTTP use the same port, as Route127 allows. JavaScript 7.9.5 manages entities only over HTTPS: scenario 19 uses port 5671, and trusts the certificate that Route127 offers at `/.route127/certificate.pem`. It fails with a server that has neither.

`SAS_KEY_VALUE` is literal text, not a secret. To keep the tests away from real namespaces, the runner refuses a connection string that does not contain `UseDevelopmentEmulator=true` exactly once, or that names a host with `.servicebus.` in it, such as `example.servicebus.windows.net`.

### Options and results

Both scripts have these options. `--network` is only for `run.sh`.

| Option | Meaning | Default |
|---|---|---|
| `--network` | Docker network of the test containers | `bridge` |
| `--results` | Directory for the result table and the container logs | `results/interop` |
| `--time-limit` | Seconds that one language may take in one version, without the image build | `600` |
| `--latest` | Run only the latest release of each SDK, with the column and entities of its last pinned version | |

The runner prints one table, scenario by SDK version, and also writes it to the job summary in GitHub Actions. The run fails when:

- a scenario failed, was skipped or is `missing`, which means that it reported no result
- a language reported fewer scenarios than `languages.txt` expects
- a scenario ran although `scenarios.md` says that it does not
- a container did not report the SDK version that was asked for, exited with an error, or reached the time limit

[interop-route127.yml](../../.github/workflows/interop-route127.yml) runs all languages on pull requests that change the server or the scenarios, and every night. Every night it also tests the latest releases, which only reports.

## Add a scenario

1. Write the test, and add its entities to `Config.json`: one queue or topic for each scenario, SDK and version, with every option written out.
2. Change its cells in `scenarios.md` to `runs`, and raise the number in `languages.txt`.

Do not limit how long a call took, because a busy machine can make every call slow. A test that takes longer than 60 seconds fails. To show that a wait ends when it should, make sure that a client that ignores it would wait for longer than that.

If you adapt an existing test, name the source as [THIRD-PARTY-NOTICES.md](../../THIRD-PARTY-NOTICES.md) describes.

## Add a language

1. Create a directory with a `Dockerfile`. The runner builds it with the argument `SDK_VERSION` and runs it with the environment variable `SERVICEBUS_CONNECTION_STRING`. Pin each version in a lock file. When the build argument `LATEST` is not empty, install the latest release instead, and use the entities of `SDK_VERSION`.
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

## Change the JavaScript packages

Each version has its own directory with a `package.json` and a lock file. Create the lock file of a version again with:

```bash
docker run --rm -v "$PWD/tests/interop/js/7.10.0:/work" -w /work node:24-slim npm install --package-lock-only
```

## Change the Go modules

Each version has its own lock file, `go/go-<version>.mod` with its `.sum`. The other modules have the versions that this release of the SDK asks for. Create the files of a version again with:

```bash
docker run --rm -v "$PWD/tests/interop/go:/work" golang:1.26-bookworm sh -c '
  version=1.11.0
  mkdir /module && cd /module && cp /work/*_test.go .
  go mod init route127/interop && go mod edit -go=1.25.0
  go get github.com/Azure/azure-sdk-for-go/sdk/messaging/azservicebus@v$version && go mod tidy
  cp go.mod /work/go-$version.mod && cp go.sum /work/go-$version.sum'
```

## Test the tooling

```bash
tests/interop/test.sh          # the runner, with a stand-in for a language
tests/interop/test.sh python   # the Python containers, against a closed port
tests/interop/test.sh js       # the JavaScript containers, against a closed port
tests/interop/test.sh go       # the Go containers, against a closed port
```

`.github/workflows/interop.yml` runs all of them on pull requests that change this directory. The unit tests in `tests/Route127.Azure.Admin.Tests` check `Config.json`.
