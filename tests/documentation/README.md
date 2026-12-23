# Examples of the documentation

Checks the examples of the pages for new users: [`README.md`](../../README.md), [`docs/intro.md`](../../docs/intro.md), [`docs/run-from-source.md`](../../docs/run-from-source.md) and [`docs/switching.md`](../../docs/switching.md). CI runs it for every pull request, in the `conformance` job.

```bash
python3 -B tests/documentation/examples.py check
python3 -B tests/documentation/examples.py run route127-azure:local
python3 -B tests/documentation/examples_tests.py
```

- `check` needs only Python 3. Every block of code must have a title that names a tested file in `tests/integrations` or `tests/interop/connecting`, and have the code of that file. When the file has lines with `docs:start` and `docs:end`, the block has only the code between them. In a `diff`, only the new side is compared. The old side is a setup for Microsoft's emulator, and nothing tests it.
- `run` does the same, and then runs the quick start of `README.md` from start to end, and the `docker run` command of `docs/switching.md`. It needs Docker, the .NET SDK and nuget.org. It gives the container a unique name and lets the operating system choose the host ports, so it can run beside a server that you started, or another run.
- `examples_tests.py` tests the check itself.

The pages have the name of the published image, and the tests use the one that you built. `IMAGE` in [`examples.py`](examples.py) is the published name. After a change there, the check names each page that differs. `run` also adds the version of the SDK from `Directory.Packages.props`, so that a new release of the SDK cannot fail a pull request.

Other pages have checks of their own: [`docs/connecting.md`](../interop/README.md), the C# code of `docs/in-process.md` in `tests/Route127.Azure.PackageConsumer`, and the C# code of `docs/aspire.md` and `docs/testcontainers.md` in `tests/Route127.Azure.ContainerPackageConsumer`. For those that name the image, `check` only compares the name.
