# Fuzz corpus

Inputs for the fuzz tests. Each file is one input, as raw bytes. A test project embeds the files that it uses, so that its Native AOT binary has them too.

| Directory | Content | Used by |
|---|---|---|
| `go-amqp/marshal` | 215 encoded values, most of them malformed. Copied unchanged from [`internal/encoding/testdata/fuzz/marshal/corpus`](https://github.com/Azure/go-amqp/tree/99c560aeb8f6de0796d00a32490ee551bee22dfd/internal/encoding/testdata/fuzz/marshal/corpus) in `Azure/go-amqp`, under the MIT licence in [`go-amqp/LICENSE`](go-amqp/LICENSE) | `tests/Route127.Amqp.Tests` |
| `go-amqp/conn` | 353 inputs for a whole connection. They are what a server sends, so our engine refuses most of them early. Copied unchanged from [`internal/encoding/testdata/fuzz/conn/corpus`](https://github.com/Azure/go-amqp/tree/99c560aeb8f6de0796d00a32490ee551bee22dfd/internal/encoding/testdata/fuzz/conn/corpus), under the same licence | `tests/Route127.Amqp.ProtocolTests` |
| `sdk` | A recorded conversation of each SDK. See its [README](sdk/README.md) | `tests/Route127.Amqp.ProtocolTests` |
| `regressions/connection` | Conversations that once failed. The directory does not exist until there is one | `tests/Route127.Amqp.ProtocolTests` |

The mutation runner is in `tests/Shared/Fuzzing`. A pull request runs every input and 20,000 mutations for each test, with a fixed seed. `.github/workflows/fuzz.yml` runs each test for 15 minutes every night, with a random seed. A failure of the nightly run opens an issue, or adds a comment to the open one.

## When a test fails

The report has the seed, the number of the mutation and the input in hexadecimal. The input is also saved as a file: in CI as the artifact `fuzz-failures-…`, and otherwise in `fuzz-failures` next to the test binary.

- **Decoder:** add the input to a focused unit test with the expected result.
- **Connection:** copy the file to `regressions/connection`, and add a focused test for the defect. The engine works on several threads, so an input can need several runs to fail again.

A later change to a mutator or the inputs changes every mutation, so the fuzz test alone does not keep a regression away.

These variables change a run:

| Variable | Meaning |
|---|---|
| `ROUTE127_FUZZ_SEED` | Another seed. The same seed gives the same mutations on every platform |
| `ROUTE127_FUZZ_SECONDS` | Seconds for each test, instead of 20,000 mutations |
| `ROUTE127_FUZZ_FAILURES` | The directory for inputs that failed |

An input that ends the process, such as a stack overflow, is not saved. Run the same seed again to find it.
