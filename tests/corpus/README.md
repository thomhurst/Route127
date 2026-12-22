# Fuzz corpus

Inputs for the fuzz tests. Each file is one input, as raw bytes. A test project embeds the files that it uses, so that its Native AOT binary has them too.

| Directory | Content | Used by |
|---|---|---|
| `go-amqp/marshal` | 215 encoded values, most of them malformed. Copied unchanged from [`internal/encoding/testdata/fuzz/marshal/corpus`](https://github.com/Azure/go-amqp/tree/99c560aeb8f6de0796d00a32490ee551bee22dfd/internal/encoding/testdata/fuzz/marshal/corpus) in `Azure/go-amqp`, under the MIT licence in [`go-amqp/LICENSE`](go-amqp/LICENSE) | `tests/Route127.Amqp.Tests` |

The mutation runner is in `tests/Shared/Fuzzing`. When a test fails, the report has the seed, the number of the mutation and the input in hexadecimal. `Mutator.Mutate` gives the same bytes again for the same inputs, seed and number.

After fixing a defect that a mutation found, add its input to a focused unit test with the expected result. A later change to the mutator or the inputs changes every mutation, so the fuzz test alone does not keep a regression away.
