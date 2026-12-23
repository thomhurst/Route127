# Recorded conversations of the SDKs

Everything that a client sends to the server in one connection, as raw bytes. Each client sends one message to `queue.1`, receives it, completes it and closes.

| Files | SDK |
|---|---|
| `dotnet-1.bin` | `Azure.Messaging.ServiceBus` 7.21.0 |
| `go-1.bin` | `azservicebus` 1.11.0 |
| `java-1.bin` | `azure-messaging-servicebus` 7.19.2 |
| `javascript-1.bin` | `@azure/service-bus` 7.10.0 |
| `python-1.bin`, `python-2.bin` | `azure-servicebus` 7.15.0. It uses one connection to send and another to receive |

The key is the text `SAS_KEY_VALUE`, so the tokens in the files are not secrets. The clients ran in containers and never connected to Azure.

The files are input for the fuzz tests. They do not document what an SDK must send, and no test may depend on their details.

## Record again

```bash
tests/corpus/sdk/record/record.sh <image>          # every SDK
tests/corpus/sdk/record/record.sh <image> go java  # some of them
```

This needs only Docker. It builds the clients in `record/`, starts the server image for each, and saves what passes through a proxy. Then update the versions above.

The Go SDK also attaches links to `$management`. The files were recorded with an image of [#131](https://github.com/thomhurst/Route127/pull/131), with one change that is not in this repository: it accepted these links and never answered on them. An unchanged image can record the Go SDK only after [#18](https://github.com/thomhurst/Route127/issues/18).
