# Raw AMQP protocol tests

These tests talk to the server in raw frames, without an SDK. They need no Docker, and they run in memory or on a loopback port.

| Folder | Content |
|---|---|
| `BrokerJ/` | One class for each class of the [Apache Qpid Broker-J protocol tests](https://github.com/apache/qpid-broker-j/tree/20f23f40fc1583867067f8595dd327940a859fa3/systests/protocol-tests-amqp-1-0/src/test/java/org/apache/qpid/tests/protocol/v1_0). A comment on each test names the upstream test and its line. The code is our own |
| `HostileInput/` | Clients that are broken or malicious. Each test also checks that a second connection still works and that the engine has caught no exception of its own |
| `Management/` | Requests to `<entity>/$management`, with the real protocol layer and broker behind the engine. The expected replies are literal bytes |
| `Sessions/` | Links that receive from a session, with the same server as `Management/`. The expected replies are literal bytes |
| `Smoke/` | The same client over TCP. [`RawProtocolTests`](../Route127.Azure.Conformance/Protocol/RawProtocolTests.cs) of the conformance suite runs these scenarios against the container |
| `Fuzzing/` | Whole conversations, and mutations of them, that the engine must survive. [tests/corpus](../corpus/README.md) has the inputs and says what to do when one fails |
| `Harness/` | The client, the server and the tests of the client. `Route127.Azure.Protocol.Tests` compiles the client and the server too, for tests of internal nodes. `Route127.Azure.Tests` and both conformance projects compile only the client |

## Rules that the engine does not enforce

Azure's SDKs need some behaviour that the AMQP specification forbids. These tests check that we accept it. Do not "correct" them.

| Rule of the specification | Test |
|---|---|
| A sender that exceeds its credit is detached | `TransferLimitTests.Accepts_messages_beyond_the_credit` |
| A transfer beyond the session window ends the session | `TransferIncomingWindowTests.Accepts_transfers_beyond_the_window` |
| A `next-outgoing-id` that goes backwards ends the session | `FlowTests.Takes_over_an_id_that_goes_backwards` |
| With `rcv-settle-mode` 1, the receiver waits for the sender to settle | `TransferTests.Settles_a_delivery_at_once_in_every_mode` |
| A suspended link can be resumed | `ResumeDeliveriesTests` |
| An unknown host name is refused | `OpenTests.Accepts_any_host_name` |
| A connection without SASL is refused | `ProtocolHeaderTests.Repeats_the_header_of_a_client_without_SASL` |

## Upstream tests that are left out

| Upstream test | Reason |
|---|---|
| `SaslTest`: challenge and response, authentication bypass, OAuth 2 token | No mechanism that we offer has a challenge, every login is accepted, and we do not offer `XOAUTH2`. `SaslTests` in `Route127.Amqp.Server.Tests` covers an `open` before SASL has finished |
| `TransferTest`: durable messages | Nothing is kept after a restart |
| `TransferTest`: transactions | They need a broker. `TransactionProtocolTests` in `Route127.Azure.Protocol.Tests` covers them |
| `TransferTest`: implicit disposition state | Disabled upstream. `DispositionTests` in `Route127.Amqp.Server.Tests` covers a disposition without a state |
| `DecodeErrorTest`: node properties | There are no dynamic nodes |
| `LinkStealingTest`: two sessions | Only for Broker-J |
| `ResumeDeliveriesTest` | Service Bus does not support link recovery |

## Write a test

- Get frames from `Frames`. When the encoding itself is under test, write literal bytes with `Frames.Raw`, because a defect in the codec could otherwise hide itself.
- Every wait of `ProtocolClient` ends after 60 seconds, and the failure lists the frames that arrived before. This limit is only for a server that hangs. To find slow code, measure `ProcessorTime`. Do not add a delay. Advance `ProtocolServer.Clock` for idle timeouts.
- A test that measures memory has `[NotInParallel]`, because other tests allocate too.
- Behaviour that no source confirms has `[Category("Unconfirmed")]` and a row in [docs/compatibility.md](../../docs/compatibility.md).
- `Route127.Amqp.Server.Tests` tests the parts of the engine from the inside, for example the limit on answers that a client does not read. Do not repeat its tests here.
