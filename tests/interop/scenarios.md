# Interop scenarios

Every language runs the same scenarios. Keep the numbers and the expected results the same for all of them.

A result column is named after the language and SDK version in `languages.txt`. Each cell is one of:

- `runs`: the scenario must pass in that version.
- `not run: <reason>`: the scenario does not run in that version. The result table shows the reason.

| No. | Scenario | Must hold | Python 7.14.3 | Python 7.15.0 | JavaScript 7.9.5 | JavaScript 7.10.0 | Go 1.10.0 | Go 1.11.0 |
|---:|---|---|---|---|---|---|---|---|
| 1 | Send, receive and complete on a queue; body, ids, properties of every supported type | Values are equal, and the queue is then empty | runs | runs | runs | runs | runs | runs |
| 2 | Send a batch of 100, receive in several calls | All arrive once, in order | runs | runs | runs | runs | runs | runs |
| 3 | Abandon, defer, dead-letter with reason and description | Delivery count and dead-letter properties are right | runs | runs | runs | runs | runs | runs |
| 4 | Receive with a wait of 2 seconds on an empty queue | Returns nothing when the wait ends and not before, with no error | runs | runs | runs | runs | runs | runs |
| 5 | Ask for 10 messages when 3 exist, twice on the same receiver, then send more | Second call works: the link survived the drain or release | runs | runs | runs | runs | runs | runs |
| 6 | Receive-and-delete mode | Settling is refused by the client, and the queue is empty | runs | runs | runs | runs | runs | runs |
| 7 | Settle after the lock expired | An error that names a lost lock, except in Python up to 7.14.3 | runs | runs | runs | runs | runs | runs |
| 8 | Renew a message lock; peek; peek from a sequence number | New expiry is later; peek does not lock | runs | runs | runs | runs | runs | runs |
| 9 | Schedule one and several messages, cancel one | Sequence numbers are returned; the cancelled message never arrives | runs | runs | runs | runs | runs | runs |
| 10 | Receive a deferred message by sequence number | The message arrives and can be completed | runs | runs | runs | runs | runs | runs |
| 11 | Accept a named session, an empty-string session id, and the next available session | The right session id is reported | runs | runs | runs | runs | runs | runs |
| 12 | Accept a locked session; ask for the next session when none exists | A session-locked error; a timeout | runs | runs | runs | runs | runs | runs |
| 13 | Get and set session state; renew the session lock | Bytes are equal; unset state is empty | runs | runs | runs | runs | runs | runs |
| 14 | Add, list and delete a rule; receive from the filtered subscription | Only matching messages arrive | runs | runs | runs | runs | runs | runs |
| 15 | Attach to an entity that does not exist | A "not found" error, with no endless retry | runs | runs | runs | runs | runs | runs |
| 16 | Send a message larger than the limit | A size error, and the connection stays usable | runs | runs | runs | runs | runs | runs |
| 17 | One round trip over WebSockets | As scenario 1 | runs | runs | runs | runs | runs | runs |
| 18 | Two receivers on two queues over one connection, with 200 messages each | No message lost or duplicated | runs | runs | runs | runs | runs | runs |
| 19 | Create, read and delete a queue over the management API | The values are equal, and the queue is then gone | runs | runs | runs | runs | runs | runs |

## Differences between clients

These cells say `runs`, but the client cannot do everything that the scenario asks for:

- **1, JavaScript:** the client returns dates as numbers unless the receiver has the option `skipConvertingDate`, so the test sets it.
- **3, 5 and 7, Go:** the client adds one to the delivery count of the server, so the first delivery has the number 1.
- **4, Go:** the wait is the deadline of the context, so the client returns `context.DeadlineExceeded` instead of an empty list.
- **5, Go:** the client never drains the link. It releases messages that arrive between two calls, so they can arrive in another order.
- **7, Python:** every version compares the time itself, and refuses to settle without asking the server. The test also renews the expired lock, which the server refuses.
- **10, Python 7.14.3:** the client loses the lock token of a deferred message, so it cannot settle it ([azure-sdk-for-python#42454](https://github.com/Azure/azure-sdk-for-python/issues/42454)). The test receives the message in receive-and-delete mode instead.
- **11, JavaScript 7.9.5:** the client takes an empty session id for a missing one, and closes the session that the server gave it. The test checks only that it reports `SessionCannotBeLocked`.
- **12, Go 1.10.0:** the client does not send its deadline to the server, so the timeout is always that of the context. From 1.11.0 it can also be the one of the server.
- **14, Go and Python:** the clients manage rules only over HTTP, so this scenario also needs the management API.
- **15, Python:** the client reports that the server refused the token for the entity, as a `ServiceBusAuthenticationError`. Its [own test](https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/tests/test_sb_client.py#L111-L121) expects this from Azure.
- **16, Go:** the client compares the size with the limit of the link itself, and does not send the message.
- **18, Python:** the public API opens one connection for each sender and receiver.
- **19, JavaScript 7.9.5:** the client manages entities only over HTTPS, so this scenario needs the TLS port of the server.
