# Interop scenarios

Every language runs the same scenarios. Keep the numbers and the expected results the same for all of them.

A result column is named after the language and SDK version in `languages.txt`. Each cell is one of:

- `runs`: the scenario must pass in that version.
- `not run: <reason>`: the scenario does not run in that version. The result table shows the reason.

| No. | Scenario | Must hold | Python 7.14.3 | Python 7.15.0 |
|---:|---|---|---|---|
| 1 | Send, receive and complete on a queue; body, ids, properties of every supported type | Values are equal, and the queue is then empty | runs | runs |
| 2 | Send a batch of 100, receive in several calls | All arrive once, in order | not run: #43 | not run: #43 |
| 3 | Abandon, defer, dead-letter with reason and description | Delivery count and dead-letter properties are right | not run: #43 | not run: #43 |
| 4 | Receive with a wait of 2 seconds on an empty queue | Returns nothing after about 2 seconds, with no error | not run: #43 | not run: #43 |
| 5 | Ask for 10 messages when 3 exist, twice on the same receiver, then send more | Second call works: the link survived the drain or release | not run: #43 | not run: #43 |
| 6 | Receive-and-delete mode | Settling is refused by the client, and the queue is empty | not run: #43 | not run: #43 |
| 7 | Settle after the lock expired | An error that names a lost lock, except in Python up to 7.14.3 | not run: #43 | not run: #43 |
| 8 | Renew a message lock; peek; peek from a sequence number | New expiry is later; peek does not lock | not run: #43 | not run: #43 |
| 9 | Schedule one and several messages, cancel one | Sequence numbers are returned; the cancelled message never arrives | not run: #43 | not run: #43 |
| 10 | Receive a deferred message by sequence number | The message arrives and can be completed | not run: #43 | not run: #43 |
| 11 | Accept a named session, an empty-string session id, and the next available session | The right session id is reported | not run: #43 | not run: #43 |
| 12 | Accept a locked session; ask for the next session when none exists | A session-locked error; a timeout | not run: #43 | not run: #43 |
| 13 | Get and set session state; renew the session lock | Bytes are equal; unset state is empty | not run: #43 | not run: #43 |
| 14 | Add, list and delete a rule; receive from the filtered subscription | Only matching messages arrive | not run: #43 | not run: #43 |
| 15 | Attach to an entity that does not exist | A "not found" error, with no endless retry | runs | runs |
| 16 | Send a message larger than the limit | A size error, and the connection stays usable | not run: #43 | not run: #43 |
| 17 | One round trip over WebSockets | As scenario 1 | not run: #43 | not run: #43 |
| 18 | Two receivers on two queues over one connection, with 200 messages each | No message lost or duplicated | not run: #43 | not run: #43 |
