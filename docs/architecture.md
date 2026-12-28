# Architecture

How the parts of Route127.Azure work together, and the rules that every part must follow. The contracts themselves are documented in the source: each member states which thread calls it and what it may do.

## Parts

| Project | Role | May refer to |
|---|---|---|
| `Route127.Amqp` | AMQP 1.0 types and encoding | Nothing |
| `Route127.Amqp.Server` | The engine: connections, AMQP sessions and links. Knows nothing about Service Bus | `Route127.Amqp` |
| `Route127.Azure.Broker` | Entities, messages, sessions, transactions and rules. Knows nothing about AMQP | Nothing |
| `Route127.Azure.Filters` | Compiles and evaluates rules | The broker |
| `Route127.Azure.Admin` | The HTTP management API, and the reader of `Config.json` | The broker |
| `Route127.Azure.Protocol` | Connects the engine to the broker | AMQP, the engine and the broker |
| `Route127.Azure` | Puts the parts together. The library that can be embedded | All of the above |
| `Route127.Azure.Server` | The executable in the container | `Route127.Azure` |
| `Route127.Azure.Testcontainers` | A Testcontainers module that starts the image | None of them |
| `Route127.Azure.Aspire.Hosting` | An Aspire integration that starts the image | None of them |

The contracts are in `Route127.Amqp.Server` and `Route127.Azure.Broker`, with one file for each group. `tests/Route127.Testing` has a fake for each contract. To change a contract, open a small pull request of its own that names the issues it affects.

| Contract | Implemented by | Called by |
|---|---|---|
| `IAmqpConnectionHost` | The engine | The host |
| `IAmqpLink` | The engine | The protocol layer |
| `IMemoryBudget` | The protocol layer | The engine |
| `ILinkObserver` | The protocol layer | The engine |
| `ILinkEndpointResolver`, `IIncomingLink`, `IOutgoingLink` | The protocol layer | The engine |
| `IDeliverySink` | The protocol layer | The broker |
| `IBroker`, `IMessageEntity`, `IConsumer`, `ISessionManager`, `ISessionLock`, `ITransactionManager`, `IBrokerTransaction` | The broker | The protocol layer |
| `IExpiryObserver` | The protocol layer | The broker |
| `INamespaceManager` | The broker | The management API, the configuration loader and the protocol layer |
| `IRuleCompiler`, `IRuleEvaluator` | The filter library | The broker |
| `IMessagePropertyReader`, `IMessagePropertyReaderFactory`, `IMessageRewriter` | The protocol layer | The broker and the filter library |

## Start-up

`EmulatorServer.StartAsync` works in this order, so that a client that can connect always finds every entity:

1. Read `Config.json` once, and check every value. All errors are reported together, in one `ConfigFileException`, before anything is created.
2. Create the entities, forwarding targets first.
3. Read or create the TLS certificate, when TLS is on. A bad option throws `TlsOptionsException`, and the executable translates the option to its variable.
4. Start the listeners.
5. Set `ReadinessState` to ready, so that `/health` returns 200.

The executable then writes the readiness line that container tools wait for to standard output.

## Threads and locks

1. **Lock order.** Namespace manager, then transaction, then entity, then connection outbox. The outbox is the queue of frames that one connection still has to write. It is always the last lock taken, and no code calls the broker while holding it. `MemoryWaiters` has a lock for its lists of forwarders, and `MemoryBudget` one for its ceilings. Both can be taken under an entity lock. `SharedConnectionMemory` has one for its list of waiting connections, which can be taken under an outbox lock. `TransactionManager` has locks for its lists, which can be taken under the lock of a transaction. No other lock is taken while holding one of these.
2. **One short lock per entity.** Each entity has one `System.Threading.Lock`. While it is held there is no `await`, I/O, logging, filter evaluation or message rewriting, and no call to a `TimeProvider` or a timer. Adding a forwarder to the queue of the thread pool is allowed, because it only starts later on another thread. A clock that a test controls, such as `FakeTimeProvider`, can run timer callbacks inside `GetUtcNow`, and those take entity locks. So read the time before taking the lock, and set timers after releasing it. Do not read the time in work that you queue only for a log event either: while another thread is inside `GetUtcNow` or `GetTimestamp`, `FakeTimeProvider.Advance` returns before the timers have rung. Pass the time to that work. A message lock therefore ends earlier by the time that its caller waited for the entity lock. To settle with changed properties: read the message under the lock, rewrite it outside, take the lock again, check that the lock token is still valid, and commit.
3. **Several entity locks.** Hold more than one only to commit a transaction, to move a message from an entity to one of its own dead-letter subqueues, to count the messages of all of them at the same moment, or to delete an idle entity. Take them in ascending internal entity id. A subqueue always has a higher id than its parent. Auto-forwarding claims, delivers and removes in separate steps, so it needs one lock at a time.
4. **Delivery.** The broker calls `IDeliverySink.TryDeliver` while it holds the entity lock, so the order of delivery is the order of assignment. The sink may only append to its outbox. The connection writer is signalled afterwards.
5. **Publishing.** `TopicPublisher` first decides about every copy, without locks: it evaluates the rules, rewrites changed copies and reserves the size of each copy as it makes it, so a send that does not fit stops early. After that nothing can fail, so a send is accepted for all matching subscriptions or for none. Then it takes each subscription lock in turn, and that of a dead-letter subqueue on its own. A subscription that was deleted meanwhile is skipped, and gives its share of the size back.
6. **Slow clients.** A consumer receives a message only when it has link credit, session window and outbox space. If `TryDeliver` returns `false`, the message stays available and its message lock does not start. The consumer is skipped until `NotifyWritable`.
7. **Read loop.** One read loop makes all calls to `IIncomingLink` and `IOutgoingLink` for a connection, so they never overlap for that connection. They must not block.
8. **Sessions.** `SessionManager` shares the lock and the timer of its entity. A caller that waits for a session holds neither a lock nor a thread: it is completed under the entity lock, and continues on another thread. Its timer and cancellation registration are created and disposed outside the lock, because disposing a registration waits for a callback that takes it.

One lock per entity was chosen over a mailbox or channel per entity because it was faster in every case of a synthetic test: 81.5 against 36.8 and 30.5 million operations per second with 8 entities and 8 producers. That was one Native AOT run on arm64 with 8 CPUs and no real broker code. For one busy entity with several producers the gap was only about 5 to 11%. Long critical sections would remove the advantage.

## Connection outbox

`ConnectionOutbox` holds what one connection still has to write. One writer task takes frames from it, and only that task touches the `PipeWriter`.

- **Order.** Control frames go first, in the order in which they were queued. Transfers wait in one queue for each link, and the links take turns, one frame at a time. A detach or a drain answer goes behind the transfers of its own link (`SendAfterTransfers`).
- **Delivery ids.** The writer assigns a delivery id when it takes the first frame of the delivery, so the ids follow the order on the wire. The link learns the id through `TransferQueue.OnDeliveryStarted`, before the client can see it.
- **Limits.** Deliveries are refused from 256 KB or 1,000 queued deliveries on, until half is left. When 256 KB of control frames wait, the connection stops reading, because the client is not reading the answers. A drain answer replaces one that still waits behind the same deliveries, so a repeated drain request does not add frames. A connection has at most 5,000 sessions and 10,000 links, and the engine enforces both.
- **Large deliveries.** A delivery that is [in chunks](#large-messages) is not in the 256 KB, because it would close the outbox for all links until the client has read it. Instead, a connection queues only one at a time. Small deliveries on other links are still accepted, and are sent between its frames.
- **Dispositions.** A reply that settles a delivery extends the last frame in the outbox, if that is still waiting and settles the delivery before it with the same `accepted` or `released`.
- **Waking the writer.** What another thread queues wakes the writer on a thread of the pool. What the read loop queues does not: after each received buffer, the read loop runs the waiting writer on its own thread (`EndProcessing`). It holds no lock there. The writer moves to another thread after two flushes, so that the read loop goes on.
- **Waking the read loop.** The writer, the timer and other threads never change the state of a connection or a session. They set a flag or call `RunOnReadLoop`, and the read loop does the work. Queueing work allocates nothing: each `ReadLoopWork` has the reference to the next one, and is created before the change that needs it.

## Links

`Route127.Amqp.Server/Links` has the engine's side of a link. `LinkRegistry` holds the links of one AMQP session and their unsettled deliveries.

- **State.** The read loop owns a link. What `IAmqpLink` needs on other threads, such as credit and unsettled deliveries, is guarded by the lock of the connection outbox. A link can therefore check its credit and queue a delivery in one step, and there is no further lock in the lock order.
- **End.** A link ends when either side detaches, when a new link takes its name, or with its session or connection. Each way leads to one `OnDetached` call. When the client detaches, ends the session or closes the connection, that call comes before our answer, so the client can use at once what the link held, also on another connection. The same holds when the engine ends a session or closes a connection with an error. From the moment at which a session or connection starts to end, its links can send nothing more, and the transfers that wait are dropped.
- **Waiting attaches.** A connection does not finish before the resolver has answered every attach, because an endpoint that arrives late must still be released. A resolver that ignores its cancellation token keeps the connection from finishing. The read loop creates what carries the answer back before it calls the resolver, so an answer cannot get lost for lack of memory. An attach counts until the resolver has answered, also when its link has ended before that. A connection has at most 10,000 of them, and the next attach ends its session.
- **Unsettled deliveries.** They are in a dictionary, not in a ring buffer over their ids. A client can leave a message unsettled for ever, for example when its lock has expired, and a ring buffer would then grow with every later delivery. One AMQP session has at most 65,536 of them in each direction. At the limit, a link of a client that sends is detached, and unsettled deliveries to a client are refused, as with a full outbox, until it settles one. All sessions of a connection together have a [limit](#memory) too.

## Listeners

Kestrel runs two listeners, and a third one when TLS is on. All share one HTTP pipeline, so `/health` and AMQP over WebSockets work on each. `ProtocolDetection` is connection middleware on the AMQP port and the TLS port. It looks at the first bytes of a connection, without consuming them, and passes it to the AMQP engine or to the HTTP pipeline.

Kestrel stops counting a connection for the limit of its listener when it becomes a WebSocket. A second limit covers the WebSockets of all listeners together.

`TlsListener` in `Route127.Azure` puts the TLS middleware of Kestrel before the detection, so everything after it sees a decrypted connection.

- **Reads.** The engine cancels reads to wake its read loop, which here cancels a read of `SslStream`. That loses nothing, because `SslStream` keeps an incomplete record for the next read ([source](https://github.com/dotnet/runtime/blob/v11.0.1/src/libraries/System.Net.Security/src/System/Net/Security/SslStream.IO.cs)). `TlsListenerTests` checks this.
- **ALPN.** The port offers only `http/1.1`. It accepts a client that names no protocol, as AMQP clients do, and refuses one that offers only others, such as `h2` or `amqp`.
- **No downloads.** The certificate chain is built only from the files. Kestrel's usual options would look for missing intermediates on the network when the server starts.
- **Memory.** OpenSSL keeps about 64 KB for each connection outside the .NET heap. The [memory budget](#memory) does not count it, because garbage can fill the heap whatever the budget is. `TlsConnectionLimit` comes before the handshake instead, and allows [as many connections as fit beside a full heap](performance.md#the-limit-for-tls-connections). It also counts those that became WebSockets.
- **Size.** TLS adds about 3.6 MB to the binary, also when it is off. Some of that is an HTTP client, which .NET on Linux includes to download certificates and which cannot be left out.

## WebSockets

`WebSocketEndpoint` in `Route127.Azure` accepts the WebSockets, and runs each one as an AMQP connection. It turns off Kestrel's minimum rate for responses, which would abort a client that stops reading for a while. `WebSocketPipe` in `Route127.Azure` gives the engine an open WebSocket as an `IDuplexPipe`, so the engine has no code for WebSockets.

- **Receiving.** A pump fills a pipe, because cancelling a receive aborts the WebSocket and the engine cancels reads to wake its read loop. The pump stops while 64 KB wait that the engine has not looked at.
- **Sending.** Each flush is one binary message in one WebSocket frame, because the Java client ignores continuation frames. A flush of more than one 4 KB segment is copied together first.
- **Closing.** Only `DisposeAsync` sends a close message, after the engine has stopped and the last send has ended. It aborts the WebSocket after 2 seconds on the connection clock.

## HTTP

`HttpEndpoints` in `Route127.Azure` chooses who answers a request that is not for a WebSocket: a preflight request of a browser, `/health`, the paths under `/.route127`, which has the generated certificate, or else the management API. It does not use the routing of ASP.NET Core, because the name of an entity can contain `/` and must be read from the raw target.

`ManagementEndpoint` reads the body, up to 1 MB, and passes it to `AdminHandler` in `Route127.Azure.Admin`, which knows nothing about the HTTP server. To add a resource to the management API, implement `IAdminResource` there and add it to the list in `AdminHandler`.

## Entity links

`ServiceBusLinkResolver` asks its nodes in order, and `EntityLinkResolver` is the last one because it answers every address. A feature with an address or a filter of its own puts an `ILinkNode` before it.

- **Credit.** `OutgoingEntityLink` passes the credit of each flow to its consumer. A delivery between the flow and that call uses credit of the link that the consumer then still counts, so the link can refuse the next delivery. The engine does not call `OnWritable` for a lack of credit, so the next flow also wakes a consumer that was refused.
- **Sessions.** `SessionReceiverResolver` answers an attach with a session filter. It waits for the session without a thread, and the reply names the session in the form in which the client asked. `SessionLinks` finds the session of an open link by its name and the session id, for requests to `$management`.
- **End of a link.** It closes the consumer and settles nothing. The locks of its messages end in their own time, except on a link with a session: it releases the session, whose lock is also that of its messages. This happens before the answer to a detach, because clients accept the same session again at once.
- **End of a connection.** The host calls `ServiceBusLinkResolver.OnConnectionEnded`, which frees what nodes keep for the connection, such as its tokens.

## Duplicate detection

A queue or topic that requires it has a `DuplicateDetector`, which uses the lock of the entity and has a timer of its own. Other entities have none, and pay one null check for each send.

- **When an id is recorded.** In the same lock as the acceptance of the message, and after everything else that can refuse it. A send that fails can therefore be repeated.
- **Batches.** `FindRepetitions` marks the messages that repeat an id of their own batch before anything is reserved, for queues and topics alike. It needs no lock.
- **Topics.** The topic checks before it evaluates rules, so that a duplicate costs no work and no space, but records nothing. It checks again when it accepts the messages, because the same id can arrive on another connection in between. The copies of such a message are dropped. A send that finds no space for its copies or its ids also checks once more, and tries again without the new duplicates, because the original can have filled the topic, and the copies of a duplicate can hold the memory that the other ids need.
- **Removal.** Each send removes up to 64 expired ids. The timer removes the rest, at most once a second, so an entity without traffic gives its memory back.
- **Limit.** The ids use the [memory budget](#memory) of the broker. When it is used, new ids are refused, and none is forgotten early. A duplicate needs no room, so a batch looks for known ids before it reserves any. A send that finds no room, for its messages or for their ids, returns what it reserved, looks again, and tries again as long as it finds new duplicates.

## Scheduled messages

A scheduled message of a queue is in its `MessageStore` with the state `Scheduled`, so counts, size and peek include it. `ScheduleTracker` holds only the times, in a heap. An entity creates it, with a timer of its own, when the first message is scheduled.

- **Activation.** The callback of the timer takes at most 256 due messages under the entity lock, then releases it. `MessageStore.MoveToEnd` makes each one `Ready` under a new number at the end of the queue. It stays counted in the [memory budget](#memory), so activation is never refused. The callback then dispatches as a send does.
- **Cancelling.** It takes the same lock, so either the cancel or the activation wins. The times of cancelled messages stay in the heap until they are half of it.
- **Topics.** `TopicSchedule` holds the messages of a topic in a dictionary, under the lock of the topic. It also keeps how often a message was forwarded, because one that was sent via another entity can still be scheduled. The callback takes a group of them under that lock, and `TopicPublisher.PublishDue` then evaluates the rules without it, so the subscriptions and rules of that moment apply. A message that was taken cannot be cancelled any more. Only one callback runs at a time, because two would mix up the order. It cannot fail or be refused: `TopicReservation.ForAccepted` gives what the topic counted for the messages to their copies, and adds what is missing whatever the limits are. An error that a sender would get dead-letters the copy instead.

## Message expiry

`MessageStore.GetExpiryTicks` has the time at which a message expires. The store keeps these times beside the messages, and only for blocks that need them, so that other messages use no memory for them. An entity creates a `MessageExpiry`, with a timer of its own, for its first message that has such a time. Other entities pay a comparison or two for each message. A dead-letter subqueue never has one, because nothing expires there.

- **Guarantee.** A dispatch compares the expiry time of each message with the clock before it offers the message. `MakeReady` does the same for a message that returns, and a receive by sequence number for a deferred one. The timer only clears up, so it may be late. The time is that of the operation, read before it takes the entity lock ([rule 2](#threads-and-locks)), so an operation that waits for the lock can still deliver a message that expired during the wait.
- **Deadlines.** `MessageDeadlines` finds the messages that are due. Those with the time-to-live of the entity nearly always expire in the order in which they arrive, so they are only marked in the store, and a cursor finds the next one. A message with a shorter time-to-live of its own, or one that expires before an earlier message, has an entry in a heap. The second happens when the time-to-live of the entity becomes shorter, when the clock goes back, and for a few messages when several clients send at once.
- **When the timer runs.** Only while the entity has a receiver and a message that can expire. `MessageEntity.IsListenedTo` makes that decision. A new receiver, a request for a session, a receive by sequence number and a batch delete first expire everything that is due.
- **Dead-lettering.** It rewrites the message, so it cannot happen under the entity lock. An expired message is set aside in the state `Locked` without a lock token, so nobody can receive it. `UpdateTimers`, with which every operation ends, then moves it.
- **Groups.** At most 256 messages expire before the lock is released. A dispatch that meets more of them stops, and `UpdateTimers` continues it. A drain ends only after that.
- **Full entities.** A send that finds no room removes the expired messages of its queue, or of all subscriptions of its topic, and tries again. An entity that dead-letters them does not, because its subqueue counts towards the same limits.
- **Scheduled messages.** The expiry time starts from the scheduled time and has only the time-to-live of the message. Activation applies that of the entity, and only then the message can expire. A topic only keeps the time-to-live with the message, and each subscription works out the expiry time of its copy at activation, from the scheduled time.

## Idle entities

`IdleDeletion` deletes entities that nobody has used for their `AutoDeleteOnIdle` time. It has one timer for the namespace, which is off while no entity has such a time.

- **Using an entity.** The operation stores the time in the entity, under the lock that it already holds. It does not touch the timer. A new operation that uses an entity calls `RecordActivity`. One that needs the time for nothing else gets it from `GetActivityTime`, which reads the clock only when the entity or its topic can become idle.
- **Looking.** `IdleDeletion` plans a look for the earliest moment at which each entity can be idle. It then finds the last use, and deletes the entity or plans the next look. A consumer with credit, a caller that waits for a session, and forwarding keep an entity in use. The end of a receive is recorded, so the time starts then.
- **Topics.** Using a subscription also uses its topic. Only the subscription stores the time, and the topic looks at all of its subscriptions, so one that forwards keeps its topic too. When a subscription goes, the topic keeps its last use.
- **Races.** The last check and the deletion happen under the namespace lock and the locks of the topic, its subscriptions and their subqueues. An operation at the same moment either keeps the entity or finds it deleted.

## Auto-forwarding

An entity with a forwarding target has a `Forwarder`, and so has a dead-letter subqueue whose messages are forwarded. It moves one message at a time, in the order of their sequence numbers. Other entities have none, and pay one null check for each send.

- **Claim, deliver, remove.** Under the lock of the source, it marks the next ready message as `Transferring`, which hides it from receivers and from peek. It delivers the message without that lock, as a send with the values of `ForwardedValues`. Then it takes the lock of the source again to remove the message, or to move it to a subqueue. It never holds the locks of two entities that forward to each other, so a circle cannot deadlock. All state is in memory, so nothing can stop between two steps and deliver a message twice.
- **Threads.** It runs on the thread pool, so a sender never waits for it. After 100 messages it goes to the back of the queue. An idle one has no task and no running timer.
- **Hop limit.** `StoredMessage.HopCount` counts the forwards of a message. The fifth is refused, which also ends a circle.
- **Failures.** `Forwarding.Deliver` decides whether a message that cannot be delivered goes to the dead-letter or to the transfer dead-letter subqueue. The second one is created when it is first needed.
- **Expiry.** The time-to-live starts again at the destination. A claim compares the expiry time with the clock as a dispatch does, so an expired message is dropped or dead-lettered and never forwarded. The timer of `MessageExpiry` does not run for the source, because it has no receiver.
- **Retry.** Only `ServerBusy` is tried again, after 1 second and then after longer waits up to 30 seconds. A message that needs more than the whole memory budget gets another error, so it is never tried again. `MemoryWaiters` ends the wait early when the [memory budget](#memory) has room for the hop again. It forgets a source that is deleted or stops forwarding, because usage can stay above the limit for ever. The message goes back to its place, and the ones behind it wait too, which keeps the order. New settings of the source end the wait, also when they come during an attempt. When a run has [no memory](#errors) before it starts to send, its message goes back as well, and the forwarder tries again after a second. The same happens when the destination refused the message and there is no memory to dead-letter it. When there is no memory to return it either, the forwarder keeps it, and the next run starts by returning it. When sending itself fails, some subscriptions can have their copy already, so the message is dead-lettered. Without memory for that, the forwarder keeps it too, and the next run only dead-letters it. It is never sent again.
- **Transfers of transactions.** `TransferList` holds messages with a destination of their own, and delivers them by the same rules. A commit fills it with `AddTransfer`. An entity with such messages does not become idle.

## Clocks

Everything that reads the time takes a `TimeProvider`. The `Now`, `UtcNow` and `Today` properties of `DateTime` and `DateTimeOffset` are not allowed in `src/`. There are two clocks, held by `BrokerClocks`, and each use belongs to exactly one:

| Clock | Used for |
|---|---|
| Broker | Message and session locks, time-to-live, scheduled messages, duplicate detection, auto-delete on idle, transaction time-outs, and every timestamp that a client sees on a message or an entity |
| Connection | AMQP idle time-outs and heartbeats, time limits on sockets, waiting for a session, token expiry, retries and trimming under memory pressure, the validity period of the TLS certificate, and timestamps in logs and error texts |

A test can inject and advance the broker clock. If both were one clock, moving it by an hour would also pass the idle time-out and drop every connection. `Route127.Amqp.Server` only ever gets the connection clock. In the container, both are the system clock.

The clock of a test can outlive the server, and a timer that is still set keeps its entity in memory. So `EmulatorServer` calls `Broker.Close` when it stops, after the connections have ended. That deletes every entity, which stops its timers, and refuses new ones. A new timer on the broker clock must stop there too.

## Public API

Applications start a server with `Route127Azure.StartAsync` in `Route127.Azure`, which wraps the internal `EmulatorServer`. The executable uses `EmulatorServer` itself, because it needs settings that do not belong in an application, such as listening on all interfaces and trimming memory.

The public API of `Route127.Azure` is listed in [`PublicAPI.Unshipped.txt`](https://github.com/thomhurst/Route127/blob/main/src/Route127.Azure/PublicAPI.Unshipped.txt). The build fails when a public member is missing there or has no XML documentation, so every change of the API shows in review. The types of the other assemblies are not a supported API, also when they are `public`.

## State and process access

Libraries keep no mutable static state, so several brokers can run in one process. That includes a `static readonly` collection whose contents can change. Counters, caches, ids and meters belong to a broker instance. Libraries do not use `Console`, read environment variables, handle process signals, exit the process or configure logging. Those belong in `Route127.Azure.Server`.

`ArchitectureTests` in `tests/Shared` checks the clock, process access and static field rules. It runs in every test project, against the assembly that the project tests, so a new project under `src/` needs a test project.

A pass does not prove that a library has no shared state. The test finds static fields that are not `readonly`, and `static readonly` fields declared as a collection that can change. It cannot see other objects that can change, such as a `StringBuilder`, an array or a collection in a field declared as `object`. Check those in review.

## Memory

`MemoryBudget` limits what the entities and the connections of one broker hold for clients. `EntitySize` counts for one queue, or for one topic with its subscriptions, and passes each change on to the budget with the overhead from `MemoryOverhead`.

- **Reserve, then store.** A send reserves the size of everything that it will store, without a lock and before it stores anything. If it is then refused for another reason, it gives the whole reservation back.
- **A failed reservation is not a refusal.** A send can still succeed without it, because its message turns out to be a duplicate. Only an operation that ends with `server-busy` calls `RecordRefusal`, which refuses all others until usage is below 90%.
- **Why 90%.** Values from 50 to 99% were [compared](https://github.com/thomhurst/Route127/issues/314) in a simulation of clients that try again as the .NET SDK does. It waits 10 seconds after each refusal and gives up after four, which is about 40 seconds. With 230 MB of small messages and 500 received per second, no send failed with 90%, but many did with 85% and less. With 95%, clients got 8 to 9% more refusals at 500 and 1,000 per second, and the budget was full about twice as often. With slower receivers, sends fail with both: fewer with 95% at 250 per second, and fewer with 90% at 100. Neither is better everywhere, so the value stayed.
- **Release where it goes.** `MessageStore`, `SessionTable`, `DedupIndex` and `TopicPayload` release what they let go of. Whoever adds something to them has reserved it, except that `DedupIndex` reserves its ids itself.
- **Never refuse the way out.** Receiving, settling, dead-lettering and accepting a session count with `EntitySize.Add`, which has no limit. The budget can therefore be exceeded by a little.
- **Forwarding must go on.** Nobody can receive a message that waits to be forwarded, so such messages could fill the budget and then wait for memory that only they can free. A forward therefore has a credit: what its source gives back afterwards (`ForwardedValues.Credit`). One that needs no more than that always succeeds. One that needs more, for example for copies or sessions, succeeds while everything else is within the ceiling of its hop, if it does not need more than the limit itself. Otherwise, large messages with a changed copy for each subscription, or that several forwarding subscriptions share, would never leave. The credit counts what the attempt has already reserved, so its reservations are judged together.
- **A ceiling for each hop.** The ceiling of the first hop is the limit. That of a later hop is the most that messages with fewer hops can hold, so they can never take the room that it needs, however many sources there are. It is 110% of the limit, or more after a forward of an earlier hop went above that. `MemoryBudget` notes that, and forgets it when usage is within the limit again. All ceilings also rise when accepted messages grow, as described below. `MemoryWaiters` has a list for each hop, because a later hop can go on before usage is within the limit.
- **The upper bound of forwarding.** The first hop keeps usage below 110% of the limit, or below the limit and one message with its copies. Each of the three later hops can add one more message with its copies. With small messages, that is little more than 110%. A forward needs at most the limit and a payload that others still hold, so without the growth below, usage can never be more than five times the limit and four such payloads. Only messages that need the whole budget at every hop get near that.
- **Accepted messages that grow.** A scheduled message that becomes active in a topic is never refused, but each subscription then needs a record of its own, and rules can make changed copies. The same goes for the messages of a transaction that commits. Dead-lettering can also need more: the reason makes the message larger, and subscriptions no longer share it. Such messages can go far above the limit before their first hop, and nobody can receive them from a source. `MemoryBudget.AddGrowth` therefore raises the ceiling of every hop by what they grew, but not above the usage. The upper bound of forwarding rises by the same amount: with small messages, it is little more than 110% of the limit and all that growth. The ceilings do not rise to the usage itself. That includes what forwards added, so each message that becomes active would let another forward start, and usage would rise further each time. Whatever raises a ceiling changes the usage under the same lock, so that a forward and growth at the same time are each counted once.
- **Why 10%.** The first hop can also use up to 10% above the limit, so that a source does not wait after each message. 0, 5, 10, 25 and 50% were [compared](https://github.com/thomhurst/Route127/issues/314) with sources that fill the budget, before each hop had a ceiling. From 10% on, one source always emptied, and a larger margin did not make it faster but used more memory. Now sources empty with any margin.
- **A forward that can never fit fails.** One that adds more than the limit is refused with `MessageSizeExceeded` instead of `ServerBusy`, whatever else is in use, so it goes to the transfer dead-letter queue and the next message gets its turn. A payload that other subscriptions still hold does not count against it (`ForwardingCredit.Shared`), because two sources that share one would otherwise wait for each other.
- **Chunks count once.** The messages that share the chunks of a [large message](#large-messages) are in several entities, so no entity can count them alone. The budget counts them for as long as something holds them (`MessageChunks.Hold` and `Release`), and the first hold takes over what the send has reserved. `EncodedMessage.GetChunkOverhead` takes them off the overhead of everything else. The size of an entity still counts the whole message for each copy, as it does for a small one.
- **New features** that keep data of clients reserve it in the same way. `MemoryBudgetTests` checks that the budget returns to zero, and `MemoryChargeTests` compares the counted bytes with the heap.

The engine counts partly received messages through its own contract, `IMemoryBudget`, because it knows nothing about the broker. `EngineMemory` connects the two.

- **What counts.** Each frame of a message that is not complete, and 640 bytes for the message. The array that collects them can be up to twice as large as its content. A message of one frame is never kept, so it costs nothing here. On a link that accepts messages above 1 MB, a message of more than 64 KB is collected in [chunks](#receiving-large-messages), and each chunk counts as a whole.
- **No room.** The engine drops the message at once, and refuses it when its last frame arrives. It keeps reading, because only the connection's own frames can complete a message and make room.
- **Limits.** `ConnectionMemory` allows an eighth of the budget for each connection, but at least 2 MB and the overhead of one message, so that every message in one block fits, and at most 8 MB. In a budget of 64 MB or more it is 8 MB. A refusal because of that limit is not recorded in `MemoryBudget`, where it could stop other clients. A message that has become larger than a block no longer counts for its connection. It has [limits of its own](#receiving-large-messages).
- **Requests.** `LinkAttachResult.IgnoresMemoryBudget` is set for `$management` and `$cbs`: their messages count, but only the limit of the connection refuses them. A request that is larger than a block can only send messages, so it needs room in the budget like any other large message.
- **Completion.** The bytes go back just before the endpoint gets the message. Otherwise the broker would need room for it twice. Only the chunks of a large message stay counted, because the broker keeps them.

Three more things grow with what a client does. All count with `Add`, which never refuses, because a client frees memory by receiving, settling and sending requests. They have limits [per connection](#limits-of-one-connection) and [for all connections together](#limits-of-all-connections-together), which depend on the budget.

- **Unsettled deliveries.** `UnsettledTotal` counts them for all sessions of a connection, one instance for each direction, under the outbox lock. It tells the budget only about blocks of 64, because all connections share that counter. At its limit, a connection behaves as one AMQP session does at 65,536.
- **Waiting responses.** `WaitingResponses` counts what the `ResponseLink`s of a connection hold, for all nodes together. From the limit of the connection on, further requests are refused as at the limit of one link. A response that can be sent at once is only counted in the outbox.
- **Deliveries in the outbox that nobody else counts.** The broker lets go of a message when it hands it to a receive-and-delete client, and nothing keeps a response after it was sent. `ConnectionOutbox` therefore counts settled deliveries, and unsettled ones with `LinkTransfer.CountsWhileQueued`, which `ResponseLink` sets. The message of any other unsettled delivery is still in the broker, which counts it. A delivery counts until its last frame is taken for writing. The outbox counts the whole array of the message, because the payload is a slice of it. It tells the budget only about blocks of 8 KB, so small deliveries to a client that keeps reading cost no call. The count ends slightly before the memory is free, because the writer keeps the arrays until it has written the frames that it took. The marks of the outbox are the limit: 256 KB to write, and one delivery of any size.

### Limits of one connection

What counts with `Add` is never refused, so only these limits stop it. With fixed limits, one client that did not read or settle could fill the budget of a small container, and the sends of all others were refused. Each limit is therefore a part of the budget:

| What | Limit | Lowest | Highest | With 77 MiB | With 153 MiB |
|---|---|---:|---:|---:|---:|
| Waiting responses of a connection | A quarter | None | 64 MiB | 19 MiB | 38 MiB |
| Waiting responses of one link | An eighth | None | 32 MiB | 10 MiB | 19 MiB |
| Unsettled deliveries, in each direction | A sixteenth, with 100 bytes for each | 1,024 | 262,144 | 50,462 | 100,270 |
| Partly received messages, except [large ones](#receiving-large-messages) | An eighth | 2 MiB | 8 MiB | 8 MiB | 8 MiB |

- **The parts.** Together they are half of the budget. The response that reaches a limit is still kept, and can have 16 MiB. With 77 MiB, one connection can therefore hold at most about 53 MiB. In a budget below about 32 MiB, a client that uses all of this can still fill it.
- **Usual clients.** With 153 MiB, which is 40% of what .NET gets in a container of 512 MB, one session can still have 65,536 unsettled deliveries. A request is always accepted when no response waits, so the largest response fits in any budget.
- **The lowest values.** A client that passes the limit for its own unsettled messages loses its link, so it is above the credit of one link, which is 1,000. A message that does not fit into the limit for partly received messages could never arrive, and the largest that is in one block has 1 MB, or 2 MB when it is a request.
- **Checked by** `ConnectionMemoryTests`. One client reaches a limit, and another one then sends a quarter of the budget. With the fixed limits, its sends were refused as `server-busy` in every test. The first client then held 65 MiB of responses, 6 MiB of unsettled deliveries or 8 MiB of partly received messages. Now it holds 20, 1 and 2 MiB, or 3 MiB of responses with a budget of 8 MiB.

### Limits of all connections together

A client can open several connections, so the limits above do not protect the budget alone: four connections with a quarter of it in responses would use all of it. Three totals therefore count over all connections, and each has a quarter of the budget:

| Total | Counts | What a connection can still keep when it is used |
|---|---|---|
| `SharedConnectionMemory` | Unsettled deliveries in both directions, and partly received messages | 1,024 unsettled deliveries to the client, and 2 MiB of partly received messages |
| `WaitingResponses` | Waiting responses | 256 KiB, and the response that reaches this |
| `LargeMessages` | Partly received [large messages](#receiving-large-messages), except the largest of all | Nothing. The next frame of such a message refuses it |

- **Why something is left for each.** Without it, a few clients that keep too much would stop all others. A client that settles and reads as usual needs little: it goes on, but with a large prefetch count it gets fewer messages in advance.
- **What the totals do not prevent.** The small amounts add up. With 77 MiB, each further connection can use up to about 2.5 MiB, and more with one large response, so a client with many connections can still fill the budget. A total without exceptions would need to refuse usual clients, because the server cannot tell them apart before they keep something. The outbox is not in a total either: its own marks limit it.
- **Waking.** Deliveries to a client that wait because of the total have to go on when other connections make room, also when their own client sends nothing. `SharedConnectionMemory` has a list of the outboxes that wait, and wakes them from the thread pool. An outbox adds itself before it checks the total for the last time, so it cannot miss the change. It adds itself once for each wait, because all connections share the lock of that list. Requests and partly received messages do not wait, because they are refused. That includes the next frame of a message that has started, when its connection keeps more than 2 MiB. Otherwise messages that have started could grow without regard to the total.
- **Messages from a client.** Those without an outcome count in the total, but only the limit of their own connection applies to them. They cannot wait, so the client would lose its link because of what others keep. Little is lost: our endpoints give the outcome before the next message is read.
- **Checked by** `ConnectionMemoryTests`, where several connections keep as much as they can. Another client then sends a quarter of the budget, and peeks, receives and completes messages. Before the totals, its sends were refused as `server-busy` in each case:

| Budget | Connections | Keep | Held before | Held now |
|---:|---:|---|---:|---:|
| 77 MiB | 8 | Waiting responses of 1 MB | 157 MiB | 27 MiB |
| 77 MiB | 10 | Partly received messages | 77 MiB | 33 MiB |
| 8 MiB | 8 | Unsettled responses, and small waiting ones | 7 MiB | 5 MiB |

### What an empty connection keeps

What a connection keeps when its queues and tables are empty again is not counted, but it has a limit. Otherwise a client could fill one link or session after the other, and each would keep its largest size. With 5,000 sessions and 10,000 links, the most that a connection can have, it is about 17 MB:

| What | Kept | At most |
|---|---|---:|
| Items in the outbox (`QueuedItems`) | All links share one array. It is dropped when it is empty and has more than 1,024 places | 0.1 MB |
| Unsettled deliveries (`DeliveryTracker`) | 7 for each table. In each direction, the larger tables of which less than a quarter is used share 16,384 places (`UnsettledTotal.MaxSparseCapacity`). Above that, a table shrinks sooner | 7.0 MB |
| Links of a session (`LinkTable`), and those that wait for its window | 17 in each of two tables, and 16 | 6.1 MB |
| Waiting responses (`ResponseLink`) | 16 for each link | 3.9 MB |

- **Shrinking.** A table that is above its size gives memory back when less than a quarter of it is used. Half of the new table is free, so this does not repeat for each message.
- **Why 16,384 places.** They need 1.1 MB in each direction, at 68 bytes for each. That is enough for 83 sessions that had 100 unsettled deliveries each, because a table for 100 has 197 places, or for 17 tables of 919 places, the largest that a growing table has below 1,024. The .NET SDK usually opens one AMQP session for each link, and its session processor handles 8 message sessions at once by default, so a usual client stays far below that. Without the limit, 5,000 sessions could keep 312 MB in each direction. A client above the limit loses nothing: its tables shrink sooner, and grow again when it needs them.
- **Steady use.** A client with a usual load keeps its tables, so that its messages need no new memory. `LinkAllocationTests` and `IdleSessionMemoryTests` check that.

### Memory after a load peak

`MemoryTrimmer` gives memory back after a load peak, because the garbage collector keeps it otherwise. It is off unless `EmulatorServerOptions.TrimMemory` is set, and the container sets it.

- **When.** The budget is below 25% of its peak since the last time, the peak was over 32 MB, and no message was sent or delivered for 10 seconds. It then runs one aggressive collection, which stops the whole process, at most once a minute.
- **Logged.** Each collection logs how long it took, so that users can see where a pause came from. [Performance](performance.md#memory-after-a-load-peak) has measurements.
- **No clock on the hot paths.** Sending and delivering only set a flag, which the timer looks at every 10 seconds. The collection therefore comes 10 to 20 seconds after the last message.
- **No timer when idle.** The release that brings the budget below 25% starts the timer. It does so on another thread, because its caller can hold an entity lock. The timer stops when there is nothing to trim.

The reasons for the numbers:

- **A peak over 32 MB.** Just above it, a collection takes resident memory from 62 to 25 MB, as [measured](performance.md#near-the-lowest-peak). Just below it, the server keeps about 61 MB, which is small next to the 512 MB that the measurements give it. A lower limit would give back less each time, 19 MB for half the peak, and would stop the server after many small test runs.
- **Below 25% of the peak.** What is still in use makes the collection longer and cannot be given back. With this limit, at least three quarters of the counted memory is free when it runs. The longest pause that was measured close to 25% is 0.23 seconds, after a large peak.
- **10 seconds without a message.** The .NET SDK [waits 10 seconds](https://github.com/Azure/azure-sdk-for-net/blob/49790d3ee99e4327abe31819607cb6e2b62c3093/sdk/servicebus/Azure.Messaging.ServiceBus/src/Primitives/ServiceBusRetryPolicy.cs#L55) after a refusal, so a shorter gap does not show that the load is over. A longer time would only keep the memory for longer.
- **Once a minute.** With load that comes and goes, the longest measured pause of 0.23 seconds is then at most 0.4% of the time.

A new way to send or deliver messages calls `MemoryBudget.RecordTraffic`.

## Metrics

[Metrics](metrics.md) lists the instruments for users. Each server has one `Meter` named `Route127.Azure`, with a random id in its tag `route127.broker.id`. `ServerMetrics` in `Route127.Azure` creates and disposes it, and has the gauges. `MessageMetrics` in `Route127.Azure.Protocol` has the counters.

- **Never under an entity lock.** The code of a listener runs inside each change of a counter. `TryDeliver` therefore counts nothing.
- **Deliveries.** The connection writer adds to a plain field for each link, and tells the `ILinkObserver` of the link once before each flush. The client cannot have a message that is not counted yet. A delivery that is dropped before it is written does not count. A reply of `$management` carries its number of received messages in `LinkTransfer.MessageCount`, so it counts in the same way.
- **Messages from clients and settlements.** The read loop counts them, before the client gets the answer. A batch is one change.
- **Expiry.** The broker adds up the messages that expire under the entity lock, and tells the `IExpiryObserver` after it.
- **Refusals in the engine.** The endpoint of a link never sees a message that is too large or finds no memory while it arrives, so the engine reports it to the `ILinkObserver`.
- **Gauges take no lock.** `Broker.GetMessageCounts` reads the counts of each entity while they change, so those of one entity can be a little apart. A topic only has scheduled messages and those in its transfer dead-letter queue.
- **Names.** The tag `entity` has the path of a queue, topic or subscription. Subqueues use the name of their parent. The first 1,000 entities keep their names until the server stops, also when they are deleted, and all others are `$other`, which cannot be the name of an entity.
- **Without a listener**, each change costs one check. A link looks up the counters of its entity once, and `$management` once for each request. Tag values are created once for each entity, so counting never allocates.

## Buffer ownership

| Memory | Owner | Rule |
|---|---|---|
| Spans in `IncomingDelivery` and `DeliveryOutcome` | The caller | Invalid after the call returns. The receiver copies the payload once, into an array of the exact size |
| `EncodedMessage.Bytes` | The message, for life | Nothing modifies or pools it, so many subscriptions can hold the same instance |
| `IncomingDelivery.Chunks` | The endpoint, once it keeps them | The engine never uses the chunks again. It gives back what the budget counts for them, unless the endpoint has called `ReceivedChunks.TakeOver` |
| `MessageChunks` | All messages that share it, for life | Nothing modifies or pools the chunks. Whoever counts one of these messages holds the chunks, and must release them once |
| `TopicPayload` | The records of the subscriptions that hold it | Counts its records. The last one to go returns the bytes to the size of the topic and to the memory budget, so every record that is removed or replaced must call `StoredMessage.Release` once |
| `LinkTransfer.DeliveryTag` and `LinkTransfer.Prefix` | The caller | The engine copies them during `TrySend` |
| `LinkTransfer.Payload` and `LinkTransfer.Rest` | The message | The engine refers to them until they have been written |

`SectionRange` values describe the canonical order of the sections. Python can encode delivery annotations last, so the scanner normalises the order.

### Large messages

A message above `MessageDecoder.MaxBlockSize`, which is 1 MB, is a `ChunkedMessage`. Clients cannot send one yet, because no entity accepts more than 1 MB. All smaller ones are in one block.

- **Why.** An array of 85,000 bytes or more goes to the large object heap, and one array for 100 MB needs that much free memory in one piece. Every copy would need it again.
- **Receiving.** The engine collects the message in chunks and gives them to the endpoint, as [described below](#receiving-large-messages).
- **Layout.** The sections before the body are together in `EncodedMessage.Bytes`, so that everything that reads or changes properties works as for a small message. The body stays in the chunks in which it arrived. The footer is a chunk of its own, because the decoder can change its keys.
- **Decoding.** `SectionExtractor` copies all sections except the body, and puts a short placeholder in its place. The usual scanner and decoder then read that copy. All sections beside the body can have 64 KB together, which is the quota of Service Bus for the properties. A large message with more is refused.
- **Changes.** `MessageRewriter` writes new sections and shares the chunks. So dead-lettering, forwarding and the actions of rules never copy a body.
- **Sending.** `LinkTransfer.Rest` is the first chunk. The outbox remembers the chunk of the next byte, so that no frame looks for it from the start.
- **Replies.** `AmqpWriter.ReserveBinary` can write a binary whose end stays in its chunks. All sizes include that end. `RequestResponseNode` then puts the chunks between the parts that were written.

### Receiving large messages

`IncomingLink` collects a message in chunks of 64 KB when its link accepts messages above `LinkAttachResult.MaxBlockSize`. That is 1 MB, or 2 MB for `$management`. A message that turns out to be no larger than a block is copied into one array, and the endpoint gets it as before. A larger one arrives in `IncomingDelivery.Chunks`. Each frame is copied once, so the read loop never copies or searches a whole message in one step. Links with a lower limit, which are all links of today, do not use chunks.

**Limits.** The limit of a connection is too low for a large message, and one that depended on the size of the message would let a few connections fill the budget. `LargeMessages` therefore limits the partly received large messages of all connections together:

| Message | Limit |
|---|---|
| The largest of them | All of the budget that is free |
| All others together | A quarter of the budget |

- **One can always arrive.** A message that fits into the budget arrives when nothing else uses it. When it cannot, because others use the room, it is refused with `server-busy`.
- **They never block each other.** Nothing waits: a message without room is dropped with its next frame. Its memory goes back under the same lock, before another message is judged. So two messages that do not fit together cannot fail together either, and the last one that is left can use the whole budget.
- **They do not stop small messages.** The three quarters that the others cannot use are free for all other work, unless the largest needs them. Large messages are also not in the total of `SharedConnectionMemory`, where one of them would take the limits of all connections down to their lowest values.
- **What this does not prevent.** A client that sends a message of the size of the budget and does not complete it holds that room until it disconnects or its connection times out. The same client could also store the message and never receive it.
- **After a refusal.** `IMemoryBudget.TryReserveMore` ignores that the budget refuses new messages until it is below 90%. Otherwise, the refusal of one large message would also end the other, which has room.

**A message that can never fit** together with its overhead is refused with `message-size-exceeded` instead of `server-busy`, because the SDKs try again after the latter. The engine drops it long before its last frame, but goes on counting its length, so that it knows the reason at the end. This is not recorded as a refusal of the budget.

**The charge moves with the chunks.** The budget counts them from the frame that brought them until nobody holds them, without a gap and never twice:

1. `LargeMessages` counts them while they arrive.
2. `ReceivedChunks.TakeOver` passes the count to the endpoint. When the endpoint refuses the message, the engine gives it back.
3. `MessageChunks.BeginReceive` changes it to what the broker counts for the same chunks, in one step, and makes the endpoint their first holder.
4. The send reserves only the rest: the sections beside the body, and the overhead. This rest does not fail because of what others use, since the message has already arrived. In a transaction, the reservation takes over the count of the chunks.
5. `MessageChunks.EndReceive` lets go of the chunks. They stay counted if an entity holds them now.

**Requests.** `$management` accepts a request that is 1 MB larger than the largest message of its entity, if that is above 1 MB, and otherwise 2 MB. `LargeRequest` leaves the messages of a schedule request in their chunks and copies the rest, which can have 2 MB. No other request may be larger than that.

**Batches** can have at most 1 MB, also when the entity accepts larger messages.

## Pairing response links

A request on `$cbs` or `$management` is answered on a response link in the same AMQP session. Find it in this order:

1. The link whose target address (`AttachContext.PeerAddress`) equals the request's `reply-to`.
2. The link whose name equals `reply-to`.
3. The most recently opened response link to the same node. This is also the rule for a request without `reply-to`.

Only links to the same node count. When several links match a rule, the most recently opened one wins, because an older one can be left over.

.NET, Java and Go repeat the address in `reply-to`. JavaScript sends the link name instead, and Python sends no `reply-to` on `$cbs`.

`RequestResponseNode` in `Route127.Azure.Protocol` does this for every node that answers requests. It also decodes requests, keeps responses until the link has credit, and cancels slow operations when the response link ends. A new node implements `IRequestHandler` and registers an `ILinkNode` with `ServiceBusLinkResolver`.

`ManagementNode` accepts the links to `<entity>/$management` for every kind of entity, and `ManagementRequestHandler` answers their requests. Each operation is a class that implements `IManagementOperation`, with one line in `ManagementOperations`. An operation gets the bytes of the request in a `ref struct`, so the compiler stops it from keeping them after it returns. It answers with a `BrokerError` or a writer for the body, and the handler writes the status and the error conditions. The session operations ask an `ISessionLinkFinder` for the lock of the link that a request names, so that a receiver without its session cannot change the session of the next one.

A client can limit the size of a message on its response link. `NodeRequest` and `ManagementRequest` carry the limit of the link that gets the reply, and the room that it leaves for the body. Nothing enforces it later, so an operation whose reply can have several entries must stop or refuse before it changes anything. An entry that the client cannot ask for in a smaller part, such as a single message, is returned whatever its size.

## Transactions

`TransactionManager` has the active transactions of each owner. A `BrokerTransaction` is a list of operations that were checked and wait for the commit.

- **Without a transaction.** Every operation has its own path, and pays one null check.
- **An operation in a transaction.** It rewrites its message first, without a lock. Then it holds the lock of the transaction, and inside it that of the entity, for the checks. It reserves memory and entity size at once, so a commit cannot fail for lack of space. The room for a session state must also outlast a change of the current state, so `SessionLock.StateRoom` keeps it until no transaction needs it.
- **Nothing is stored before the commit.** So receivers, peeks and counts need no check for transactions. Only `EntitySize.PendingBytes` tells which bytes to leave out of the size of a topic.
- **Settled messages.** They stay locked. `LockTracker.Suspend` keeps the lock from ending. For a session, `SessionLock.PendingCount` keeps the lock of the session.
- **One end.** A discharge, the end of the owner and a time-out race for one change of the state under the lock of the transaction. The winner has the operations alone, so it needs that lock no more.
- **Commit.** `TransactionCommit` works in steps, each for all operations: evaluate rules, take the entity locks in ascending id, check everything again, store what needs memory, make the other changes, let go of session locks, dispatch, release the locks. A failed check changes nothing, and the transaction is rolled back. When there is no memory to store something, what was stored before is removed again, and the transaction is rolled back too. What an operation does after the entity lock, such as dead-lettering a message that failed too often, comes after the commit as well.
- **Number of active transactions.** At most `TransactionManager.MaxActive` for one owner, because a transaction without operations never times out. They do not reserve memory: a client must be able to begin one and complete messages when the memory budget is used.
- **Time limit.** Two minutes from the first operation, on the broker clock. One timer serves all transactions of a broker, because all have the same limit. The list that it serves is in the order of the deadlines, because operations can register in another order than they read the time. Every use also compares the time, so the timer may be late.

To add an operation, derive from `TransactionOperation`. `Check` must cover everything that can change between the operation and the commit, and `Apply` must not fail. `Store` does what needs memory, and `Unstore` undoes it without any. When nothing else limits how often one transaction can have the operation, reserve memory for the operation itself, as setting a session state and cancelling scheduled messages do.

## Transaction coordinator

`CoordinatorNode` accepts the links on which clients start and end transactions. `IncomingEntityLink`, `OutgoingEntityLink` and `$management` pass the transaction of an operation to the broker.

- **Owner.** A transaction belongs to its `ConnectionInfo`, so every coordinator link of the connection can end it.
- **Order.** `CoordinatorLink` completes a command before `OnMessage` returns. The next frame of the connection, which can settle the same message again, then finds the transaction ended.
- **End of a link.** It rolls back the active transactions that were declared on that link. The link keeps only their ids, because a time-out or another link can end them first. `CoordinatorNode.OnConnectionEnded` rolls back whatever a connection still has.
- **Failures.** Each gets a `rejected` outcome, and the link stays open. A command that was sent settled has no outcome, so its failure is logged as a warning, at most 10 a minute.
- **Lost settlements.** A link that ends forgets its deliveries, but `DeliveryTracker` keeps the range of their ids. When the client settles one of them in a transaction, `ILinkEndpointResolver.OnSettlementLost` leads to `ITransactionManager.RefuseCommit`, so the commit rolls back. One range for each AMQP session costs no memory for closed links. It can include ids that were settled, so a commit can fail without need, but never succeed without the settlement.
- **Transfer groups.** An AMQP session whose first link is to the coordinator is a `TransferGroup`: its transactions can send to several entities, via the entity of the next link. `EntityLinkResolver` notes the order of the links, and `IncomingEntityLink` then calls `EnqueueTransfer` of the entity on the way. Only the read loop of the connection uses a group, so it has no lock. `TransferGroups` holds the AMQP sessions weakly, because nothing tells it when one ends.
- **Requests.** `IManagementOperation.IsTransactional` says whether a request to `$management` takes part in its transaction. The other operations ignore the transaction, because .NET adds it to every request in its scope.

## Logging

- **Events.** Each is a `[LoggerMessage]` method with an event id that is unique in its assembly. `ArchitectureTests` checks the ids. Do not reuse the id of a removed event.
- **Levels.** `Information` is for start, stop and changes of entities, so messages add no lines at the default level. What a client can cause for each message or request is `Debug` or `Trace`. A `Warning` that each message or refused connection could repeat goes through a `LogLimit`, which allows a number of them each minute and counts the rest.
- **Hot paths.** The generated methods check `IsEnabled` before they format anything. Check it yourself before you compute an argument.
- **Locks.** Never log while holding an entity lock or the lock of a transaction. Collect what happened, and log it after the lock is released. What a commit did is logged after all of its locks, and a rollback logs nothing. `MemoryBudget` can change under an entity lock, so it logs from the thread pool. It logs that it is full at most once a minute, and that there is room again only after that.
- **Names from clients.** Pass them as `LogText`, which escapes control characters and cuts at 256 characters. It does this only when the text is written. Pass the address of a link or the audience of a token as `LogAddress`, which also leaves out the user information and the query of a URI.
- **Secrets.** Never log a key, a token, an `Authorization` header, a query string, a password, a message body, or the dead-letter reason of a client.
- **The host's logger.** It can throw. `SafeLoggerFactory` and the constructor of `Broker` wrap it in `SafeLogger`, so that a broken logger never makes an operation fail or leaves the server running. Create loggers only from the factory that `EmulatorServer` passes on.

## Errors

Expected refusals are values: `BrokerError`, `BrokerResult<T>` or `LinkAttachResult.Refusal`. Exceptions are only for programming errors. `BrokerErrorCode` is the complete list of reasons for which the broker can refuse something. The broker never names an AMQP condition; the protocol layer translates the codes.

- **One table.** `ErrorMapper` in `Route127.Azure.Protocol` has the condition, status code and text for each code. No other code in that project names a condition. Errors that the AMQP engine finds itself, such as a message above the size limit of its link, have their conditions in `Route127.Amqp.Server`.
- **Permanent failures.** Never give them `amqp:internal-error` or a condition that is not in the table. The .NET SDK tries again after both.
- **Tracking id.** Each text from the table ends with a new id, and the log entry about the failure contains the same text. Most of these entries have the level `Debug`.
- **No memory.** When the heap is full, any allocation can throw an `OutOfMemoryException`. If that happens in the code of an endpoint, its link ends. Anywhere else in a frame of a session, or in work that waited for the read loop, the session ends with `amqp:internal-error`, because its window, its deliveries or its links can be wrong. The other sessions do not use those, so they and the connection stay. A session that cannot be created is refused in the same way. The connection closes in these cases:
    - The frame was `open`, `begin`, `end` or `close`, and more than the creation of a session failed. The client could otherwise wait for an answer for ever.
    - The session had ended already, or could not be ended.
    - The failure was in what all sessions share: the read loop, the writer, or the list of links that wait to send again.
    - It was any other exception. That is an error in the server, and nobody knows what it left behind.
- **Ending without memory.** The code that ends a session or a link must give back everything that is counted for the connection and the server, also when an allocation in it fails. In `ConnectionOutbox`, allocate before you change something that sessions share.
- **Links without memory.** No member of `IAmqpLink` throws when there is no memory, because its caller can be in the middle of a change to an entity, or be a timer. The link reports it to its session, and the read loop then ends that session. `TrySend` returns false, so the broker keeps the message.
- **Timers and work items.** An exception from one ends the process, and all messages are lost. So each catches `OutOfMemoryException`, logs it and tries again after a second. Any other exception is an error in the server and is not caught. A new timer or work item has to do the same. Use `LockTimer` where possible, because it does. When there is no memory to create its timer, `TimerRetries` tries again after a second. The broker creates the timer of that one at the start.
- **Lost wakes.** The thread pool can have no memory for a work item. What was asked for is noted before, so only the wake is lost.
    - **Forwarders** wait for their retry timer. So whoever wakes one under a lock has to call `UpdateTimers` of its entity after the lock.
    - **The read loop**, while it waits for its own signal, is woken when the timer of the connection rings: within a second while the connection closes or waits for a resolver, and otherwise with the next heartbeat check, at the latest after 4 minutes. The writer is woken in the same way, and every second when the close limit has passed. A lost wake of `SharedConnectionMemory` is made up for by the next release, or when the timer of any connection rings.
    - **A `Pipe`** queues work items of its own, inside .NET. When that fails, it has already forgotten who waits. So the engine awaits each read and flush of a pipe through `PipeWait`, which remembers it. The timer of the connection looks for such a loop whenever it rings, and `Wake` does so at once. This covers TCP without TLS, and the pipes between the engine and a WebSocket. When the failure is in Kestrel or in `WebSocketPipe`, while new data arrives, that side closes the connection, and the read loop then notices it.
    - **`WebSocketPipe`** runs its own loops, and the writer of the engine, on the calling thread when the pool has no memory. The read loop must not run like that, because its caller can hold a lock.
    - **Not covered:** the reads that TLS, the protocol detection and the HTTP layer below a WebSocket do on the socket. Kestrel closes the socket then, but the code that waits for it is lost, so the connection stays until the server stops. [#450](https://github.com/thomhurst/Route127/issues/450) has this.
- **Changes to an entity.** Get the memory for a change before its first step, for example with `LockTracker.Reserve`, or undo the steps before the exception leaves. Otherwise a message can stay locked by a lock that nobody has and that never ends. A lock that has ended leaves its table last, so the timer finds it again when there was no memory for the rest. Giving memory back is optional, so a failure there is ignored. A batch is stored completely or not at all. A topic does that for each subscription, so some can have a message when the send fails: [#464](https://github.com/thomhurst/Route127/issues/464).
- **Changes that a timer makes.** Leave what is due in its place until the change has succeeded, as `MessageExpiry` and the activation of scheduled messages do. The timer then finds it again after a second.
- **Dispatching without memory.** The operation that made a message available has already succeeded, so `Dispatch` does not throw. The message stays ready, and the timer of the locks dispatches again after a second. A message that cannot move to the dead-letter subqueue becomes available again too.
- **Testing it.** `AllocationFaults.BeforeAllocation`, in `src/Shared`, marks allocations of the engine, the protocol and the broker whose place between other statements matters, and the tests let each of them fail. The published server has the switch for it off, and the compiler then removes the calls.
- **Senders.** A failed send leaves the link open, unless the entity was deleted or disabled. The link then ends, because it would otherwise stay connected to an entity that is gone, also after a new one with the same name exists.
