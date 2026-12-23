---
title: Troubleshooting
description: Common problems with Route127.Azure, why they happen and what to do.
---

Start with the log of the container. Its last lines say why the server stopped, or that it is ready:

```shell
docker logs route127
```

`Emulator Service is Successfully Up!` means that the server is ready. To see each refused request, start the container with `-e ROUTE127_LOG_LEVEL=Debug`.

The error texts on this page can differ a little between SDK versions.

## Connection refused

**What you see:** the client cannot connect at all.

| SDK | Error |
|---|---|
| .NET | `ServiceBusException` with the reason `ServiceCommunicationProblem`: `Connection refused` |
| Java | `Retries exhausted` and `Did not observe any item or terminal signal within ...`. Only the log of the SDK, at the level `WARN`, says `Connection refused` |
| Python | `ServiceBusConnectionError`: `[Errno 111] Connection refused` |
| JavaScript | `ECONNREFUSED: connect ECONNREFUSED 127.0.0.1:5672` |
| Go | `connlost`: `dial tcp [::1]:5672: connect: connection refused` |

**Why, and what to do:**

- **The client runs in another container.** There, `localhost` is the client's own container. Put both containers on the same Docker network, and use the name of the server's container or Compose service:

  ```text
  Endpoint=sb://route127;SharedAccessKeyName=RootManageSharedAccessKey;SharedAccessKey=SAS_KEY_VALUE;UseDevelopmentEmulator=true;
  ```

  If the server's port is published on the host, `host.docker.internal` also works in Docker Desktop. [From another container](connecting.md#from-another-container) lists the limits of some SDKs.
- **The error names port 5671.** The client is using TLS. See [TLS errors](#tls-errors).
- **The error names port 80 or 443.** An administration client, or a client that uses WebSockets, needs a [port in the connection string](connecting.md#when-a-port-is-needed). The administration client of Java always uses port 443, unless you [change the address of its requests](connecting.md#administration-in-java).
- **The server is not running or not ready.** Look at its log, and check that `docker ps` shows the published ports.

## TLS errors

**What you see:** one of these, or [connection refused](#connection-refused) on port 5671, because the port with TLS is off by default.

| Client | Error |
|---|---|
| .NET administration | `The SSL connection could not be established`, with the inner error `Cannot determine the frame size or a corrupted frame was received.` |
| Python administration | `[SSL: WRONG_VERSION_NUMBER] wrong version number` |
| JavaScript | `Failed to connect`, when the connection string has port 5672 |
| Go | `connlost`: `EOF`, when the connection string has port 5672 |

**Why, and what to do:**

- **`UseDevelopmentEmulator=true` is missing.** Without it, every client uses TLS, but ports 5672 and 5300 do not. Add it to the end of the connection string.
- **The SDK is too old to know that setting.** Python 7.13.0 and Java 7.17.7 ignore it and use TLS. .NET 7.17.5 accepts it only for the local machine, and otherwise says `The Service Bus emulator is only available locally. The endpoint must reference to the local host.` Update the SDK: Java needs [7.17.8](https://github.com/Azure/azure-sdk-for-java/blob/42eb155efac0f9c8d36eedc7357862382b5fb71d/sdk/servicebus/azure-messaging-servicebus/CHANGELOG.md), Python [7.14.0](https://github.com/Azure/azure-sdk-for-python/blob/e8924c9a16d17c7e2691e0d4546b6815a212ad4a/sdk/servicebus/azure-servicebus/CHANGELOG.md), and Go [1.7.1](https://github.com/Azure/azure-sdk-for-go/blob/534275c0903d028c52e654a4208bd4b8eadc3b21/sdk/messaging/azservicebus/CHANGELOG.md) for a host other than `localhost`.
- **The client always uses TLS.** Some clients do so even with that setting, for example the administration clients of Java, Python and Go. [Connect with an SDK](connecting.md) shows how to use those without TLS. Otherwise turn on the [port with TLS](run-from-source.md#tls).

If you use the port with TLS, the client must also trust its certificate. Otherwise the error is about the certificate:

| SDK | Error |
|---|---|
| .NET | `The remote certificate is invalid because of errors in the certificate chain: UntrustedRoot` |
| Java | `PKIX path building failed`, only in the log of the SDK |
| Python | `[SSL: CERTIFICATE_VERIFY_FAILED] certificate verify failed: self-signed certificate` |
| JavaScript | `DEPTH_ZERO_SELF_SIGNED_CERT`: `self-signed certificate` |
| Go | `x509: certificate signed by unknown authority` |

[Connect with TLS](connecting.md#tls) says how each client trusts it. A certificate that the server creates is new after each start, so download it again after a restart.

## An entity is not found

**What you see:** `The messaging entity 'sb://localhost/orders' could not be found.` The .NET SDK gives the reason `MessagingEntityNotFound`. Python 7.15.0 hides the text when it sends to a missing queue, and raises `ServiceBusAuthenticationError` with `Error condition: amqp:client-error`.

**Why:** the server does not create an entity when a client uses it. Everything is in memory, so an entity that a client created is gone after a restart.

**What to do:**

- Look in the log. At start-up it has a line for each entity, for example `Created Queue queue.1.` If you see `queue.1` and `topic.1` instead of your own entities, the server is using the default file of the image. Mount your `Config.json` at exactly `/ServiceBus_Emulator/ConfigFiles/Config.json`.
- The server reads the file only when it starts. Restart the container after a change.
- Add the entity to `Config.json`, or create it with an administration client each time that the server starts.

## Locks end early

**What you see:** completing a message fails, although its lock should not have ended yet:

```text
The lock supplied is invalid. Either the lock expired, or the message has already been removed from the queue.
```

The .NET SDK gives the reason `MessageLockLost`. Or the time at which a lock ends, such as `LockedUntil` in .NET, is already in the past when the message arrives.

**Why:** the server uses the clock of its container to decide when a lock ends. With Docker Desktop, that is the clock of a virtual machine, which can be wrong after the computer sleeps. When the clock is corrected and jumps forward, every lock that should have ended by the new time ends at once. While it is behind, the server reports times that are in the past for the client.

**What to do:** compare both clocks:

```shell
date -u
docker run --rm busybox date -u
```

If they differ by more than a second or two, restart Docker Desktop. If they agree, processing takes longer than the lock: raise `LockDuration`, to at most 5 minutes, or renew the lock.

A clock that jumps also affects session locks, scheduled messages and time-to-live.

## The server says that it is busy

**What you see:** sending fails with `com.microsoft:server-busy`, often only after the SDK has tried again for some time:

```text
The broker has used its memory budget of 5242880 bytes. Receive messages to free memory, or raise the budget.
```

The .NET SDK gives the reason `ServiceBusy`, and Python raises `ServiceBusServerBusyError`. The log of the server has a warning that starts with `The memory budget of`.

**Why:** all messages are in memory, and they have used the budget. The server refuses new messages and keeps those that it has.

**What to do:**

- Receive or delete messages. Sending works again when less than 90% of the budget is in use. Look for messages that nothing receives, for example in a subscription without a receiver or in a dead-letter queue.
- Give the container more memory, or set `ROUTE127_MEMORY_BUDGET_MB`. [Memory](https://github.com/thomhurst/Route127/blob/main/README.md#memory) explains how the budget is chosen.

The error `The maximum entity size has been reached or exceeded` is a different one: a single queue or topic has reached its own `MaxSizeInMegabytes`.

## A session receiver times out

**What you see:** accepting the next session of an empty queue or subscription fails after a wait:

```text
The operation did not complete within the allotted timeout.
```

| SDK | Error |
|---|---|
| .NET | `ServiceBusException` with the reason `ServiceTimeout` |
| Java | `IllegalStateException`: `com.microsoft:timeout` |
| Python | `OperationTimeoutError` |
| JavaScript | `ServiceBusError` with the code `ServiceTimeout` |
| Go | `timeout`: `com.microsoft:timeout` |

**Why:** this is normal, and not a problem with the connection. The client asked for any session that has messages, and none became available in time. Sessions that another receiver has locked do not count.

**What to do:** catch this error and try again. In .NET and Java, the session processor does that for you. To wait for a shorter or longer time, change the try timeout of the client, `max_wait_time` in Python, or the deadline of the context in Go. If there should be messages, check that they were sent with a session ID and that no other receiver holds the session.

## The container stops at once on an old amd64 machine

**What you see:** the container stops with exit code 134, and its log has only this:

```text
The current CPU is missing one or more of the following instruction sets: SSE, SSE2, SSE3, SSSE3, SSE4.1, SSE4.2, POPCNT
```

**Why:** on amd64, .NET 11 needs a CPU with x86-64-v2, which includes SSE4.2 and POPCNT. A very old CPU does not have it. A virtual machine can also hide it from its guest, for example QEMU with the CPU model `qemu64`.

**What to do:** check for both features on the machine that runs Docker. This prints two lines when the CPU has them:

```shell
grep -m1 '^flags' /proc/cpuinfo | grep -owE 'sse4_2|popcnt'
```

In a virtual machine, choose a newer CPU model, such as `host`. Otherwise use another machine. No setting of the server avoids this.

## `Config.json` cannot be read or is not valid

**What you see:** the container stops with exit code 1, and its log ends with one of these errors.

### Not valid

```text
Config.json is not valid: /ServiceBus_Emulator/ConfigFiles/Config.json
  $.UserConfig.Namespaces[0].Queues[0].Properties.LockDuration: "PT10M" is not allowed. Use a duration from PT5S to PT5M.
  $.UserConfig.Namespaces[0].Queues[0].Properties.MaxDeliveryCount: 0 is not allowed. Use a whole number from 1 to 2147483647.
```

There is a line for each error, with the place in the file and what to write instead. `[0]` is the first item of a list. For a mistake in the JSON itself, the error has the line and the position:

```text
  $: Invalid JSON at line 4, position 32. '"' is invalid after a value. Expected either ',', '}', or ']'.
```

### Cannot be read

```text
Config.json cannot be read: /ServiceBus_Emulator/ConfigFiles/Config.json
  The user that runs the server is not allowed to read it.
```

The server runs as user 1654. Run `chmod a+r Config.json` on the host. `The file does not exist.` means that a directory without the file is mounted over `ConfigFiles`.

### Docker cannot mount it

```text
error mounting "..." to rootfs at "/ServiceBus_Emulator/ConfigFiles/Config.json": ... not a directory: Are you trying to mount a directory onto a file (or vice-versa)?
```

This error comes from Docker. The path on the host is wrong, and Docker can create an empty directory there. Remove that directory if it is empty, and use the full path of the file, for example `-v "$PWD/Config.json:/ServiceBus_Emulator/ConfigFiles/Config.json:ro"`.

In zsh, write `${file}:ro` and not `$file:ro` when the path is in a variable. zsh reads `:r` as an instruction to remove the extension, so the file is mounted in the wrong place, and the server starts with its default entities.
