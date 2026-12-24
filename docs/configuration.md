---
title: Configuration
description: Every setting of the Route127.Azure container, with its default, its range and the errors that it can give.
---

The container has two kinds of settings: a `Config.json` with the entities, and environment variables for everything else. It needs neither. The server reads both once, when it starts.

[Inside a .NET process](in-process.md) there are no environment variables. [The README of the package](https://github.com/thomhurst/Route127/blob/main/src/Route127.Azure/README.md) lists the options there. A `Config.json` works in the same way.

## Ports

| Port | Use | Setting |
|---|---|---|
| 5672 | AMQP, and the same HTTP as port 5300. Without TLS | None. Publish it on another port of the host with `-p` |
| 5300 | HTTP: the management API and `/health` | `EMULATOR_HTTP_PORT` |
| 5671 | The same as port 5672, with TLS. Off by default: see [TLS](#tls) | `ROUTE127_TLS_PORT` |

Every port also accepts AMQP over WebSockets, at `/$servicebus/websocket`.

## Environment variables

An empty value is the same as none, because Docker Compose passes an empty value for a variable that is not set. A value that cannot be used stops the container with exit code 1. Standard error then has one line that names the variable, for example:

```text
EMULATOR_HTTP_PORT must be a port from 1 to 65535 other than 5672, but it is '5672'.
```

### Variables of Microsoft's emulator

| Variable | Default | Effect |
|---|---|---|
| `EMULATOR_HTTP_PORT` | `5300` | The HTTP port inside the container: 1 to 65535, but not 5672 |
| `ACCEPT_EULA` | | Accepted and ignored. Route127 has no EULA |
| `SQL_SERVER` | | Accepted and ignored. Route127 never connects to SQL Server |
| `MSSQL_SA_PASSWORD` | | Accepted and ignored |
| `SQL_WAIT_INTERVAL` | | Accepted and ignored |

You can remove the ignored variables, and the SQL Server container too.

### Variables of Route127

| Variable | Default | Values |
|---|---|---|
| `ROUTE127_LOG_LEVEL` | `Information` | The lowest level in the [log](#log): `Trace`, `Debug`, `Information`, `Warning`, `Error` or `None`. Upper and lower case are the same |
| `ROUTE127_MEMORY_BUDGET_MB` | 40% of the available memory | The [memory](#memory) for messages and other data of clients: a whole number from 1 to the available memory in MB |
| `ROUTE127_TIER` | `Standard` | The tier of Azure Service Bus that the server behaves like: `Standard` or `Premium`. [Premium](#premium-tier) allows messages of up to 100 MB. Upper and lower case are the same |
| `ROUTE127_TLS_SELF_SIGNED` | `false` | `true` turns on [TLS](#tls) with a certificate that the server creates |
| `ROUTE127_TLS_SELF_SIGNED_HOSTS` | | More DNS names or IP addresses for that certificate, separated by commas, for example the name of a Compose service |
| `ROUTE127_TLS_CERT_PATH` | | Turns on TLS with your own certificate instead: a PEM file, with any intermediates after the certificate of the server, or a PFX file |
| `ROUTE127_TLS_KEY_PATH` | | The private key as a PEM file. Without it, the key is in the PEM file of the certificate |
| `ROUTE127_TLS_CERT_PASSWORD` | | The password of the PFX file or of the encrypted PEM key. It is never logged |
| `ROUTE127_TLS_PORT` | `5671` | The port for TLS inside the container: 1 to 65535, but not one of the other two ports |

The .NET runtime inside the server also reads variables of its own, which start with `DOTNET_`. [Performance](performance.md) explains the runtime settings of the image.

## Config.json

The container reads the same `Config.json` as Microsoft's emulator, from `/ServiceBus_Emulator/ConfigFiles/Config.json`. The image has [Microsoft's default file](https://github.com/thomhurst/Route127/blob/main/docker/Config.json) there, with `queue.1`, and `topic.1` with four subscriptions. Mount your own file to replace it:

```shell
docker run --rm --name route127 -p 5672:5672 -p 5300:5300 \
  -v "$PWD/Config.json:/ServiceBus_Emulator/ConfigFiles/Config.json:ro" ghcr.io/thomhurst/route127-azure:latest
```

User 1654 must be able to read the file. The server uses the same path when it runs outside a container.

- **Names of properties** can have any case.
- **Comments and trailing commas** are allowed.
- **`null`** is the same as a missing property.
- **Unknown properties** are ignored, with a warning in the log. When a property occurs twice, the last one is used, also with a warning.
- **Durations** are in ISO 8601 format, for example `PT30S`, `PT1M` or `P14D`.

### Full example

This file uses every setting:

```json
{
  "UserConfig": {
    "Namespaces": [
      {
        "Name": "sbemulatorns",
        "Queues": [
          {
            "Name": "orders",
            "Properties": {
              "DefaultMessageTimeToLive": "P14D",
              "LockDuration": "PT30S",
              "MaxDeliveryCount": 10,
              "RequiresSession": true,
              "RequiresDuplicateDetection": true,
              "DuplicateDetectionHistoryTimeWindow": "PT10M",
              "DeadLetteringOnMessageExpiration": true,
              "ForwardDeadLetteredMessagesTo": "failed"
            }
          },
          {
            "Name": "incoming",
            "Properties": {
              "ForwardTo": "events"
            }
          },
          {
            "Name": "failed"
          }
        ],
        "Topics": [
          {
            "Name": "events",
            "Properties": {
              "DefaultMessageTimeToLive": "PT1H",
              "RequiresDuplicateDetection": true,
              "DuplicateDetectionHistoryTimeWindow": "PT20S"
            },
            "Subscriptions": [
              {
                "Name": "everything"
              },
              {
                "Name": "audit",
                "Properties": {
                  "DefaultMessageTimeToLive": "PT1H",
                  "LockDuration": "PT1M",
                  "MaxDeliveryCount": 3,
                  "RequiresSession": false,
                  "DeadLetteringOnMessageExpiration": true,
                  "ForwardTo": "",
                  "ForwardDeadLetteredMessagesTo": "failed"
                },
                "Rules": [
                  {
                    "Name": "large-orders",
                    "Properties": {
                      "FilterType": "Sql",
                      "SqlFilter": {
                        "SqlExpression": "sys.Label = 'order' AND amount > 1000"
                      },
                      "Action": {
                        "SqlExpression": "SET priority = 'high'"
                      }
                    }
                  },
                  {
                    "Name": "red-messages",
                    "Properties": {
                      "FilterType": "Correlation",
                      "CorrelationFilter": {
                        "ContentType": "application/json",
                        "CorrelationId": "id1",
                        "Label": "subject1",
                        "MessageId": "msgid1",
                        "ReplyTo": "replies",
                        "ReplyToSessionId": "session2",
                        "SessionId": "session1",
                        "To": "xyz",
                        "Properties": {
                          "colour": "red",
                          "size": 10,
                          "weight": 1.5,
                          "urgent": true
                        }
                      }
                    }
                  }
                ]
              }
            ]
          }
        ]
      }
    ],
    "Logging": {
      "Type": "File,Console"
    }
  }
}
```

### Structure

| Property | Type | Default | Meaning |
|---|---|---|---|
| `UserConfig` | Object | Required | Everything else is in it |
| `UserConfig.Namespaces` | Array | Required | Exactly one namespace |
| `UserConfig.Logging.Type` | String | `Console` | `File`, `Console` or `File,Console`, in any order. `File` also writes the [log](#log) to files. Another value gives a warning, and `Console` is used |

The namespace has these properties:

| Property | Type | Default | Meaning |
|---|---|---|---|
| `Name` | String | Required | Any text that is not empty. Microsoft's emulator allows only `sbemulatorns` |
| `Queues` | Array | Empty | The queues. Each has a `Name` and `Properties` |
| `Topics` | Array | Empty | The topics. Each has a `Name`, `Properties` and `Subscriptions` |

A subscription has a `Name`, `Properties` and `Rules`. Only the names are required.

| Name of | Longest | Allowed |
|---|---|---|
| A queue or topic | 260 characters | It starts with a letter or digit. `/` can separate parts. `@`, `?`, `#`, `*`, `\` and control characters are not allowed, and neither is a part after a `/` that is `Subscriptions` or starts with `$` |
| A subscription or rule | 50 characters | The same, but without `/`. A rule can also be called `$Default` |

Names that differ only in case are the same. A queue and a topic cannot share a name.

A file can have at most 10,000 queues and topics together. A topic can have at most 2,000 subscriptions, 2,000 SQL filters and 100,000 correlation filters. The rule `$Default` of a subscription without rules counts as a SQL filter.

### Properties of queues, topics and subscriptions

| Property | For | Type | Default | Range |
|---|---|---|---|---|
| `DefaultMessageTimeToLive` | All | Duration | `PT1H` | From `PT1S`. It is also the longest that a message can have |
| `LockDuration` | Queues, subscriptions | Duration | `PT1M` | `PT5S` to `PT5M` |
| `MaxDeliveryCount` | Queues, subscriptions | Whole number | `3` | 1 to 2147483647 |
| `RequiresSession` | Queues, subscriptions | Boolean | `false` | |
| `DeadLetteringOnMessageExpiration` | Queues, subscriptions | Boolean | `false` | |
| `ForwardTo` | Queues, subscriptions | String | None | The name of a queue or topic in the file. Empty means none |
| `ForwardDeadLetteredMessagesTo` | Queues, subscriptions | String | None | The same as `ForwardTo` |
| `RequiresDuplicateDetection` | Queues, topics | Boolean | `false` | |
| `DuplicateDetectionHistoryTimeWindow` | Queues, topics | Duration | `PT20S` | `PT5S` to `P7D` |

Queues cannot forward to each other or themselves in a circle.

The ranges are wider than those of Microsoft's emulator, which for example allows at most 10 deliveries and a time-to-live of one hour.

### Rules

A subscription without rules gets the rule `$Default`, which matches every message. A subscription with rules gets only those. A rule has a `Name` and `Properties`:

| Property | Type | Default | Meaning |
|---|---|---|---|
| `FilterType` | String | Required | `Sql` or `Correlation`, in any case |
| `SqlFilter.SqlExpression` | String | Required for `Sql` | The condition, with at most 1,024 characters |
| `CorrelationFilter` | Object | Required for `Correlation` | At least one of the conditions below. A message must match all of them |
| `Action.SqlExpression` | String | None | What to change in a message that matches, with at most 1,024 characters. An `Action` without it is ignored, with a warning |

The conditions of a `CorrelationFilter`:

| Property | Type | Compared with |
|---|---|---|
| `ContentType` | String | The content type |
| `CorrelationId` | String | The correlation id |
| `Label` | String | The subject, which older clients call the label |
| `MessageId` | String | The message id |
| `ReplyTo` | String | The address for replies |
| `ReplyToSessionId` | String | The session id for replies |
| `SessionId` | String | The session id |
| `To` | String | The address that the message is sent to |
| `Properties` | Object | The application properties with these names. Each value is a string, a boolean, a 64-bit integer or a double, and the type must match too |

One value can have at most 32 KB, and all names and values of a filter together 64 KB.

With `Sql`, a `CorrelationFilter` is ignored, because .NET Aspire writes one for every rule. With `Correlation`, a `SqlFilter` is ignored with a warning. `RequiresPreprocessing` is accepted in the `Properties` of a rule, in both filters and in the action, and has no effect.

### Start-up errors

If the file is not valid, the container stops with exit code 1. It prints every error, each with the JSON path of the value:

```text
Config.json is not valid: /ServiceBus_Emulator/ConfigFiles/Config.json
  $.UserConfig.Namespaces[0].Queues[0].Properties.LockDuration: "PT10M" is not allowed. Use a duration from PT5S to PT5M.
```

| Error | Cause |
|---|---|
| `Config.json cannot be read` | The next line has the reason: the file does not exist, it is a directory, or user 1654 is not allowed to read it |
| `Invalid JSON at line 3, position 35` | The file is not JSON. Lines and positions start at 1 |
| `The file must have this structure` | The file is not an object, or `UserConfig` is missing |
| `The number of namespaces is 2, but it must be 1` | There is no namespace, or more than one |
| `"5 minutes" is not allowed` | The value has the wrong type or format, or is out of range. The rest of the line says what is allowed |
| `The name is missing` | The namespace, or a queue, topic, subscription or rule, has no `Name` |
| `"A" is already the name of` | Two entities have the same name. The rest of the line has the path of the first one |
| `"nope" is not the name of a queue or topic in this file` | The target of `ForwardTo` or `ForwardDeadLetteredMessagesTo` does not exist |
| `Queues cannot forward to each other or themselves in a circle` | The rest of the line has the names of the queues |
| `The filter type is missing` | A rule has no `FilterType` |
| `SqlExpression is missing` | A rule with the filter type `Sql` has no expression |
| `The filter has no condition` | A `CorrelationFilter` is missing or empty |
| `Invalid filter expression at position 3` | The SQL of a filter is not valid. For an action, it says `Invalid action expression` |

When the host has no file at the path that you mount with `-v`, Docker creates a directory there. It then refuses to start the container, with an error that contains `not a directory`.

## Defaults of the management API

An entity that a client creates, for example with `ServiceBusAdministrationClient`, has the defaults of Azure Service Bus. The defaults of `Config.json` are those of Microsoft's emulator, so the same queue can behave differently:

| Property | In `Config.json` | Through the management API |
|---|---|---|
| `DefaultMessageTimeToLive` | 1 hour | No limit |
| `MaxDeliveryCount` | 3 | 10 |
| `DuplicateDetectionHistoryTimeWindow` | 20 seconds | 10 minutes |
| Shortest `DuplicateDetectionHistoryTimeWindow` | 5 seconds | 20 seconds |
| `LockDuration` | 1 minute | 1 minute |
| `RequiresSession`, `RequiresDuplicateDetection`, `DeadLetteringOnMessageExpiration` | `false` | `false` |

`Config.json` has no property for the other settings, so its entities get the defaults of the management API. The most important ones are a `MaxSizeInMegabytes` of 1,024, a `MaxMessageSizeInKilobytes` of 256, and no `AutoDeleteOnIdle`.

## Premium tier

`ROUTE127_TIER=Premium` turns on messages of up to 100 MB, as the Premium tier of Azure Service Bus has. In the .NET package, the option is `Tier`. Microsoft's emulator has no such setting.

```shell
docker run --rm --name route127 -p 5672:5672 -p 5300:5300 -m 1g -e ROUTE127_TIER=Premium ghcr.io/thomhurst/route127-azure:latest
```

| | `Standard` | `Premium` |
|---|---|---|
| Largest message of a queue or topic by default | 256 KB | 1,024 KB |
| Highest `MaxMessageSizeInKilobytes` | 1,024 | 102,400 |
| Largest batch | The largest message | The largest message, but at most 1 MB |
| `MaxMessageSizeInKilobytes` in `Config.json` | Ignored, with a warning | Used |
| Tier in the namespace information | `Standard` | `Premium`, with 1 messaging unit |

Only an entity with a higher limit accepts larger messages. Set `MaxMessageSizeInKilobytes` when a client creates it, or in the `Properties` of a queue or topic in `Config.json`:

```json
{
  "Name": "documents",
  "Properties": {
    "MaxMessageSizeInKilobytes": 102400
  }
}
```

- **Size of the entity:** a message above 1 MB counts twice towards the size of a queue. In a topic it counts once, and once more for each subscription that gets it. A queue of 1,024 MB is therefore full after five messages of 100 MB.
- **What stays the same:** partitioned entities and non-exclusive sessions are still refused, although Premium in Azure has both. The state of a session can have at most 1 MB.

[Memory for large messages](#memory-for-large-messages) says how much memory the container needs.

## Memory

All data is in memory, and is lost when the container stops.

**The budget** is 40% of the memory that .NET gives the server, which is 75% of the memory limit of the container. For `docker run -m 512m` that is 153 MB, enough for about 120,000 messages of 1 KB. Without a memory limit, it is 40% of the memory of the machine, or of the virtual machine of Docker. The log shows the budget when the server starts:

```text
Messages can use 153 MB of memory, from 40% of the available memory.
```

`ROUTE127_MEMORY_BUDGET_MB` sets another value, up to the memory that .NET gives the server. That is 384 MB with `-m 512m`. The server needs the rest while clients send and receive, so a larger budget makes it [more likely to run out of memory](performance.md#the-default-memory-budget).

**When the budget is used up,** the server refuses new messages with `com.microsoft:server-busy`. The SDKs report this as busy and try again. The server never drops a message that it has accepted. Sending works again when clients have received or deleted enough to be below 90% of the budget.

**When a queue or topic is full,** it has reached its own `MaxSizeInMegabytes`. It then refuses messages with `amqp:resource-limit-exceeded`, which the SDKs do not try again.

### Memory for large messages

A message above 1 MB uses its own size of the budget, from its first bytes until clients have received or deleted it. All subscriptions of a topic share its body, so more of them need hardly more memory. A few examples with the default budget:

| Memory of the container | Budget | Messages of 100 MB at the same time |
|---|---|---|
| 256 MB | 76 MB | None |
| 512 MB | 153 MB | 1 |
| 1 GB | 307 MB | 3 |

A message that can never fit into the budget is refused with `amqp:link:message-size-exceeded`, and the error names the budget. One that has no room only because of others is refused as busy, so the SDKs try again.

### After a load peak

When most messages are gone and none was sent or delivered for 10 to 20 seconds, the container gives the memory that it no longer needs back to the system.

## TLS

TLS is off by default. The port for it accepts AMQP, AMQP over WebSockets, the management API and `/health`. [Connect with an SDK](connecting.md#tls) says which clients need it, and how they trust the certificate.

The quickest way is a certificate that the server creates when it starts:

```shell
docker run --rm --name route127 -p 5672:5672 -p 5300:5300 -p 5671:5671 -e ROUTE127_TLS_SELF_SIGNED=true ghcr.io/thomhurst/route127-azure:latest
curl -o route127.pem http://localhost:5300/.route127/certificate.pem
```

Each start creates a new certificate, so get it again after a restart. The download is not encrypted, so do it only over a network that you trust. To check the file, compare its SHA-256 fingerprint with the one in the log of the container. It is valid for one year, for `localhost`, `127.0.0.1`, `::1`, `host.docker.internal`, `servicebus-emulator` and the host name of the container. `ROUTE127_TLS_SELF_SIGNED_HOSTS` adds more.

To use your own certificate, mount it and set `ROUTE127_TLS_CERT_PATH`. User 1654 must be able to read the mounted files.

A setting that cannot be used, or that has no effect, stops the server with an error that names the variable:

```text
ROUTE127_TLS_PORT is set, but TLS is off. Set ROUTE127_TLS_CERT_PATH, or set ROUTE127_TLS_SELF_SIGNED to true.
```

An expired certificate gives only a warning.

TLS needs more memory for each connection, so the port accepts fewer of them in a small container: 1,331 with `docker run -m 512m`, and 5,000 from 2 GB on. It closes further connections at once, and logs a warning.

## Log

The container writes one line for each event to standard output:

```text
2026-12-22T18:30:00.123Z Information Route127.Azure.EmulatorServer: Route127.Azure 1.0.0 (commit 0123abc) is listening for AMQP on port 5672 and HTTP on port 5300, with the server garbage collector. Version=1.0.0 Commit=0123abc AmqpPort=5672 HttpPort=5300 GarbageCollector=server
```

`ROUTE127_LOG_LEVEL` sets the lowest level:

| Level | What it adds |
|---|---|
| `Error` | Unexpected failures, with a stack trace |
| `Warning` | The memory budget is used up or has room again, a queue or topic is full (at most once a minute each), a dead-letter reason does not fit in its message (at most once a minute for each queue, topic or subscription), a connection closed because of a protocol error (at most 10 a minute; `Debug` has them all), and settings that are wrong or ignored |
| `Information` | Start and stop, and entities that are created, updated or deleted. Sending and receiving messages adds no lines |
| `Debug` | Connections, sessions, links, refused requests, token checks, management requests, and messages that expired, were dead-lettered or were forwarded |
| `Trace` | Each AMQP frame, sent message, delivery and settlement |

The events of ASP.NET Core below `Warning` appear only with `Debug` and `Trace`. The line `Emulator Service is Successfully Up!` appears at every level, also with `None`.

The server's own events never contain keys, tokens, passwords or message bodies, at any level. Names that clients choose are cut at 256 characters, and control characters in them are escaped.

If the output is blocked, the server continues and drops lines when its queue is full. A `Warning` then says how many, with the time of the first one. Logging scopes are not in the output. A very long line ends in `...(cut)`, which can be inside a quoted value.

### Log files

When `Logging.Type` in `Config.json` includes `File`, as in the default file, the same lines also go to `/home/app/EmulatorLogs/route127.log`. At 10 MB that file becomes `route127.1.log` and a new one starts. At most 5 files are kept. The empty `route127.lock` stops a second container from using the same files. Standard output always has the log, whatever `Logging.Type` says.

To keep the files, mount a named volume at `/home/app/EmulatorLogs`, or a host directory that user 1654 can write to. Use one volume for each container. If the directory cannot be written, for example with `--read-only`, the server logs one `Warning` and continues without the files.

## User, file system and CPU

The container runs as the non-root user 1654. It needs no writable file system or capabilities, so it also works with `--read-only --cap-drop ALL`.

On x64 the image needs a CPU that supports x86-64-v2, which .NET 11 requires. A very old CPU, or a virtual machine that hides newer instructions from its guest, cannot run it.
