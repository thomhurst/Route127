---
title: Metrics
description: The metrics of Route127.Azure, and how to read them from a container.
---

Route127.Azure counts messages, connections, AMQP sessions, links and memory with [.NET metrics](https://learn.microsoft.com/en-us/dotnet/core/diagnostics/metrics). They are always available and cost almost nothing until a tool listens. There is no OpenTelemetry exporter or Prometheus endpoint.

## Instruments

All of them belong to the meter `Route127.Azure`.

| Instrument | Type | Unit | Tags | Counts |
|---|---|---|---|---|
| `route127.messages.received` | Counter | `{message}` | `entity` | Messages that clients sent and the server accepted, also duplicates that it then drops |
| `route127.messages.delivered` | Counter | `{message}` | `entity` | Messages that the server sent to clients, once for each delivery. Peeked messages do not count |
| `route127.messages.settled` | Counter | `{message}` | `entity`, `outcome` | Messages that clients settled |
| `route127.messages.expired` | Counter | `{message}` | `entity` | Messages whose time-to-live ended, also when they are dead-lettered |
| `route127.messages.rejected` | Counter | `{message}` | `entity`, `reason` | Messages that clients sent and the server refused |
| `route127.connections.active` | Gauge | `{connection}` | | AMQP connections, also over WebSockets |
| `route127.amqp_sessions.active` | Gauge | `{session}` | | Open AMQP sessions, which carry the links. They are not the [sessions of messages](https://learn.microsoft.com/en-us/azure/service-bus-messaging/message-sessions) |
| `route127.links.active` | Gauge | `{link}` | `role` | Open AMQP links, also those that the SDKs open to `$cbs` and `$management` |
| `route127.entity.messages` | Gauge | `{message}` | `entity`, `state` | Messages that an entity holds |
| `route127.memory.used` | Gauge | `By` | | Memory that is held for clients |
| `route127.memory.limit` | Gauge | `By` | | The most memory that can be held for clients |

## Tags

| Tag | Values |
|---|---|
| `entity` | The path of a queue, topic or subscription, for example `orders` or `events/Subscriptions/audit` |
| `outcome` | `complete`, `abandon`, `defer`, `deadletter` or `release` |
| `reason` | `server_busy` (no memory left), `entity_full`, `message_too_large`, `not_supported` or `other` |
| `role` | What the client does on the link: `sender` or `receiver` |
| `state` | `active`, `scheduled`, `deferred` or `deadletter` |

- **Dead-letter queues** use the name of their entity, so a message that is received from one counts as delivered for that entity.
- **`active` includes locked messages** and those that wait to be forwarded. A deferred message is active while a client has it locked.
- **`deadletter` includes the transfer dead-letter queue**, which has the messages that could not be forwarded.
- **Forwarding a message** counts neither as delivered by the source nor as received by the destination, because no client takes part.
- **In a transaction**, a message counts when it is sent or settled, also when the transaction is rolled back later. A message that is sent via another entity counts for its destination.
- **A topic** only holds scheduled messages, and those in its transfer dead-letter queue. Its subscriptions hold the others.
- **Only the first 1,000 entities have a name of their own**, until the server stops. All others share the name `$other`, which no entity can have.
- **Several servers in one process** each have their own meter. Its tag `route127.broker.id` tells them apart.

## Read them from a container

[`dotnet-counters`](https://learn.microsoft.com/en-us/dotnet/core/diagnostics/dotnet-counters) shows the metrics. The Route127.Azure image has no shell, so run the tool in a second container that shares `/tmp`, where the server has its diagnostic socket. This also works with a read-only file system.

Build an image with the tool once:

```shell
docker build -t counters - <<'EOF'
FROM mcr.microsoft.com/dotnet/sdk:10.0
RUN dotnet tool install --tool-path /tools dotnet-counters
ENTRYPOINT ["/tools/dotnet-counters"]
EOF
```

Start the server with a volume for `/tmp`, and find the name of the socket:

```shell
docker volume create route127-diagnostics
docker run -d --name route127 --read-only --cap-drop ALL \
  -v route127-diagnostics:/tmp -p 5672:5672 -p 5300:5300 ghcr.io/thomhurst/route127-azure:latest
docker run --rm -v route127-diagnostics:/tmp --entrypoint ls counters /tmp
```

Then read the metrics, with that name in place of `dotnet-diagnostic-1-<number>-socket`. User 1654 owns the socket:

```shell
docker run --rm -it --user 1654 -e HOME=/tmp/home -v route127-diagnostics:/tmp counters monitor \
  --diagnostic-port "/tmp/dotnet-diagnostic-1-<number>-socket,connect" --counters Route127.Azure
```

To write them to a file instead, use `collect` with `--format csv -o /tmp/counters.csv` and, for example, `--duration 00:00:30`.
