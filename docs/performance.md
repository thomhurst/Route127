# Performance

The performance budgets of the Docker image, the measurements behind them, and the reasons for its runtime settings. [The benchmark guide](https://github.com/thomhurst/Route127/blob/main/bench/README.md#budgets) explains how to repeat the measurements.

## Budgets

A budget is the worst of 5 rounds with a margin of at least 10%, rounded. The compressed image and idle memory use the limits of the CI check instead. Messages are 1 KB, and the server has 4 CPUs and 512 MB unless the table says otherwise.

| Item | Client | Measured, amd64 | Measured, arm64 | Budget, amd64 | Budget, arm64 |
|---|---|---:|---:|---:|---:|
| Compressed image, MB | | 14.6 | 13.6 | 14.9 or less | 13.9 or less |
| Process start to ready, p50, ms | | 26.9 (21.6 to 30.3) | 21.3 (20.6 to 23.1) | 34 or less | 26 or less |
| `docker run` to ready, p50, ms | | 171 (130 to 185) | 142 (131 to 151) | 210 or less | 170 or less |
| Memory when idle, MB | | 25.2 (25.2 to 25.3) | 26.9 (26.8 to 26.9) | 27.8 or less | 29.5 or less |
| Memory holding 100,000 messages, MB | .NET SDK | 140.6 (140.3 to 141.0) | 142.4 (142.4 to 143.9) | 160 or less | 160 or less |
| Memory 30 seconds after they are settled, MB | .NET SDK | 20.4 | 22.1 (22.0 to 22.2) | 25 or less | 25 or less |
| Latency at 500 messages/s, p50, ms | Raw | 0.24 (0.23 to 0.25) | 0.32 (0.31 to 0.34) | 0.28 or less | 0.38 or less |
| Latency at 500 messages/s, p99, ms | Raw | 0.41 (0.33 to 0.95) | 0.52 (0.51 to 0.54) | 1.1 or less | 0.6 or less |
| Peek-lock and complete, 8 clients, thousand messages/s | Raw | 100.7 (96.1 to 135.8) | 72.1 (69.0 to 72.9) | 86 or more | 62 or more |
| The same, with 1 CPU for the server | Raw | 94.0 (85.8 to 129.1) | 73.2 (71.7 to 75.8) | 77 or more | 64 or more |
| Send in batches, 8 clients, thousand messages/s | .NET SDK | 70.5 (67.6 to 101.6) | 39.2 (35.9 to 40.3) | 60 or more | 32 or more |
| Allocated for each message, bytes | Raw | | 1,190 | The payload plus 200 | The payload plus 200 |

The memory after the messages are settled is from [a later run with 3 rounds](#memory-after-a-load-peak), because the server did not give memory back before.

"Ready" is the first `200` from `/health`, not the first AMQP `open`. The allocation was measured once, on the normal .NET runtime and an arm64 laptop, because Native AOT has no allocation profile. 97% of it is byte arrays, nearly all of them the stored copy of the message.

The image and idle memory were measured again when [TLS](#the-cost-of-tls) was added, in 3 rounds. The memory after the messages are settled was not. On an arm64 laptop, TLS that is off added about 2.4 MB to it (2 rounds), so less of the margin is left than the table shows.

The budgets for speed and start time apply to these GitHub-hosted runners. Do not compare them with a run on another machine.

### Goals that are not met

These come from the first targets of the project, which were estimates. They stay as goals.

| Goal | amd64 | arm64 | Notes |
|---|---|---|---|
| 200,000 messages/s or more, peek-lock and complete, raw client | **Not met:** 101,000 | **Not met:** 72,000 | The client uses more CPU time than the server on the same 4 CPUs. What the server reaches with a client on another machine was not measured |
| 100,000 messages/s or more, sent in batches by the .NET SDK | **Not met:** 70,000 | **Not met:** 39,000 | The client uses about 2.2 CPUs, and the server 1.1 to 1.3 |
| p50 latency of 0.3 ms or less at a low rate | Met: 0.24 ms | **Not met:** 0.32 ms | Raw client. With the .NET SDK it is 0.28 and 0.44 ms |

The other first targets are met on both architectures: an image of 20 MB, a start in 50 ms, `docker run` in 250 ms, 35 MB when idle, 170 MB with 100,000 messages, 60 MB 30 seconds after they are settled, a p99 of 2 ms at a low rate, and allocations of the payload plus 200 bytes. The budgets above replace them.

### What protects the budgets

| Check | Protects | When |
|---|---|---|
| [Stored sizes and idle memory](https://github.com/thomhurst/Route127/blob/main/bench/README.md#stored-values) ([#161](https://github.com/thomhurst/Route127/issues/161)) | The image, the binary and idle memory | Every pull request |
| [Allocation check](https://github.com/thomhurst/Route127/blob/main/bench/README.md#allocations) ([#158](https://github.com/thomhurst/Route127/issues/158)) | The allocations of the codec and the broker, without the connection | Every pull request |
| [Comparison with the base](https://github.com/thomhurst/Route127/blob/main/bench/README.md#pull-requests) ([#162](https://github.com/thomhurst/Route127/issues/162)) | Throughput and latency: a pull request fails when it is clearly more than 10% slower | Pull requests that change the server, or have the label `performance` |
| [Nightly run](https://github.com/thomhurst/Route127/blob/main/bench/README.md#every-night) ([#162](https://github.com/thomhurst/Route127/issues/162)) | No value fails it. It runs all tools and keeps the results, so that a trend can be found | Every night |
| [Soak run](https://github.com/thomhurst/Route127/blob/main/bench/README.md#mixed-soak-run) ([#249](https://github.com/thomhurst/Route127/issues/249)) | Memory that grows over an hour, and messages or connections that are lost or left | Started by hand |

No check compares start time, or memory with messages, with its budget.

Measure the budgets again before each release, and after a change that moves one of these values by more than 10%.

## Known weak points

- **Latency rises early.** At 30% of the peak, p99 is 3 to 5 ms. At 60%, the .NET SDK client has a p99 of about 1 second, and at 90% a queue builds up with both clients. The server and the client together use 3 to 4 of the 4 CPUs in these runs, so this can be the machine and not the server.
- **More CPUs give little more throughput on one queue.** Peek-lock and complete reaches 94,000 messages/s on amd64 with 1 CPU for the server, and 101,000 with 4. On arm64 it is 73,000 and 72,000. The shared machine has a part in this too, because the client needs about 2 CPUs.
- **The sockets use much of the CPU time.** In a CPU profile of peek-lock and complete, sending on the sockets is 15% to 19% of the server's samples, and receiving is 14% to 16%. Another 17% to 19% were idle thread pool threads, most of them spinning. They [no longer spin](#thread-pool-and-sockets), and the profile was not repeated.

[#41](https://github.com/thomhurst/Route127/issues/41) works on the largest costs.

## Many clients on one queue

64 clients on one queue are faster than 8. Until [#245](https://github.com/thomhurst/Route127/issues/245) the measurements showed the opposite, because the load tool was the limit and not the server. For each measured message, the tool read the count of a `ConcurrentDictionary`, which takes all the locks of the dictionary. It has more locks the more messages are under way, so 64 clients suffered most. The tool now keeps a counter of its own.

The old and the new tool measured the same server image in turns, on one machine for each row, in [one workflow run](https://github.com/thomhurst/Route127/actions/runs/51291803241). Messages are 1 KB, and the values are the median of 5 rounds in thousand messages/s, with the lowest and highest round in brackets:

| Machine | Client | Operation | 8 clients, old tool | 8 clients | 64 clients, old tool | 64 clients | 64 clients on 64 queues |
|---|---|---|---:|---:|---:|---:|---:|
| amd64 | Raw | Send | 185.8 (181.3 to 209.5) | 202.3 (195.7 to 226.0) | 71.3 (67.9 to 73.9) | 239.4 (233.1 to 259.8) | 249.8 (246.0 to 277.6) |
| amd64 | Raw | Receive and delete | 108.3 (107.7 to 108.5) | 112.5 (111.7 to 113.9) | 50.5 (49.1 to 56.0) | 126.8 (123.8 to 127.2) | 130.8 (130.4 to 132.3) |
| amd64 | Raw | Peek-lock and complete | 97.0 (94.6 to 99.6) | 109.9 (107.5 to 115.7) | 90.3 (89.1 to 92.2) | 127.7 (123.9 to 130.4) | 134.6 (132.6 to 137.6) |
| amd64 | .NET SDK | Peek-lock and complete | 34.6 (32.1 to 36.4) | 36.4 (29.3 to 36.8) | 30.7 (28.1 to 31.1) | 36.9 (34.0 to 38.4) | 35.9 (30.2 to 38.2) |
| arm64 | Raw | Send | 185.8 (183.7 to 189.4) | 201.0 (199.9 to 205.1) | 33.2 (30.3 to 35.7) | 269.5 (267.2 to 271.5) | 291.8 (282.0 to 296.3) |
| arm64 | Raw | Receive and delete | 108.3 (105.9 to 110.0) | 115.5 (110.2 to 117.6) | 45.6 (35.3 to 52.5) | 149.9 (148.0 to 150.5) | 158.4 (152.9 to 159.8) |
| arm64 | Raw | Peek-lock and complete | 67.8 (66.1 to 68.5) | 78.6 (78.3 to 80.1) | 27.5 (25.5 to 30.8) | 107.4 (106.0 to 111.0) | 109.6 (109.0 to 110.1) |
| arm64 | .NET SDK | Peek-lock and complete | 10.6 (10.5 to 11.1) | 11.3 (10.8 to 11.7) | 10.5 (10.0 to 10.9) | 12.0 (11.9 to 12.4) | 13.0 (12.8 to 13.6) |

With the raw client, one shared queue is 2% to 8% slower than a queue for each client. Do not compare rows, because they come from different machines.

The budgets and all other throughput and latency results on this page were measured with the old tool. They are too low, most of all with 64 clients and small messages. [#41](https://github.com/thomhurst/Route127/issues/41) measures them again.

## Thread pool and sockets

**Decision:** idle thread pool threads of the server do not spin. `Route127.Azure.Server` sets `ThreadPoolSpinCount` to 0. The sockets keep the defaults of Kestrel. The NuGet package changes neither, because the thread pool belongs to the application that embeds it.

By default, a thread pool thread without work [spins for about 35 microseconds](https://github.com/dotnet/runtime/blob/v11.0.1/src/libraries/System.Private.CoreLib/src/System/Threading/LowLevelLifoSemaphore.cs) before it sleeps. With 1 CPU it never spins, so the setting changes nothing there. `DOTNET_ThreadPool_UnfairSemaphoreSpinLimit` overrides it for one container. The value is hexadecimal, and the default of .NET is `400`.

Each setting was compared with the defaults in [one workflow run](https://github.com/thomhurst/Route127/actions/runs/51293104603), before the change of the load tool for [many clients](#many-clients-on-one-queue). All settings took turns on the same machine, in 8 rounds of 10 seconds, with the raw client and messages of 1 KB. Each cell is the median change from the default in the same round. It is **bold** when all 8 rounds changed in the same direction. Compare only within a column, because the columns come from different machines.

### No spinning

With 4 CPUs for the server:

| Load | Metric | amd64 | arm64 |
|---|---|---:|---:|
| Send, 8 clients | Throughput | **+3%** | **+5%** |
| | CPU time of the server | **-7%** | **-5%** |
| Peek-lock and complete, 8 clients | Throughput | -1% | -2% |
| | CPU time of the server | **-21%** | **-23%** |
| Peek-lock and complete, 5,000 messages/s | p50 | **-13%** | **-10%** |
| | p99 | **-32%** | +2% |
| | CPU time of the server | **-40%** | **-32%** |
| Peek-lock and complete, 500 messages/s, 1 client | p50 | **-37%** | **+4%** |
| | p99 | +12% | **-7%** |
| | CPU time of the server | **-65%** | **-40%** |

The cost is a p50 that is 4% higher at 500 messages/s on arm64, about 0.01 ms, which is within the [budget](#budgets). The p99 of +12% on amd64 is noise: the rounds were between -48% and +112%.

A limit of 128 instead of 0 uses 8% to 38% more CPU time for peek-lock and complete, and about the same when sending. Its p50 at 500 messages/s is 31% higher on amd64 and 3% lower on arm64, and at 5,000 messages/s it is 4% lower on amd64. Throughput shows no clear difference.

With 1 CPU, throughput changed by -1% to -2%. On arm64, peek-lock and complete was lower in all 8 rounds. The setting has no effect there, so this is noise: `IOQueueCount=1`, which is the default with 1 CPU, also changed by 0% to -2%.

### Rejected settings

| Setting | What it does | Why it was rejected |
|---|---|---|
| Spin limit of 128 | Shorter spinning | Uses more CPU time than no spinning, for a p50 that is at most 4% lower |
| `IOQueueCount=0` | Socket work goes straight to the thread pool | With 1 CPU, sending is **8%** slower on arm64, and peek-lock and complete **6%** slower on amd64. With 4 CPUs the gain is 2% to 3% |
| `IOQueueCount=1` | One queue for the work of all sockets. The default is one for each CPU, up to 16 | With 4 CPUs, throughput is 2% to 3% lower |
| `UnsafePreferInlineScheduling` | The socket thread runs our code | With 1 CPU, sending is **7%** to **10%** slower. With 4 CPUs on arm64, p50 is **11%** higher. It is also unsafe: a link can wake the read loop while its caller holds a lock, and the read loop would then run inside that lock |
| The same, with `DOTNET_SYSTEM_NET_SOCKETS_INLINE_COMPLETIONS=1` | The event loop of the sockets runs our code | With 1 CPU, throughput is **24%** to **40%** lower |
| `WaitForDataBeforeAllocatingBuffer=false` | No empty receive before each real one | No clear difference in throughput or latency, and each idle connection would keep a buffer |
| One wake-up of the writer for each received buffer | Fewer and larger writes, without a timer | No clear difference in throughput. It saved **3%** of the CPU time in one of the 8 throughput results, which does not justify the extra state |

The options of the sockets are those of [`SocketTransportOptions`](https://github.com/dotnet/aspnetcore/blob/v11.0.1/src/Servers/Kestrel/Transport.Sockets/src/SocketTransportOptions.cs).

## The cost of TLS

[TLS](https://github.com/thomhurst/Route127/blob/main/README.md#tls) is off by default, but its code is in the executable, and .NET on Linux adds an HTTP client that can download certificates. The median of 3 rounds in [one workflow run](https://github.com/thomhurst/Route127/actions/runs/51254287188), with the lowest and highest round in brackets:

| Metric | Machine | Before TLS was added | TLS off | TLS on, with a generated certificate |
|---|---|---:|---:|---:|
| Binary, MB | amd64 | 12.3 | 15.7 | 15.7 |
| | arm64 | 12.5 | 16.1 | 16.1 |
| Compressed image, MB | amd64 | 12.9 | 14.6 | 14.6 |
| | arm64 | 12.0 | 13.6 | 13.6 |
| Process start to ready, p50, ms | amd64 | 31.2 (29.4 to 32.3) | 32.1 (31.5 to 32.2) | 50.9 (48.5 to 51.7) |
| | arm64 | 22.2 (21.2 to 23.2) | 21.9 (20.2 to 22.5) | 31.6 (30.6 to 31.6) |
| Memory when idle, MB | amd64 | 21.8 (21.8 to 21.8) | 25.2 (25.2 to 25.3) | 32.3 (32.1 to 32.4) |
| | arm64 | 23.5 (23.4 to 23.5) | 26.9 (26.8 to 26.9) | 32.4 (32.4 to 32.5) |

### Throughput and latency with TLS

The same image with TCP and with TLS, in turns on the same machine: commit f47baab in [one workflow run](https://github.com/thomhurst/Route127/actions/runs/51335998731). Each value is the median of 5 rounds, with the lowest and highest round in brackets. Messages are 1 KB, and the server has 4 CPUs and 512 MB, unless the table says otherwise.

| Thousand messages/s | Client | Machine | TCP | TLS | Change |
|---|---|---|---:|---:|---:|
| Send, 8 clients | Raw | amd64 | 242.8 (186.8 to 244.3) | 173.9 (170.8 to 175.8) | -28% |
| | | arm64 | 114.1 (107.0 to 125.4) | 79.4 (70.8 to 84.3) | -30% |
| Receive and delete, 8 clients | Raw | amd64 | 242.0 (237.6 to 246.2) | 173.7 (171.9 to 176.6) | -28% |
| | | arm64 | 117.9 (111.5 to 125.1) | 79.9 (74.4 to 83.4) | -32% |
| Peek-lock and complete, 8 clients | Raw | amd64 | 178.4 (173.3 to 182.2) | 133.5 (129.7 to 134.6) | -25% |
| | | arm64 | 81.9 (74.9 to 86.0) | 52.3 (50.5 to 57.7) | -36% |
| The same, with messages of 64 KB | Raw | amd64 | 21.7 (21.4 to 21.9) | 12.2 (10.4 to 12.4) | -44% |
| | | arm64 | 16.5 (14.9 to 17.4) | 7.0 (6.7 to 7.8) | -58% |
| Peek-lock and complete, 8 clients | .NET SDK | amd64 | 39.6 (38.6 to 39.9) | 31.9 (31.2 to 32.7) | -19% |
| | | arm64 | 11.4 (10.2 to 12.1) | 8.2 (7.3 to 8.3) | -28% |
| Send, 8 clients, 1 CPU for the server | Raw | amd64 | 195.0 (180.4 to 201.9) | 144.4 (141.7 to 145.8) | -26% |
| | | arm64 | 206.0 (201.3 to 215.5) | 144.5 (142.2 to 146.2) | -30% |
| Peek-lock and complete, 8 clients, 1 CPU for the server | Raw | amd64 | 136.0 (133.3 to 138.0) | 101.9 (101.0 to 104.8) | -25% |
| | | arm64 | 143.4 (141.4 to 148.7) | 104.8 (103.5 to 105.6) | -27% |

| Latency of peek-lock and complete, ms | Percentile | Machine | TCP | TLS |
|---|---|---|---:|---:|
| 1 raw client, 500 messages/s | p50 | amd64 | 0.18 (0.18 to 0.20) | 0.22 (0.22 to 0.24) |
| | | arm64 | 0.15 (0.15 to 0.15) | 0.21 (0.20 to 0.21) |
| | p99 | amd64 | 0.51 (0.44 to 0.56) | 0.66 (0.62 to 0.70) |
| | | arm64 | 0.24 (0.24 to 0.25) | 0.29 (0.28 to 0.30) |
| 8 raw clients, 5,000 messages/s | p50 | amd64 | 0.14 (0.13 to 0.14) | 0.16 (0.16 to 0.17) |
| | | arm64 | 0.35 (0.32 to 0.37) | 0.72 (0.66 to 0.77) |
| | p99 | amd64 | 0.49 (0.35 to 0.59) | 1.05 (0.83 to 1.40) |
| | | arm64 | 2.29 (2.00 to 2.59) | 2.98 (2.78 to 3.24) |

The clients run on the same machine and encrypt too, so part of the difference is their work. With 1 CPU the server is the limit, because it used at least 97% of that CPU in every round.

Compare only TCP with TLS in one row. The rows with 1 CPU or 500 messages/s ran on other machines than the rest, and on arm64 on another processor model. That is why arm64 looks faster with 1 CPU than with 4.

### Memory of idle TLS connections

Resident memory in MB, from the same run, with 5 rounds and one link for each connection:

| Connections | Machine | TCP | TLS |
|---|---|---:|---:|
| None | amd64 | 26.2 (26.0 to 26.2) | 33.0 (32.9 to 33.1) |
| | arm64 | 27.4 (27.3 to 27.5) | 32.9 (32.9 to 33.6) |
| 1,000 | amd64 | 44.2 (44.0 to 44.3) | 108.8 (108.5 to 109.8) |
| | arm64 | 45.2 (45.1 to 46.0) | 119.3 (119.1 to 119.5) |
| 5,000 | amd64 | 121.2 (121.0 to 121.4) | 408.7 (407.9 to 409.8) |
| | arm64 | 124.9 (124.9 to 126.3) | 462.9 (461.6 to 463.0) |

An idle connection needs about 18 to 20 KB over TCP. Over TLS it needs about 75 KB on amd64 and 86 KB on arm64.

A listener accepts at most 5,000 connections. That many fit in the 512 MB of the container (536.9 MB in the units of the table), but not together with a full message budget. [#298](https://github.com/thomhurst/Route127/issues/298) covers that.

## Measurements

All numbers in this section are from [one workflow run](https://github.com/thomhurst/Route127/actions/runs/51236088086) on 23 December 2026. The server was that of [commit 5287d6c](https://github.com/thomhurst/Route127/commit/5287d6c), so features that were added later, such as [giving memory back after a load peak](#memory-after-a-load-peak), are not in these numbers. GitHub keeps its raw JSON files and CPU profiles for 90 days.

### Method

- **Rounds:** 5 on each architecture. Each round measures everything once, on a machine of its own. Each cell is the median, with the lowest and highest round in brackets. No run failed.
- **Machines:** GitHub-hosted runners with 4 CPUs, Linux 7.0 and Docker 28.0.4. All arm64 machines had the same CPU model (Arm part 0xd49). The amd64 machines had an Intel Xeon Platinum 8573C (2), an AMD EPYC 9V74 (2) and an Intel Xeon 6975P-C (1), which explains most of the wide amd64 ranges.
- **Server:** the Docker image, limited to 512 MB, with 4 CPUs unless a table says 1. The client runs in another container on the same machine, so both share the 4 CPUs.
- **Throughput:** 10 seconds after a warm-up of 3 seconds, with 16 operations in flight for each client. With 64 clients, batches and messages of 64 KB or more use 2 instead, to stay within the memory of the server.
- **Latency:** `peek-lock-complete` with 1 KB messages at a fixed rate, measured from the time that each message should have been sent. The peak is that of the same client in the same round, with 8 clients.
- **Memory:** the resident memory of the server process. MB is 1,000,000 bytes.
- **CPU columns:** the median number of CPUs that the server and the client used. In the throughput tables they belong to peek-lock and complete. In the latency table, the client includes up to 1 CPU of waiting for the next send.

:::caution

With 4 CPUs, no throughput run is limited by the CPUs of the server alone. In particular, the .NET SDK client often uses more CPU time than the server, so those numbers mostly measure the client. The runs with 1 CPU for the server show the limit of the server.

:::

### Footprint

| Metric | amd64 | arm64 |
|---|---:|---:|
| Compressed image, MB | 12.9 | 11.9 |
| Uncompressed image, MB | 29.3 | 28.3 |
| Binary, MB | 12.2 | 12.4 |
| Process start to ready, p50, ms | 26.9 (21.6 to 30.3) | 21.3 (20.6 to 23.1) |
| Process start to ready, p95, ms | 38.5 (32.9 to 46.3) | 32.2 (30.8 to 38.1) |
| `docker run` to ready, p50, ms | 171 (130 to 185) | 142 (131 to 151) |
| `docker run` to ready, p95, ms | 211 (179 to 391) | 172 (153 to 289) |
| Memory when idle, MB | 21.7 | 23.5 (23.4 to 23.5) |
| Memory with 1,000 idle connections, MB | 38.3 (38.1 to 38.4) | 40.7 (39.8 to 40.7) |
| Memory holding 100,000 messages of 1 KB, MB | 140.6 (140.3 to 141.0) | 142.4 (142.4 to 143.9) |
| Memory 30 seconds after they are settled, MB | 141.4 (141.2 to 141.7) | 143.4 (143.4 to 144.9) |

### Throughput

In thousand messages/s.

#### With 1 CPU for the server

Raw client, 8 clients, 1 KB. The server used all of its CPU.

| Operation | amd64 | arm64 |
|---|---:|---:|
| Send | 141.9 (126.7 to 199.4) | 128.2 (124.7 to 129.4) |
| Receive and delete | 148.8 (127.5 to 217.2) | 129.1 (126.2 to 131.5) |
| Peek-lock and complete | 94.0 (85.8 to 129.1) | 73.2 (71.7 to 75.8) |

#### Throughput on amd64

Raw client:

| Size | Clients | Send | Receive and delete | Peek-lock and complete | CPUs, server and client |
|---|---:|---:|---:|---:|---:|
| 256 B | 1 | 84.3 (78.7 to 111.1) | 86.2 (79.3 to 110.9) | 40.7 (38.5 to 51.8) | 1.3 and 1.5 |
| 256 B | 8 | 171.6 (159.8 to 244.1) | 175.7 (161.8 to 249.4) | 108.4 (102.3 to 146.9) | 1.5 and 2.1 |
| 256 B | 64 | 67.4 (53.2 to 81.3) | 69.9 (53.6 to 93.5) | 62.8 (45.0 to 71.3) | 1.2 and 2.1 |
| 1 KB | 1 | 79.1 (74.5 to 101.9) | 81.9 (75.4 to 101.3) | 40.2 (37.0 to 49.6) | 1.4 and 1.5 |
| 1 KB | 8 | 158.3 (151.8 to 226.2) | 159.9 (153.0 to 229.2) | 100.7 (96.1 to 135.8) | 1.5 and 2.0 |
| 1 KB | 64 | 70.8 (51.1 to 76.9) | 66.2 (49.5 to 72.0) | 62.7 (48.5 to 74.8) | 1.2 and 2.2 |
| 64 KB | 1 | 9.82 (8.44 to 13.01) | 9.71 (8.19 to 12.87) | 7.83 (7.62 to 10.75) | 1.9 and 1.1 |
| 64 KB | 8 | 18.02 (17.34 to 22.97) | 18.53 (17.07 to 22.48) | 16.71 (16.44 to 21.56) | 2.2 and 1.5 |
| 64 KB | 64 | 16.53 (15.65 to 20.10) | 16.44 (15.79 to 19.75) | 14.82 (13.88 to 18.49) | 2.1 and 1.6 |
| 200 KB | 1 | 3.09 (2.76 to 3.82) | 3.08 (2.77 to 3.80) | 2.92 (2.67 to 3.59) | 1.7 and 1.1 |
| 200 KB | 8 | 5.80 (5.59 to 6.44) | 5.87 (5.27 to 6.36) | 5.58 (4.63 to 6.12) | 2.1 and 1.4 |
| 200 KB | 64 | 5.16 (4.69 to 5.87) | 5.19 (4.46 to 5.89) | 4.87 (4.34 to 5.42) | 2.0 and 1.4 |

.NET SDK client:

| Size | Clients | Send | Send in batches | Receive and delete | Peek-lock and complete | CPUs, server and client |
|---|---:|---:|---:|---:|---:|---:|
| 256 B | 1 | 21.9 (20.4 to 34.1) | 33.0 (29.9 to 51.4) | 21.0 (19.9 to 34.1) | 13.2 (12.1 to 21.6) | 1.3 and 1.7 |
| 256 B | 8 | 44.6 (40.7 to 58.1) | 74.0 (68.0 to 104.2) | 45.1 (41.3 to 58.6) | 25.0 (21.8 to 37.9) | 1.3 and 2.3 |
| 256 B | 64 | 43.6 (40.0 to 61.7) | 75.2 (72.2 to 100.9) | 44.8 (36.5 to 63.6) | 24.1 (23.3 to 33.4) | 1.2 and 2.5 |
| 1 KB | 1 | 21.2 (19.9 to 32.1) | 31.3 (27.8 to 48.6) | 20.8 (19.9 to 32.6) | 13.2 (12.1 to 21.3) | 1.3 and 1.7 |
| 1 KB | 8 | 42.6 (39.8 to 58.0) | 70.5 (67.6 to 101.6) | 42.8 (40.9 to 57.3) | 24.9 (22.8 to 35.7) | 1.3 and 2.3 |
| 1 KB | 64 | 42.7 (38.2 to 48.6) | 67.2 (64.7 to 92.5) | 44.0 (40.9 to 62.0) | 23.2 (22.3 to 34.2) | 1.2 and 2.5 |
| 64 KB | 1 | 8.13 (7.23 to 11.05) | 7.45 (7.11 to 9.86) | 7.84 (6.96 to 11.09) | 6.17 (5.92 to 8.60) | 1.5 and 1.5 |
| 64 KB | 8 | 11.88 (11.51 to 14.01) | 10.49 (10.20 to 12.14) | 12.10 (10.25 to 14.56) | 9.20 (8.38 to 10.93) | 1.5 and 1.9 |
| 64 KB | 64 | 11.53 (11.04 to 12.90) | 10.36 (10.10 to 11.76) | 10.89 (10.80 to 13.23) | 8.59 (7.80 to 10.72) | 1.6 and 2.0 |
| 200 KB | 1 | 2.46 (2.32 to 2.81) | 2.46 (2.29 to 2.87) | 2.41 (2.34 to 2.84) | 2.18 (2.07 to 2.55) | 1.3 and 1.6 |
| 200 KB | 8 | 3.35 (3.07 to 3.70) | 3.36 (3.05 to 3.75) | 3.43 (3.07 to 3.62) | 3.31 (3.08 to 3.73) | 1.4 and 1.9 |
| 200 KB | 64 | 3.27 (2.98 to 3.61) | 3.26 (2.93 to 3.51) | 3.26 (3.09 to 3.62) | 3.22 (3.04 to 3.58) | 1.5 and 1.9 |

#### Throughput on arm64

Raw client:

| Size | Clients | Send | Receive and delete | Peek-lock and complete | CPUs, server and client |
|---|---:|---:|---:|---:|---:|
| 256 B | 1 | 60.9 (59.9 to 63.7) | 60.4 (58.8 to 63.9) | 30.0 (28.3 to 31.7) | 1.2 and 1.4 |
| 256 B | 8 | 126.4 (121.8 to 136.4) | 130.5 (126.7 to 139.1) | 75.7 (74.6 to 80.1) | 1.3 and 2.2 |
| 256 B | 64 | 22.2 (20.5 to 27.0) | 39.3 (25.2 to 52.6) | 26.0 (25.7 to 28.5) | 1.0 and 1.8 |
| 1 KB | 1 | 56.2 (54.6 to 58.0) | 55.5 (54.3 to 58.3) | 28.6 (27.6 to 29.7) | 1.2 and 1.4 |
| 1 KB | 8 | 117.8 (113.1 to 118.9) | 119.4 (90.8 to 122.2) | 72.1 (69.0 to 72.9) | 1.3 and 2.2 |
| 1 KB | 64 | 22.5 (22.2 to 23.7) | 51.7 (50.0 to 52.8) | 28.9 (25.5 to 29.1) | 1.0 and 1.8 |
| 64 KB | 1 | 7.77 (7.45 to 8.14) | 7.75 (7.41 to 7.97) | 6.76 (6.74 to 7.22) | 1.6 and 1.2 |
| 64 KB | 8 | 19.42 (18.10 to 19.62) | 18.57 (17.88 to 19.34) | 17.95 (17.16 to 18.18) | 2.1 and 1.6 |
| 64 KB | 64 | 16.15 (15.72 to 16.68) | 16.22 (15.97 to 16.31) | 13.83 (13.22 to 14.29) | 1.9 and 1.8 |
| 200 KB | 1 | 2.75 (2.67 to 2.82) | 2.77 (2.64 to 2.78) | 2.64 (2.52 to 2.71) | 1.5 and 1.1 |
| 200 KB | 8 | 6.30 (5.89 to 6.40) | 6.16 (5.87 to 6.33) | 6.05 (5.71 to 6.23) | 2.1 and 1.3 |
| 200 KB | 64 | 5.71 (5.44 to 5.85) | 5.70 (5.56 to 5.88) | 5.31 (5.09 to 5.50) | 2.0 and 1.4 |

.NET SDK client:

| Size | Clients | Send | Send in batches | Receive and delete | Peek-lock and complete | CPUs, server and client |
|---|---:|---:|---:|---:|---:|---:|
| 256 B | 1 | 13.5 (13.4 to 14.4) | 19.5 (19.0 to 21.4) | 12.8 (12.5 to 13.9) | 7.7 (7.2 to 8.3) | 1.2 and 1.6 |
| 256 B | 8 | 23.2 (22.2 to 25.2) | 37.8 (36.6 to 41.3) | 22.2 (20.4 to 24.1) | 13.0 (12.3 to 13.7) | 1.1 and 2.2 |
| 256 B | 64 | 25.7 (19.2 to 28.0) | 51.4 (48.2 to 54.4) | 21.7 (18.9 to 28.2) | 12.1 (11.4 to 12.8) | 1.0 and 2.4 |
| 1 KB | 1 | 12.8 (12.7 to 14.3) | 18.6 (18.2 to 19.0) | 12.8 (12.2 to 13.6) | 7.5 (7.1 to 7.8) | 1.2 and 1.6 |
| 1 KB | 8 | 22.6 (21.8 to 23.5) | 39.2 (35.9 to 40.3) | 21.7 (20.4 to 22.4) | 12.3 (11.8 to 13.0) | 1.1 and 2.2 |
| 1 KB | 64 | 25.2 (24.2 to 27.1) | 47.5 (44.9 to 48.7) | 24.6 (19.6 to 25.7) | 11.7 (11.5 to 12.4) | 1.0 and 2.4 |
| 64 KB | 1 | 6.03 (5.82 to 6.28) | 6.36 (5.94 to 6.51) | 5.97 (5.73 to 6.11) | 4.53 (4.25 to 4.72) | 1.3 and 1.5 |
| 64 KB | 8 | 10.14 (9.63 to 10.83) | 10.17 (9.42 to 10.74) | 10.02 (9.64 to 11.17) | 7.53 (7.04 to 7.78) | 1.4 and 2.0 |
| 64 KB | 64 | 11.29 (11.21 to 11.54) | 10.42 (9.93 to 11.39) | 10.89 (10.47 to 11.50) | 7.35 (7.12 to 7.68) | 1.4 and 2.2 |
| 200 KB | 1 | 2.23 (2.08 to 2.32) | 2.23 (2.12 to 2.27) | 2.19 (2.12 to 2.28) | 1.88 (1.84 to 1.93) | 1.2 and 1.6 |
| 200 KB | 8 | 3.31 (3.05 to 3.38) | 3.27 (3.21 to 3.41) | 3.33 (3.12 to 3.37) | 2.97 (2.84 to 3.11) | 1.3 and 1.9 |
| 200 KB | 64 | 3.13 (3.07 to 3.33) | 3.17 (3.06 to 3.24) | 3.16 (2.98 to 3.37) | 2.99 (2.81 to 3.07) | 1.4 and 2.0 |

### Latency

| Architecture | Client | Load | Thousand messages/s | p50, ms | p99, ms | p99.9, ms | CPUs, server and client |
|---|---|---|---:|---:|---:|---:|---:|
| amd64 | Raw | 500 messages/s, 1 client | 0.5 | 0.24 (0.23 to 0.25) | 0.41 (0.33 to 0.95) | 1.59 (1.08 to 3.81) | 0.1 and 1.2 |
| amd64 | Raw | 30% of the peak | 30.2 (28.8 to 40.7) | 0.84 (0.76 to 0.91) | 5.43 (4.25 to 5.91) | 7.99 (6.55 to 8.65) | 1.4 and 2.2 |
| amd64 | Raw | 60% of the peak | 60.4 (57.6 to 81.4) | 1.69 (1.55 to 2.38) | 7.17 (6.86 to 11.6) | 11.2 (9.01 to 19.4) | 1.2 and 2.3 |
| amd64 | Raw | 90% of the peak | 88.9 (86.0 to 119.0) | 311 (11.8 to 537) | 411 (316 to 619) | 418 (326 to 623) | 1.5 and 2.1 |
| amd64 | .NET SDK | 500 messages/s, 1 client | 0.5 | 0.28 (0.25 to 0.28) | 0.54 (0.42 to 0.83) | 1.48 (1.43 to 2.55) | 0.2 and 1.2 |
| amd64 | .NET SDK | 30% of the peak | 7.5 (6.8 to 10.7) | 0.33 (0.25 to 0.36) | 4.94 (2.38 to 16.3) | 9.83 (4.84 to 24.8) | 1.1 and 2.2 |
| amd64 | .NET SDK | 60% of the peak | 14.9 (13.6 to 21.4) | 1.31 (1.13 to 1.57) | 1,081 (757 to 1,330) | 1,108 (793 to 1,370) | 1.2 and 2.3 |
| amd64 | .NET SDK | 90% of the peak | 20.0 (18.2 to 29.7) | 1,481 (1,029 to 1,652) | 2,097 (1,743 to 2,145) | 2,107 (1,743 to 2,145) | 1.3 and 2.2 |
| arm64 | Raw | 500 messages/s, 1 client | 0.5 | 0.32 (0.31 to 0.34) | 0.52 (0.51 to 0.54) | 2.44 (1.80 to 2.57) | 0.2 and 1.2 |
| arm64 | Raw | 30% of the peak | 21.6 (20.7 to 21.9) | 1.06 (1.01 to 1.09) | 4.33 (3.97 to 4.40) | 6.60 (5.79 to 6.91) | 1.3 and 2.3 |
| arm64 | Raw | 60% of the peak | 43.3 (41.4 to 43.7) | 2.12 (2.04 to 2.18) | 7.17 (7.07 to 8.65) | 10.6 (9.98 to 11.9) | 1.2 and 2.5 |
| arm64 | Raw | 90% of the peak | 62.1 (60.0 to 64.1) | 511 (364 to 570) | 560 (485 to 636) | 564 (488 to 639) | 1.3 and 2.1 |
| arm64 | .NET SDK | 500 messages/s, 1 client | 0.5 | 0.44 (0.43 to 0.48) | 0.72 (0.68 to 0.95) | 2.10 (2.04 to 2.79) | 0.3 and 1.3 |
| arm64 | .NET SDK | 30% of the peak | 3.7 (3.6 to 3.9) | 0.53 (0.51 to 0.60) | 3.24 (3.11 to 9.22) | 5.53 (5.43 to 16.0) | 0.9 and 2.2 |
| arm64 | .NET SDK | 60% of the peak | 7.3 (7.1 to 7.8) | 1.66 (1.34 to 1.92) | 904 (554 to 1,022) | 924 (590 to 1,055) | 1.0 and 2.4 |
| arm64 | .NET SDK | 90% of the peak | 10.7 (10.5 to 11.4) | 878 (763 to 1,317) | 1,756 (1,501 to 2,163) | 1,778 (1,507 to 2,186) | 1.1 and 2.2 |

## Garbage collector

**Decision:** the server uses the Server collector with adaptation and concurrent collection. The image sets `GLIBC_TUNABLES=glibc.malloc.arena_max=1`.

Native AOT fixes the collector when it links, so this cannot be changed when the container starts. The settings were compared in this order: the memory budget, then p99 latency, then throughput.

1. **Memory budget:** no collector setting is ruled out. Every setting is within the [budgets](#budgets) for idle memory and for holding 100,000 messages. None reached the goal of 60 MB after the drain. That now takes [a collection when the server is idle](#memory-after-a-load-peak), which these measurements do not have.
2. **p99 latency:** no setting is reliably better. In the first run, non-concurrent collection with the Server collector had a 7% lower p99 on amd64 with 4 CPUs. [A second run with 12 rounds](#12-rounds-of-the-two-adaptive-settings) did not confirm it: the change was 0% on amd64 and +3% on arm64, with no clear difference. With a backlog and 1 CPU, the results of the Workstation collector without concurrent collection pointed in opposite directions: 10% better on arm64, and 17% worse on amd64.
3. **Throughput:** no clear difference.

That leaves a tie, and two other results decide it:

- **Memory under load, with 4 CPUs:** the default peaks at 36 to 37 MB, and so does its non-concurrent version. Both Workstation settings need 64 MB, and the Server collector without adaptation needs 77 to 96 MB.
- **Pauses with a backlog:** with 1 CPU on amd64, both non-concurrent settings had runs with [a p99.9 of 18 ms or more](#p999-with-a-backlog). The highest p99.9 of the default was 3.4 ms. This did not happen on arm64 or with 4 CPUs. On arm64 with 1 CPU, their p99.9 was 13% to 15% lower than that of the default. The long pauses on amd64 weigh more here, because they are several times the normal p99.9.

With 1 CPU, .NET uses the Workstation collector even when the Server collector is linked, so the three Server settings differ only in concurrent collection.

## The glibc arena limit

`arena_max=1` limits glibc to one memory pool.

- **amd64:** no effect on memory, throughput or latency.
- **arm64:** saves 19 MB when idle with 1 CPU, and 31 MB with 4 CPUs. Without it, arm64 exceeds the [budgets](#budgets) for idle memory and for holding 100,000 messages. There is no clear difference in throughput or latency.

The image keeps the setting on both architectures, because it costs nothing on amd64.

## Results of the collector comparison

[The benchmark guide](https://github.com/thomhurst/Route127/blob/main/bench/README.md#garbage-collector-settings) explains how to repeat this comparison. Each cell is the median, with the lowest and highest value in brackets. MB is 1,000,000 bytes, and memory is the resident memory of the server process.

- **Load columns:** the raw client, with 8 connections, 16 operations in flight for each, and messages of 1 KB through `peek-lock-complete`. 5 rounds of 20 seconds.
- **p99 columns:** a fixed rate of 5,000 messages/s with 1 CPU and 10,000 with 4 CPUs. The backlog is 100,000 messages of 1 KB in another queue, with 6 rounds.
- **Memory table:** the .NET SDK client, 5 rounds.
- **Machines:** GitHub-hosted runners with 4 CPUs, which the server shares with the client. The server is limited to 512 MB. Each measurement compares all settings on one machine, in turns.

:::caution

Compare only the settings within one column and one number of CPUs. Different columns come from different machines, and the backlog runs also used a newer commit.

With 4 CPUs, the client was the limit: the server used about 1.5 of its 4 CPUs. Those throughput numbers are not the most that the server can do, and could hide a difference between the settings. With 1 CPU, the server was the limit.

:::

### amd64

| CPUs | Setting | Thousand messages/s | p99, ms | p99 with a backlog, ms | Peak under load, MB |
|---:|---|---:|---:|---:|---:|
| 1 | Server, adaptive (default) | 111 (108 to 111) | 0.77 (0.45 to 1.05) | 1.29 (1.15 to 1.42) | 41 |
| 1 | Server, adaptive, non-concurrent | 108 (106 to 115) | 0.60 (0.37 to 0.90) | 1.36 (1.20 to 1.80) | 44 |
| 1 | Server, adaptation off | 111 (108 to 114) | 0.50 (0.35 to 0.98) | 1.31 (1.19 to 1.47) | 41 (39 to 41) |
| 1 | Workstation, concurrent | 109 (107 to 115) | 0.81 (0.71 to 1.11) | 1.30 (1.13 to 1.52) | 40 (40 to 41) |
| 1 | Workstation, non-concurrent | 111 (104 to 117) | 0.74 (0.47 to 1.14) | 1.51 (1.21 to 2.01) | 43 (43 to 44) |
| 1 | Default, without `arena_max` | 111 (107 to 114) | 0.83 (0.49 to 1.00) | 1.40 (1.20 to 1.59) | 41 (40 to 41) |
| 4 | Server, adaptive (default) | 134 (131 to 138) | 1.62 (1.51 to 1.72) | 2.12 (2.04 to 2.32) | 36 |
| 4 | Server, adaptive, non-concurrent | 138 (134 to 138) | 1.50 (1.40 to 1.57) | 2.07 (2.01 to 2.38) | 36 |
| 4 | Server, adaptation off | 137 (135 to 139) | 1.63 (1.58 to 1.74) | 2.11 (2.05 to 2.25) | 77 (72 to 82) |
| 4 | Workstation, concurrent | 135 (132 to 139) | 1.60 (1.56 to 1.63) | 2.13 (2.02 to 2.19) | 64 |
| 4 | Workstation, non-concurrent | 140 (135 to 140) | 1.56 (1.47 to 1.69) | 2.09 (1.98 to 2.25) | 64 |
| 4 | Default, without `arena_max` | 135 (134 to 137) | 1.53 (1.51 to 1.73) | 2.13 (2.06 to 2.18) | 36 |

| CPUs | Setting | Idle, MB | Holding 100,000 messages, MB | After the drain, MB | Binary, MB |
|---:|---|---:|---:|---:|---:|
| 1 | Server, adaptive (default) | 19.0 (18.8 to 19.0) | 139 (138 to 139) | 157 (150 to 157) | 11.5 |
| 1 | Server, adaptive, non-concurrent | 18.8 (18.8 to 18.9) | 139 (138 to 139) | 152 | 11.5 |
| 1 | Server, adaptation off | 18.9 (18.8 to 19.0) | 139 (138 to 139) | 157 | 11.5 |
| 1 | Workstation, concurrent | 18.6 (18.6 to 18.7) | 139 (138 to 139) | 157 | 11.3 |
| 1 | Workstation, non-concurrent | 18.6 (18.6 to 18.7) | 139 (138 to 139) | 152 | 11.3 |
| 1 | Default, without `arena_max` | 18.9 (18.8 to 19.0) | 139 | 157 (153 to 157) | 11.5 |
| 4 | Server, adaptive (default) | 20.5 (20.4 to 20.6) | 139 (139 to 140) | 140 | 11.5 |
| 4 | Server, adaptive, non-concurrent | 20.6 (20.4 to 20.7) | 139 (139 to 140) | 140 | 11.5 |
| 4 | Server, adaptation off | 19.2 (19.1 to 19.3) | 145 (140 to 145) | 145 (141 to 146) | 11.5 |
| 4 | Workstation, concurrent | 18.8 (18.7 to 18.8) | 140 | 141 | 11.3 |
| 4 | Workstation, non-concurrent | 18.7 (18.6 to 18.7) | 141 | 142 (141 to 142) | 11.3 |
| 4 | Default, without `arena_max` | 20.6 (20.5 to 20.9) | 139 (139 to 140) | 140 | 11.5 |

### arm64

| CPUs | Setting | Thousand messages/s | p99, ms | p99 with a backlog, ms | Peak under load, MB |
|---:|---|---:|---:|---:|---:|
| 1 | Server, adaptive (default) | 74 (71 to 74) | 1.91 (1.62 to 2.10) | 1.84 (1.47 to 2.28) | 64 |
| 1 | Server, adaptive, non-concurrent | 73 (73 to 75) | 1.93 (1.78 to 1.93) | 2.05 (1.46 to 2.12) | 64 (64 to 66) |
| 1 | Server, adaptation off | 74 (72 to 75) | 1.96 (1.88 to 2.06) | 1.69 (1.48 to 2.02) | 64 (64 to 66) |
| 1 | Workstation, concurrent | 74 (73 to 75) | 2.06 (1.83 to 2.23) | 1.81 (1.69 to 1.86) | 64 |
| 1 | Workstation, non-concurrent | 74 (72 to 75) | 2.01 (1.52 to 2.07) | 1.67 (1.39 to 1.74) | 64 (64 to 65) |
| 1 | Default, without `arena_max` | 73 (72 to 75) | 1.88 (1.73 to 2.15) | 1.92 (1.68 to 2.06) | 87 (84 to 89) |
| 4 | Server, adaptive (default) | 68 (66 to 69) | 2.80 (2.52 to 2.87) | 2.49 (2.43 to 2.56) | 37 (37 to 38) |
| 4 | Server, adaptive, non-concurrent | 67 (66 to 68) | 2.60 (2.48 to 2.76) | 2.52 (2.39 to 2.57) | 38 (37 to 38) |
| 4 | Server, adaptation off | 68 (66 to 69) | 2.78 (2.44 to 2.89) | 2.55 (2.46 to 2.65) | 96 (93 to 97) |
| 4 | Workstation, concurrent | 67 (66 to 69) | 2.64 (2.55 to 3.01) | 2.46 (2.30 to 2.65) | 64 (64 to 66) |
| 4 | Workstation, non-concurrent | 68 (67 to 70) | 2.56 (2.52 to 2.61) | 2.48 (2.37 to 2.68) | 64 (64 to 66) |
| 4 | Default, without `arena_max` | 68 (65 to 69) | 2.64 (2.61 to 2.74) | 2.45 (2.43 to 2.53) | 83 (81 to 88) |

| CPUs | Setting | Idle, MB | Holding 100,000 messages, MB | After the drain, MB | Binary, MB |
|---:|---|---:|---:|---:|---:|
| 1 | Server, adaptive (default) | 19.2 (19.2 to 21.3) | 140 (139 to 141) | 155 (146 to 155) | 11.8 |
| 1 | Server, adaptive, non-concurrent | 19.2 (19.2 to 21.9) | 141 (139 to 141) | 154 (152 to 155) | 11.8 |
| 1 | Server, adaptation off | 21.1 (19.2 to 21.3) | 139 (139 to 141) | 153 (149 to 155) | 11.8 |
| 1 | Workstation, concurrent | 18.9 (18.9 to 21.8) | 139 (139 to 141) | 153 (151 to 153) | 11.5 |
| 1 | Workstation, non-concurrent | 18.9 (18.9 to 21.7) | 139 (139 to 141) | 152 (151 to 153) | 11.5 |
| 1 | Default, without `arena_max` | 37.9 (37.9 to 39.9) | 164 (162 to 165) | 176 (173 to 183) | 11.8 |
| 4 | Server, adaptive (default) | 22.7 (22.7 to 22.8) | 141 | 142 | 11.8 |
| 4 | Server, adaptive, non-concurrent | 22.7 (22.5 to 22.8) | 141 (141 to 143) | 142 (142 to 144) | 11.8 |
| 4 | Server, adaptation off | 23.4 (21.6 to 23.6) | 149 (143 to 152) | 150 (144 to 153) | 11.8 |
| 4 | Workstation, concurrent | 20.9 (19.0 to 21.7) | 141 (141 to 143) | 142 (142 to 144) | 11.5 |
| 4 | Workstation, non-concurrent | 19.0 (19.0 to 20.9) | 141 (141 to 143) | 142 (142 to 144) | 11.5 |
| 4 | Default, without `arena_max` | 54.1 (52.1 to 54.2) | 181 (179 to 181) | 182 (180 to 182) | 11.8 |

### p99.9 with a backlog

The same runs as the p99 with a backlog: 6 rounds, in milliseconds.

| CPUs | Setting | amd64 | arm64 |
|---:|---|---:|---:|
| 1 | Server, adaptive (default) | 2.8 (2.7 to 3.4) | 4.0 (3.6 to 4.3) |
| 1 | Server, adaptive, non-concurrent | 9.6 (2.5 to 21.6) | 3.5 (3.0 to 3.7) |
| 1 | Server, adaptation off | 2.8 (2.3 to 3.3) | 3.8 (3.4 to 4.0) |
| 1 | Workstation, concurrent | 2.7 (2.4 to 3.6) | 3.8 (3.7 to 4.1) |
| 1 | Workstation, non-concurrent | 15.0 (2.3 to 18.0) | 3.5 (3.1 to 3.6) |
| 1 | Default, without `arena_max` | 3.0 (2.5 to 4.8) | 4.1 (3.7 to 4.3) |
| 4 | Server, adaptive (default) | 3.8 (3.3 to 5.4) | 4.1 (3.9 to 4.2) |
| 4 | Server, adaptive, non-concurrent | 3.6 (3.4 to 4.2) | 4.1 (4.0 to 4.3) |
| 4 | Server, adaptation off | 3.9 (3.5 to 4.6) | 4.1 (3.9 to 4.3) |
| 4 | Workstation, concurrent | 3.7 (3.4 to 4.1) | 3.9 (3.7 to 4.1) |
| 4 | Workstation, non-concurrent | 3.4 (3.2 to 4.2) | 4.0 (3.6 to 4.1) |
| 4 | Default, without `arena_max` | 3.7 (3.5 to 4.2) | 3.9 (3.8 to 4.3) |

### 12 rounds of the two adaptive settings

The repeat of the load runs, without a backlog. The changes given above come from the `compare` command. It uses the median of all ratios between single runs, so they can differ from the ratio of two medians here.

| Architecture | CPUs | Setting | Thousand messages/s | p99, ms | p99.9, ms |
|---|---:|---|---:|---:|---:|
| amd64 | 1 | Server, adaptive (default) | 92 (89 to 94) | 1.41 (1.18 to 1.64) | 3.2 (2.6 to 4.8) |
| amd64 | 1 | Server, adaptive, non-concurrent | 92 (89 to 93) | 1.29 (1.18 to 1.68) | 2.9 (2.4 to 4.5) |
| amd64 | 4 | Server, adaptive (default) | 73 (72 to 74) | 2.11 (2.00 to 2.37) | 3.6 (3.2 to 4.6) |
| amd64 | 4 | Server, adaptive, non-concurrent | 72 (71 to 74) | 2.10 (1.93 to 2.30) | 3.5 (3.0 to 5.2) |
| arm64 | 1 | Server, adaptive (default) | 98 (95 to 102) | 0.33 (0.28 to 0.73) | 2.3 (1.6 to 2.7) |
| arm64 | 1 | Server, adaptive, non-concurrent | 98 (95 to 101) | 0.32 (0.28 to 0.48) | 2.3 (1.5 to 2.8) |
| arm64 | 4 | Server, adaptive (default) | 98 (96 to 100) | 2.31 (2.20 to 2.55) | 3.6 (3.5 to 4.0) |
| arm64 | 4 | Server, adaptive, non-concurrent | 99 (96 to 100) | 2.40 (1.93 to 2.60) | 3.7 (3.2 to 4.0) |

The raw results are in the artifacts of the workflow runs, until GitHub deletes them: [all settings](https://github.com/thomhurst/Route127/actions/runs/51211839409), [with a backlog](https://github.com/thomhurst/Route127/actions/runs/51220411414), and [12 rounds of the two adaptive settings](https://github.com/thomhurst/Route127/actions/runs/51220415475).

## Memory after a load peak

**Decision:** the container runs one aggressive, blocking collection when its messages are gone and it is idle. The [architecture page](https://github.com/thomhurst/Route127/blob/main/docs/architecture.md#memory) has the exact conditions.

Resident memory of the server in MB, as the median of 3 rounds with the lowest and highest value in brackets. The server had 4 CPUs and 512 MB. "After the drain" is 30 seconds after the last of 100,000 messages of 1 KB was settled.

| Architecture | Trimming | Idle | Holding 100,000 messages | After the drain |
|---|---|---:|---:|---:|
| amd64 | Off | 21.7 (21.6 to 21.8) | 140.8 (140.5 to 140.9) | 141.5 (141.2 to 141.5) |
| amd64 | On | 21.8 (21.6 to 21.8) | 140.7 (140.6 to 141.1) | 20.4 |
| arm64 | Off | 23.5 (23.4 to 23.5) | 141.9 (141.8 to 143.5) | 142.9 (142.8 to 144.5) |
| arm64 | On | 23.5 (23.5 to 23.6) | 142.0 (141.9 to 142.1) | 22.1 (22.0 to 22.2) |

Throughput and latency showed no clear difference in 5 rounds on each architecture. The results are in the artifacts of [the workflow run](https://github.com/thomhurst/Route127/actions/runs/51246473259), until GitHub deletes them.
