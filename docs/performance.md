# Performance

The performance budgets of the Docker image, the measurements behind them, and the reasons for its runtime settings. [The benchmark guide](https://github.com/thomhurst/Route127/blob/main/bench/README.md#budgets) explains how to repeat the measurements.

## Budgets

A budget is the worst of 5 rounds with a margin of at least 10%, rounded. There are exceptions: the compressed image and idle memory use the limits of the CI check, memory with messages has a margin of at least 6% because it varies by about 1% and comes from 3 rounds of [a later run](#memory-of-the-deadlines), and the p99 on amd64 covers a machine of [an earlier run](https://github.com/thomhurst/Route127/actions/runs/51236088086) that had 0.95 ms. Messages are 1 KB, and the server has 4 CPUs and 512 MB unless the table says otherwise.

| Item | Client | Measured, amd64 | Measured, arm64 | Budget, amd64 | Budget, arm64 |
|---|---|---:|---:|---:|---:|
| Compressed image, MB | | 14.8 | 13.8 | 15.1 or less | 14.0 or less |
| Process start to ready, p50, ms | | 23.5 (22.8 to 36.0) | 22.3 (16.5 to 25.6) | 40 or less | 29 or less |
| `docker run` to ready, p50, ms | | 132 (123 to 218) | 145 (97 to 164) | 250 or less | 185 or less |
| Memory when idle, MB | | 26.1 (26.1 to 26.2) | 27.5 (27.4 to 27.5) | 28.8 or less | 30.1 or less |
| Memory holding 100,000 messages, MB | .NET SDK | 153.0 (152.8 to 153.0) | 154.2 (154.1 to 154.2) | 165 or less | 165 or less |
| Memory 30 seconds after they are settled, MB | .NET SDK | 24.9 (24.8 to 24.9) | 26.0 (25.9 to 26.1) | 28 or less | 28 or less |
| Latency at 500 messages/s, p50, ms | Raw | 0.19 (0.15 to 0.32) | 0.36 (0.15 to 0.41) | 0.35 or less | 0.45 or less |
| Latency at 500 messages/s, p99, ms | Raw | 0.57 (0.37 to 0.59) | 0.50 (0.24 to 0.57) | 1.1 or less | 0.63 or less |
| Peek-lock and complete, 8 clients, thousand messages/s | Raw | 172.7 (78.7 to 182.2) | 84.7 (78.7 to 154.5) | 70 or more | 70 or more |
| The same, with 1 CPU for the server | Raw | 135.7 (62.4 to 138.5) | 79.7 (74.2 to 151.9) | 56 or more | 66 or more |
| Send in batches, 8 clients, thousand messages/s | .NET SDK | 97.5 (39.0 to 105.1) | 36.2 (34.0 to 99.0) | 35 or more | 30 or more |
| Allocated for each message, bytes | Raw | | 1,181 | The payload plus 200 | The payload plus 200 |

"Ready" is the first `200` from `/health`, not the first AMQP `open`. The allocation was measured once, on the normal .NET runtime in an arm64 container on a laptop, because Native AOT has no allocation profile.

**The machines differ more than the budgets suggest.** One of the five amd64 machines had an AMD EPYC 7763, which reached less than half the throughput of the Intel Xeon 6975P-C in the other four, for all throughput budgets. The budgets have to hold on both, so they are loose on the faster one. Only [a comparison of two commits on one machine](https://github.com/thomhurst/Route127/blob/main/bench/README.md#comparing) finds a small slowdown.

The budgets for speed and start time apply to these GitHub-hosted runners. Do not compare them with a run on another machine.

Processors, sessions, topics and many queues have [results](#throughput) but no budget, because the client uses most of the CPU time in these runs.

### Why memory with messages has grown

When the budgets were first set, holding 100,000 messages took about 17 MB more than in [the first measurements](https://github.com/thomhurst/Route127/actions/runs/51236088086). An arm64 laptop measured the image of several commits, once each, in MB:

| Server | Idle | Holding 100,000 messages | After they are settled |
|---|---:|---:|---:|
| [0d9c976](https://github.com/thomhurst/Route127/commit/0d9c976), which gives memory back after a load peak | 22.0 | 141.2 | 20.7 |
| [6e249e0](https://github.com/thomhurst/Route127/commit/6e249e0), which gives messages without an id a new one | 21.9 | 147.8 | 20.7 |
| [7a3ca09](https://github.com/thomhurst/Route127/commit/7a3ca09), which adds expiry | 22.0 | 154.8 | 20.7 |
| [dd6f0a2](https://github.com/thomhurst/Route127/commit/dd6f0a2), after [TLS](#the-cost-of-tls) and other features | 24.7 | 158.2 | 23.5 |
| [582d761](https://github.com/thomhurst/Route127/commit/582d761), the measured server | 25.4 | 159.0 | 24.4 |

- **Message ids** cost about 66 bytes for each message, because the .NET SDK does not set an id and this load does not either. The id is stored with the message.
- **Expiry** cost about 70 bytes for each message in a queue with a time-to-live, such as the one of this load. [Most of that is gone](#memory-of-the-deadlines) since.
- **The rest** is memory that the server also needs when it is idle, most of it for TLS. It is also why more memory is left after the messages are settled.

### Memory of the deadlines

A message with the time-to-live of its entity [has no entry in a heap](https://github.com/thomhurst/Route127/blob/main/docs/architecture.md#message-expiry), only a mark in the store. This saves 50 to 64 bytes for each message. Resident memory holding 100,000 messages of 1 KB in `bench-queue`, which has a time-to-live, in MB. Each value is the median of 3 rounds with the lowest and highest value in brackets, [before](https://github.com/thomhurst/Route127/actions/runs/51343632292) and [after](https://github.com/thomhurst/Route127/actions/runs/51343627571):

| Architecture | CPUs | Before | After |
|---|---:|---:|---:|
| amd64 | 1 | 155.4 (155.0 to 155.7) | 149.7 (149.2 to 149.7) |
| amd64 | 4 | 158.0 (157.7 to 158.2) | 153.0 (152.8 to 153.0) |
| arm64 | 1 | 157.1 (156.5 to 157.6) | 150.7 (150.4 to 153.6) |
| arm64 | 4 | 160.0 (159.9 to 160.0) | 154.2 (154.1 to 154.2) |

- **Machines:** the two versions ran on different machines, but the ranges do not overlap in any row. Idle memory and the memory after the messages are settled did not change clearly.
- **Speed:** no load of [`bench/compare.sh`](https://github.com/thomhurst/Route127/blob/main/bench/README.md#comparing) was clearly slower or faster in [5 rounds on each architecture](https://github.com/thomhurst/Route127/actions/runs/51343622943), in the groups `main`, `limits`, `contention` and `sdk`.

### Goals that are not met

These come from the first targets of the project, which were estimates. They stay as goals.

| Goal | amd64 | arm64 | Notes |
|---|---|---|---|
| 200,000 messages/s or more, peek-lock and complete, raw client | **Not met:** 173,000 | **Not met:** 85,000 | With 64 clients on 64 queues it is 195,000 and 122,000. With [CPUs of its own](#cpus-for-the-server-alone), the server reaches it on two of eight processors, so the goal stays. On the others, [the client is close to its limit too](#why-a-message-costs-more-with-2-cpus) |
| 100,000 messages/s or more, sent in batches by the .NET SDK | **Not met:** 98,000 | **Not met:** 36,000 | It depends on the machine, and [a server that used less CPU time was not clearly faster](#batches-of-the-net-sdk) |
| p50 latency of 0.3 ms or less at a low rate | Met: 0.19 ms | **Not met:** 0.36 ms | Raw client. With the .NET SDK it is 0.20 and 0.48 ms. The server is almost idle at this rate, so it is not a lack of CPU time. It depends on the processor, and [some amd64 machines miss it too](#where-the-time-goes-at-a-low-rate). [Writing on the thread of the read loop](#what-wakes-the-threads-of-the-server) has since made it 8% to 9% lower on the arm64 machines that miss it, to 0.31 to 0.34 ms. What is left is mostly in .NET and the kernel |

The other first targets are met on both architectures: an image of 20 MB, a start in 50 ms, `docker run` in 250 ms, 35 MB when idle, 170 MB with 100,000 messages, 60 MB 30 seconds after they are settled, a p99 of 2 ms at a low rate, and allocations of the payload plus 200 bytes. The budgets above replace them.

### Batches of the .NET SDK

The goal of 100,000 messages/s is met on some machines and not on others. These are the medians of 8 rounds with 8 clients and messages of 1 KB, for `main` in three workflow runs:

| Machine | Thousand messages/s | CPUs, server and client | Run |
|---|---:|---:|---|
| arm64, part 0xd84 | 106.7 | 1.0 and 2.1 | [b7ec25c](https://github.com/thomhurst/Route127/actions/runs/51339149214) |
| arm64, part 0xd49 | 33.1 and 36.9 | 1.0 and 2.1 | [d9ed6ff](https://github.com/thomhurst/Route127/actions/runs/51341069681), and [again](https://github.com/thomhurst/Route127/actions/runs/51341120941) |
| amd64, AMD EPYC 7763 | 41.7, 41.9 and 39.9 | 1.2 and 2.2 | All three |

- **Less CPU time in the server did not help.** The first run compared b7ec25c with 5287d6c, an older version, in turns on the same machine. The server used 17% less CPU time for each message on arm64 and 6% less on amd64. Throughput showed no clear difference: +2.3% (-1.3% to +5.7%) on arm64 and -3.9% (-6.9% to +0.9%) on amd64.
- **The server did not get slower on arm64** in that run, which had a machine with part 0xd84. An earlier hint of batches that were 5% to 10% slower came from part 0xd49, with different machines and load tools. The two versions were not compared on that part.
- **Larger receive buffers did not help** either. See [the rejected settings](#rejected-settings).

The server uses about 1 of the 4 CPUs, and the client twice as much. What limits the client was not measured.

### What protects the budgets

| Check | Protects | When |
|---|---|---|
| [Stored sizes and idle memory](https://github.com/thomhurst/Route127/blob/main/bench/README.md#stored-values) ([#161](https://github.com/thomhurst/Route127/issues/161)) | The image, the binary and idle memory | Every pull request |
| [Allocation check](https://github.com/thomhurst/Route127/blob/main/bench/README.md#allocations) ([#158](https://github.com/thomhurst/Route127/issues/158)) | The allocations of the codec and the broker, without the connection | Every pull request |
| [Comparison with the base](https://github.com/thomhurst/Route127/blob/main/bench/README.md#pull-requests) ([#162](https://github.com/thomhurst/Route127/issues/162)) | Throughput and latency: a pull request fails when it is clearly more than 10% slower | Pull requests that change the server, or have the label `performance` |
| [Nightly run](https://github.com/thomhurst/Route127/blob/main/bench/README.md#every-night) ([#162](https://github.com/thomhurst/Route127/issues/162)) | Start time, memory with messages, throughput and latency: a value outside its budget and [allowance](#allowances-of-the-nightly-check) fails it. It also runs all tools and keeps the results, so that a trend can be found | Every night |
| [Soak run](https://github.com/thomhurst/Route127/blob/main/bench/README.md#mixed-soak-run) ([#249](https://github.com/thomhurst/Route127/issues/249)) | Memory that grows over an hour, and messages or connections that are lost or left | Started by hand |

The nightly run finds a slow value after the change is merged, and several small slowdowns that each passed the comparison.

Measure the budgets again before each release, and after a change that moves one of these values by more than 10%.

### Allowances of the nightly check

The hosted machines do not all have the same processor, and a budget comes from only 5 of them for each architecture. A slower one can be outside a budget without a change to the server, so the check allows some values to be worse than their budget:

| Item | Allowance | A value fails |
|---|---:|---|
| Start time and latency | 10% | Above 1.1 times its budget |
| Throughput | 10% | Below 0.9 times its budget |
| Memory with messages | None | Above its budget |

- The allowances come from [run 51328196789](https://github.com/thomhurst/Route127/actions/runs/51328196789), which the budgets come from too, and [run 51236088086](https://github.com/thomhurst/Route127/actions/runs/51236088086), with 5 machines for each architecture in both. Only one value of these 20 machines is outside its budget: peek-lock and complete on one arm64 machine of the older run, with 69,000 messages/s, which is 1.4% too low.
- The budgets for memory have a margin of at least 6%, and memory varies by about 1% between machines. It therefore needs no allowance. The nightly run measures it once.
- The older run is from before the server gave memory back after a load peak, so its memory after the messages are settled does not count here.
- The check finds only large regressions. On a fast machine, even a large slowdown can stay within these limits. The comparison of a pull request with its base, on one machine, is what finds the smaller ones.
- A budget of throughput or latency comes from single runs of 10 seconds. The nightly run compares the median of 3 such runs on one machine, so that one slow run is not a miss.
- Memory needs the same setting of transparent huge pages as the runners had, `madvise`. With another setting, the check fails and says so.
- [`bench/budgets.json`](https://github.com/thomhurst/Route127/blob/main/bench/budgets.json) has the budgets, the allowances and the settings of each run. Change it together with the budgets on this page.

## Known weak points

- **Latency rises early.** At 30% of the peak, the raw client has a p99 of 4 to 5 ms. At 60%, the .NET SDK client has a p99 of about 1 second, and at 90% a queue builds up with both clients. The server and the client together use about 3.5 of the 4 CPUs in these runs, so this can be the machine and not the server.
- **More CPUs give little more throughput on one queue.** Peek-lock and complete reaches 136,000 messages/s on amd64 with 1 CPU for the server, and 173,000 with 4. On arm64 it is 80,000 and 85,000. The shared machine has a part in this too, because the client needs about 2 CPUs. But [with CPUs of its own](#cpus-for-the-server-alone), each message also costs the server over 50% more CPU time with 2 CPUs than with 1, [partly because it then works in smaller pieces](#why-a-message-costs-more-with-2-cpus).
- **The sockets use much of the CPU time.** See [the profiles](#where-the-cpu-time-goes).
- **The server can run out of memory** when clients keep a full budget busy. It is more likely with a larger budget than [the default](#the-default-memory-budget). A [limit for the number of heaps](#the-number-of-heaps) made it rare: it happened in 1 of 180 runs, with a budget of 60%. When it happens in a small object, the client usually loses [only the session](architecture.md#errors) that needed it, and not its connection.
- **A time-to-live of its own costs memory.** A message with a shorter time-to-live than that of its entity needs an entry in a heap. That is 50 to 64 bytes more than for [one with the time-to-live of the entity](#memory-of-the-deadlines).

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

The other sections about [the thread pool](#thread-pool-and-sockets), [the garbage collector](#garbage-collector) and [memory after a load peak](#memory-after-a-load-peak) used the old tool. Compare their throughput only within each table. The [budgets](#budgets) and the [measurements](#measurements) used the new one.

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
| Socket buffers of 16 KB or 64 KB, instead of 4 KB | Kestrel receives at most one buffer at a time, so a batch needs fewer system calls. In a local trace, 16 KB halved the receive calls | No clear difference for batches on either architecture, with [16 KB](https://github.com/thomhurst/Route127/actions/runs/51341069681) or [64 KB](https://github.com/thomhurst/Route127/actions/runs/51341120941). With 16 KB, single sends with 8 clients are 4% to 5% faster on arm64, but peek-lock and complete with 64 clients is 1% to 2% slower on amd64. It also needs a memory pool of our own. 64 KB was measured only with the .NET SDK |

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

That run was before the limit below, with 512 MB for the server. `bench/compare.sh` now gives it 2 GB for 5,000 connections.

An idle connection needs about 18 to 20 KB over TCP. Over TLS it needs about 75 KB on amd64 and 86 KB on arm64.

Most of the difference is memory of OpenSSL. A small C program with OpenSSL 3.5.5 on arm64 counted 64 KB for each idle server connection with TLS 1.3, and 31 KB with `SSL_MODE_RELEASE_BUFFERS`, which gives the two record buffers back. .NET does not set that mode and has no option for it, so the server cannot release them.

### The limit for TLS connections

The memory of OpenSSL is not part of the .NET heap, which can use 75% of the container by default. Garbage can fill the heap to that limit while the message budget is full, so the TLS connections have to fit in the rest. The server therefore accepts as many as fit in that rest, with 80 KB for each and 24 MB for everything else, but at least 100 and at most 5,000 (sizes in units of 1,024):

| Memory of the container | 256 MB | 512 MB | 1 GB | 2 GB |
|---|---:|---:|---:|---:|
| TLS connections | 512 | 1,331 | 2,969 | 5,000 |

The table is for the default heap limit. With another one, such as from `DOTNET_GCHeapHardLimit`, the server uses the memory that this leaves. Without a memory limit for the container, it allows for a quarter of the memory of the machine.

One run for each row on an arm64 laptop, with 4 CPUs for the server. The connections were idle, while 8 clients sent batches of 1 KB messages over TCP for 25 seconds and one received, so that the budget stayed full. A hit is an attempt to use more than the container has, which makes the kernel take memory back or stop the server.

| Container | TLS connections | Peak memory of the container, MB | Hits of the limit |
|---|---:|---:|---:|
| 256 MB (268.4 MB in these units), with this limit | 512 | 252.3 | 0 |
| The same, before | 1,500 | 268.9 | 883 |
| 512 MB (536.9 MB in these units), with this limit | 1,331 | 505.0 | 0 |
| The same, before | 5,000 | 537.4 | 1,878 |

No server was stopped in these runs. `MemoryLimitTests` repeats the first row in CI.

## Measurements

All numbers in this section are from [one workflow run](https://github.com/thomhurst/Route127/actions/runs/51328196789) on 23 December 2026. The server was that of [commit 582d761](https://github.com/thomhurst/Route127/commit/582d761), so later features such as transactions are not in these numbers. GitHub keeps its raw JSON files and CPU profiles for 90 days.

### Method

- **Rounds:** 5 on each architecture. Each round measures everything once, on a machine of its own. Each cell is the median, with the lowest and highest round in brackets. No run failed.
- **Machines:** GitHub-hosted runners with 4 CPUs, Linux 7.0 and Docker 28.0.4. The amd64 machines had an Intel Xeon 6975P-C (4) and an AMD EPYC 7763 (1). The arm64 machines had Arm part 0xd49 (4) and the faster part 0xd84 (1). This explains most of the wide ranges: the lowest throughput on amd64 and the highest on arm64 are from the one different machine.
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
| Compressed image, MB | 14.8 | 13.8 |
| Uncompressed image, MB | 33.5 | 32.5 |
| Binary, MB | 16.3 | 16.6 |
| Process start to ready, p50, ms | 23.5 (22.8 to 36.0) | 22.3 (16.5 to 25.6) |
| Process start to ready, p95, ms | 41.5 (33.9 to 51.4) | 32.0 (25.3 to 37.7) |
| `docker run` to ready, p50, ms | 132 (123 to 218) | 145 (97 to 164) |
| `docker run` to ready, p95, ms | 225 (144 to 339) | 155 (110 to 267) |
| Memory when idle, MB | 26.1 (26.1 to 26.2) | 27.5 (27.4 to 27.5) |
| Memory with 1,000 idle connections, MB | 44.1 (43.7 to 44.2) | 45.9 (45.0 to 46.1) |
| Memory holding 100,000 messages of 1 KB, MB | 157.5 (157.4 to 159.1) | 159.7 (158.8 to 159.9) |
| Memory 30 seconds after they are settled, MB | 24.9 (24.8 to 24.9) | 26.0 (25.9 to 26.1) |

### Throughput

In thousand messages/s.

#### With 1 CPU for the server

Raw client, 8 clients, 1 KB. The server used all of its CPU.

| Operation | amd64 | arm64 |
|---|---:|---:|
| Send | 201.4 (94.1 to 203.8) | 116.0 (113.5 to 214.5) |
| Receive and delete | 198.5 (92.6 to 201.1) | 116.5 (110.7 to 219.2) |
| Peek-lock and complete | 135.7 (62.4 to 138.5) | 79.7 (74.2 to 151.9) |

#### CPUs for the server alone

In the other measurements the client and the server share 4 CPUs. Here each has CPUs of its own, so that neither takes time from the other. Peek-lock and complete, raw client, 1 KB, from [5 machines of each architecture](https://github.com/thomhurst/Route127/actions/runs/51345988282) with [`limits.sh`](https://github.com/thomhurst/Route127/blob/main/bench/README.md#what-limits-peek-lock-and-complete). The values are medians in thousand messages/s:

| Setup | Clients | amd64, AMD EPYC 9V45 | amd64, AMD EPYC 7763 | arm64, part 0xd49 | arm64, part 0xd84 |
|---|---:|---:|---:|---:|---:|
| Machines | | 3 | 2 | 3 | 2 |
| All 4 CPUs shared | 8 | 146 | 79 | 84 | 156 |
| 1 CPU for the server, 3 for the client | 8 | 126 | 72 | 93 | 176 |
| 2 CPUs for each | 8 | 136 | 83 | 99 | 203 |
| In one process, without sockets | 8 | 399 | 198 | 210 | 325 |
| All 4 CPUs shared | 64 | 173 | 100 | 119 | 233 |
| 1 CPU for the server, 3 for the client | 64 | 130 | 78 | 108 | 180 |
| 2 CPUs for each | 64 | 139 | 81 | 90 | 223 |
| In one process, without sockets | 64 | 506 | 262 | 376 | 468 |

- **With 1 CPU, the server is the limit.** It uses 98% to 100% of its CPU, and the client 1.6 to 2.1 of its 3. This is what one CPU of the server reaches.
- **With 2 CPUs, both are close to their limit.** The server uses 1.6 to 1.8 CPUs and the client 1.8 to 2.0. The value is the least that the server reaches, because a faster client could get more. A machine with 4 CPUs cannot show how much more. With 3 CPUs for the server, the client has only 1 and is the limit, at 15,000 to 60,000 messages/s.
- **A second CPU helps little.** With 8 clients, throughput is 6% to 16% higher, but a message costs the server 54% to 65% more CPU time. The [next section](#why-a-message-costs-more-with-2-cpus) says why.
- **Other processors are similar.** [A second run](https://github.com/thomhurst/Route127/actions/runs/51352080373) had five arm64 machines with part 0xd49, and three other amd64 processors. With 2 CPUs and 8 clients, the server reached 200,000 messages/s on an Intel Xeon 6975P-C, 136,000 on an Intel Xeon 8573C and 112,000 on an AMD EPYC 9V74. The second CPU gave -2% to +4% on arm64 and +13% to +26% on amd64, for 45% to 73% more CPU time of the server for each message.
- **The sockets cost more than the broker.** With 8 clients in one process, a message costs 6 to 11 µs of CPU time for the client and the server together, against 19 to 43 µs with shared CPUs and sockets. The first runs on the normal runtime and the second has a server with Native AOT, so this is not only the difference of the sockets.

#### Why a message costs more with 2 CPUs

**The server works in smaller pieces when it is not always busy.** With 1 CPU it is the limit, so work piles up while it runs, and each system call then handles more messages. With 2 CPUs it uses only 1.5 to 1.8 of them, so it takes most work as soon as it arrives.

[`limits.sh`](https://github.com/thomhurst/Route127/blob/main/bench/README.md#what-limits-peek-lock-and-complete) counts what the server does for each message. Peek-lock and complete, raw client, 8 clients on one queue, 1 KB, with 1 and 2 CPUs for the server, means of the machines:

| For each message | amd64, AMD EPYC 9V45 | amd64, AMD EPYC 9V74 | amd64, Intel Xeon 6973P-C | amd64, Intel Xeon 6975P-C | arm64, part 0xd49 |
|---|---:|---:|---:|---:|---:|
| Machines | 1 | 2 | 1 | 1 | 5 |
| CPU time while counting, µs | 8.5 and 13.1 | 12.4 and 18.8 | 7.3 and 10.5 | 6.3 and 8.9 | 11.1 and 17.8 |
| Sends on the sockets | 0.13 and 0.23 | 0.13 and 0.21 | 0.13 and 0.20 | 0.13 and 0.19 | 0.14 and 0.26 |
| Receives from the sockets | 1.18 and 1.26 | 1.18 and 1.21 | 1.10 and 1.16 | 1.13 and 1.15 | 1.17 and 1.27 |
| Waits of the event loop | 0.30 and 0.42 | 0.30 and 0.40 | 0.28 and 0.36 | 0.28 and 0.35 | 0.32 and 0.44 |
| `futex` calls, which wake or stop a thread | 0.03 and 0.08 | 0.02 and 0.09 | 0.02 and 0.08 | 0.01 and 0.08 | 0.01 and 0.13 |
| Thread switches | 0.50 and 0.65 | 0.50 and 0.70 | 0.44 and 0.55 | 0.47 and 0.58 | 0.55 and 0.73 |

The values are from [5 machines of each architecture](https://github.com/thomhurst/Route127/actions/runs/51380537154). Each is divided by the messages that finished while it was counted.

- **Sends grow by 1.4 to 1.9 times** on all 10 machines, and the CPU time by 1.4 to 1.7 times. A message always has the same frames, so each send has 30% to 48% fewer of them.
- **Four kinds of system call have 42% to 67% of the extra time:** sends, receives, `epoll` waits and `futex`. Sends and receives alone have 34% to 51%. The scheduler is not added, because part of its time is already in these calls. The rest of the extra time was not split up. It was not measured whether that code does more, or runs slower because data moves between the CPUs, so smaller pieces are a part of the cause and maybe not all of it.
- **The same happens with 1 CPU that is not busy.** This was checked on a laptop that other work used too, so it only shows a direction. At a fixed rate, with 1 and 2 CPUs, from one or two short runs each. The raw output is not published, so these values cannot be checked:

| Messages/s | CPU time for each message, µs | Sends for each message |
|---:|---:|---:|
| 20,000 | 34 to 35, and 47 | 2.5 to 2.6, and 2.7 |
| 40,000 | 19 to 22, and 32 | 1.2 to 2.0, and 2.0 to 2.3 |
| 60,000 | 15, and 24 | 1.4, and 1.8 |
| 80,000 | 11, and 14 to 19 | 0.7, and 0.7 to 1.2 |

One run with 1 CPU at 80,000 messages/s is left out, because it fell behind its rate.

This suggests that much of the extra CPU time is the price of answering at once, and that it becomes smaller as the load grows. At the same rate, 2 CPUs still cost more than 1, but each of them is then less busy too, so these runs cannot separate the two causes.

What was tried to reduce it:

- **Writing on the thread of the read loop** saves a wake-up, but not CPU time with 2 CPUs. [Both servers took turns](https://github.com/thomhurst/Route127/actions/runs/51362633243) in 8 rounds, on an AMD EPYC 7763 and on arm64 part 0xd49. For peek-lock and complete, the CPU time for each message changed by -0.8% to +0.6%, and throughput by -0.3% to +1.9%. The change stays, because it makes [the latency at a low rate](#what-wakes-the-threads-of-the-server) lower.
- **One wake-up of the writer for each received buffer, and larger socket buffers**, did not help either. See [the rejected settings](#rejected-settings).
- **Waiting for more frames before each send** was not tried. It needs a timer, and would make the latency longer.

**The goal of 200,000 messages/s** was measured again in three runs, with 2 CPUs for each side. In [the first](https://github.com/thomhurst/Route127/actions/runs/51362726673) and [the second](https://github.com/thomhurst/Route127/actions/runs/51362641478), arm64 part 0xd84 reached 200,000 with 8 clients and 221,000 with 64, and the other five processors 82,000 to 135,000 with 8 clients. In [the third](https://github.com/thomhurst/Route127/actions/runs/51380537154), an Intel Xeon 6975P-C reached 207,000 with 8 clients and 193,000 with 64, and the other four processors 89,000 to 164,000 with 8 clients. The client used 1.8 to 1.9 of its own 2 CPUs with 8 clients, so a machine with 4 CPUs cannot show what the server alone would reach.

#### Many queues

Raw client, 64 clients, each with a queue of its own, 1 KB. The CPU columns are for the server and the client.

| Operation | amd64 | CPUs, amd64 | arm64 | CPUs, arm64 |
|---|---:|---:|---:|---:|
| Send | 273.3 (119.8 to 284.1) | 1.4 and 2.1 | 165.4 (151.7 to 321.3) | 1.3 and 2.5 |
| Receive and delete | 272.6 (116.2 to 289.2) | 1.4 and 2.1 | 164.3 (153.0 to 319.6) | 1.3 and 2.5 |
| Peek-lock and complete | 194.9 (88.9 to 204.0) | 1.5 and 2.1 | 121.6 (111.9 to 228.2) | 1.3 and 2.4 |

#### Processors, sessions and topics

.NET SDK client, 8 clients, 1 KB. For the topic, one message counts once, although all ten subscriptions receive and complete it.

| Load | amd64 | CPUs, amd64 | arm64 | CPUs, arm64 |
|---|---:|---:|---:|---:|
| Processor | 33.9 (13.0 to 34.6) | 1.0 and 2.5 | 11.2 (10.4 to 36.2) | 0.9 and 2.4 |
| Sessions | 38.4 (16.3 to 41.6) | 0.8 and 2.8 | 19.9 (17.2 to 51.2) | 0.8 and 2.9 |
| Topic with 10 subscriptions | 6.84 (3.11 to 7.32) | 0.9 and 2.7 | 3.47 (3.02 to 8.35) | 0.9 and 2.6 |

#### Throughput on amd64

Raw client:

| Size | Clients | Send | Receive and delete | Peek-lock and complete | CPUs, server and client |
|---|---:|---:|---:|---:|---:|
| 256 B | 1 | 118.4 (59.6 to 122.2) | 118.0 (59.7 to 123.7) | 62.5 (30.5 to 65.6) | 0.9 and 1.8 |
| 256 B | 8 | 264.1 (124.9 to 267.0) | 266.3 (123.4 to 269.2) | 192.4 (87.0 to 195.2) | 1.6 and 1.8 |
| 256 B | 64 | 284.1 (135.5 to 290.6) | 286.5 (134.1 to 300.3) | 203.5 (101.8 to 212.5) | 1.5 and 2.0 |
| 1 KB | 1 | 110.2 (56.0 to 113.4) | 111.5 (55.8 to 112.9) | 59.7 (29.6 to 61.9) | 0.9 and 1.8 |
| 1 KB | 8 | 236.3 (112.3 to 247.3) | 236.0 (111.6 to 243.2) | 172.7 (78.7 to 182.2) | 1.6 and 1.8 |
| 1 KB | 64 | 254.2 (111.9 to 269.8) | 254.5 (112.6 to 269.0) | 184.2 (88.1 to 195.4) | 1.5 and 1.9 |
| 64 KB | 1 | 13.60 (6.26 to 14.75) | 13.40 (6.54 to 14.77) | 11.32 (5.64 to 11.95) | 1.4 and 1.4 |
| 64 KB | 8 | 21.90 (12.69 to 23.87) | 22.59 (12.51 to 23.79) | 21.04 (11.77 to 22.96) | 2.3 and 1.5 |
| 64 KB | 64 | 20.68 (10.90 to 22.06) | 20.53 (11.26 to 21.86) | 18.82 (9.61 to 19.57) | 2.2 and 1.5 |
| 200 KB | 1 | 4.04 (2.18 to 4.07) | 4.03 (2.19 to 4.15) | 3.84 (2.01 to 3.86) | 1.3 and 1.3 |
| 200 KB | 8 | 6.90 (4.50 to 6.96) | 6.80 (4.60 to 7.04) | 6.46 (4.45 to 6.63) | 2.0 and 1.3 |
| 200 KB | 64 | 5.70 (4.02 to 6.32) | 5.85 (4.18 to 6.30) | 5.37 (3.93 to 6.15) | 2.0 and 1.5 |

.NET SDK client:

| Size | Clients | Send | Send in batches | Receive and delete | Peek-lock and complete | CPUs, server and client |
|---|---:|---:|---:|---:|---:|---:|
| 256 B | 1 | 35.3 (13.9 to 36.2) | 53.8 (18.2 to 55.0) | 35.7 (13.9 to 35.8) | 22.3 (8.2 to 22.8) | 1.0 and 1.9 |
| 256 B | 8 | 66.6 (29.4 to 70.3) | 104.4 (41.7 to 108.8) | 65.9 (29.3 to 69.5) | 39.8 (15.0 to 40.6) | 1.1 and 2.3 |
| 256 B | 64 | 69.2 (35.0 to 76.2) | 102.6 (46.9 to 104.5) | 68.7 (33.4 to 75.7) | 38.7 (15.2 to 40.0) | 1.0 and 2.5 |
| 1 KB | 1 | 34.4 (13.5 to 36.0) | 50.0 (17.5 to 52.1) | 34.4 (13.4 to 35.1) | 21.5 (8.2 to 22.0) | 1.0 and 1.9 |
| 1 KB | 8 | 65.7 (28.9 to 69.3) | 97.5 (39.0 to 105.1) | 64.1 (28.1 to 68.4) | 38.3 (13.9 to 39.3) | 1.0 and 2.4 |
| 1 KB | 64 | 67.2 (31.5 to 74.1) | 87.3 (39.9 to 93.9) | 67.3 (31.4 to 73.5) | 37.8 (14.4 to 40.7) | 1.0 and 2.5 |
| 64 KB | 1 | 11.21 (5.49 to 11.81) | 10.32 (5.46 to 11.44) | 10.96 (5.47 to 11.86) | 8.43 (4.34 to 9.08) | 1.2 and 1.7 |
| 64 KB | 8 | 14.65 (7.39 to 15.90) | 12.72 (6.61 to 13.53) | 14.49 (7.99 to 16.00) | 11.29 (5.90 to 11.95) | 1.5 and 2.0 |
| 64 KB | 64 | 13.97 (7.64 to 14.67) | 12.43 (7.10 to 13.24) | 14.09 (7.32 to 14.63) | 11.73 (5.41 to 12.45) | 1.6 and 2.1 |
| 200 KB | 1 | 3.04 (1.89 to 3.09) | 3.10 (1.91 to 3.15) | 3.01 (1.92 to 3.09) | 2.75 (1.65 to 2.80) | 1.0 and 1.8 |
| 200 KB | 8 | 3.78 (2.73 to 3.87) | 3.75 (2.68 to 3.84) | 3.75 (2.68 to 3.81) | 3.63 (2.50 to 3.80) | 1.4 and 1.9 |
| 200 KB | 64 | 3.58 (2.57 to 3.87) | 3.65 (2.53 to 3.87) | 3.58 (2.57 to 3.68) | 3.67 (2.47 to 3.77) | 1.4 and 2.0 |

#### Throughput on arm64

Raw client:

| Size | Clients | Send | Receive and delete | Peek-lock and complete | CPUs, server and client |
|---|---:|---:|---:|---:|---:|
| 256 B | 1 | 57.1 (53.7 to 113.3) | 56.6 (52.9 to 112.1) | 27.7 (25.9 to 63.9) | 0.8 and 1.3 |
| 256 B | 8 | 137.7 (127.0 to 238.4) | 135.3 (126.7 to 240.8) | 90.7 (84.6 to 164.6) | 1.3 and 1.9 |
| 256 B | 64 | 168.3 (157.9 to 297.9) | 171.0 (159.1 to 300.6) | 123.8 (115.5 to 209.1) | 1.3 and 2.4 |
| 1 KB | 1 | 52.9 (49.6 to 104.0) | 52.9 (49.1 to 104.3) | 26.2 (24.6 to 59.1) | 0.8 and 1.3 |
| 1 KB | 8 | 123.0 (114.3 to 220.5) | 121.0 (114.3 to 221.5) | 84.7 (78.7 to 154.5) | 1.4 and 1.8 |
| 1 KB | 64 | 154.7 (142.4 to 282.5) | 152.9 (147.6 to 288.4) | 114.2 (107.0 to 205.0) | 1.4 and 2.3 |
| 64 KB | 1 | 7.87 (7.47 to 15.75) | 7.97 (7.53 to 15.94) | 6.85 (6.33 to 12.71) | 1.3 and 1.2 |
| 64 KB | 8 | 19.08 (17.68 to 33.29) | 19.43 (17.17 to 33.09) | 17.72 (16.10 to 32.74) | 2.2 and 1.5 |
| 64 KB | 64 | 17.23 (15.39 to 31.53) | 17.49 (15.20 to 31.30) | 14.07 (12.99 to 27.11) | 2.0 and 1.7 |
| 200 KB | 1 | 2.86 (2.67 to 4.62) | 2.84 (2.68 to 4.64) | 2.77 (2.56 to 4.38) | 1.3 and 1.2 |
| 200 KB | 8 | 6.22 (5.75 to 9.71) | 6.28 (5.71 to 9.49) | 5.97 (5.46 to 9.26) | 2.1 and 1.3 |
| 200 KB | 64 | 5.67 (5.12 to 8.70) | 5.60 (5.15 to 8.69) | 5.15 (4.73 to 8.28) | 2.1 and 1.4 |

.NET SDK client:

| Size | Clients | Send | Send in batches | Receive and delete | Peek-lock and complete | CPUs, server and client |
|---|---:|---:|---:|---:|---:|---:|
| 256 B | 1 | 14.1 (13.0 to 35.2) | 18.3 (18.0 to 52.8) | 14.0 (13.0 to 34.8) | 7.9 (7.4 to 22.5) | 0.9 and 1.7 |
| 256 B | 8 | 26.8 (23.0 to 68.5) | 36.7 (30.2 to 107.4) | 27.2 (22.8 to 69.2) | 13.6 (11.0 to 39.7) | 0.9 and 2.3 |
| 256 B | 64 | 33.3 (30.1 to 74.5) | 50.2 (44.2 to 113.7) | 32.4 (28.7 to 74.9) | 13.5 (12.4 to 39.4) | 0.9 and 2.4 |
| 1 KB | 1 | 13.7 (12.2 to 33.1) | 17.8 (16.7 to 47.2) | 13.6 (12.4 to 32.6) | 7.7 (7.0 to 21.3) | 0.9 and 1.7 |
| 1 KB | 8 | 25.9 (22.8 to 68.8) | 36.2 (34.0 to 99.0) | 25.5 (23.0 to 69.4) | 12.7 (11.2 to 40.1) | 0.9 and 2.2 |
| 1 KB | 64 | 30.8 (26.8 to 74.4) | 45.5 (40.9 to 97.7) | 30.0 (27.7 to 74.5) | 12.8 (11.4 to 39.5) | 0.9 and 2.4 |
| 64 KB | 1 | 6.16 (5.67 to 13.17) | 6.38 (5.67 to 12.60) | 6.17 (5.41 to 13.06) | 4.57 (4.18 to 9.98) | 1.1 and 1.6 |
| 64 KB | 8 | 10.09 (8.61 to 22.82) | 9.80 (9.19 to 20.25) | 10.28 (8.85 to 22.70) | 7.25 (6.57 to 18.17) | 1.4 and 2.0 |
| 64 KB | 64 | 10.86 (9.94 to 21.63) | 10.66 (9.28 to 20.45) | 11.09 (9.84 to 21.01) | 7.46 (6.53 to 17.40) | 1.4 and 2.1 |
| 200 KB | 1 | 2.28 (2.14 to 3.57) | 2.31 (2.07 to 3.54) | 2.31 (2.12 to 3.59) | 1.96 (1.77 to 3.12) | 1.0 and 1.7 |
| 200 KB | 8 | 3.36 (2.98 to 4.91) | 3.29 (3.08 to 5.17) | 3.26 (2.89 to 5.10) | 2.95 (2.66 to 5.26) | 1.3 and 1.9 |
| 200 KB | 64 | 3.17 (2.82 to 5.08) | 3.16 (2.84 to 5.12) | 3.17 (2.79 to 5.08) | 2.95 (2.63 to 5.25) | 1.3 and 2.0 |

### Latency

| Architecture | Client | Load | Thousand messages/s | p50, ms | p99, ms | p99.9, ms | CPUs, server and client |
|---|---|---|---:|---:|---:|---:|---:|
| amd64 | Raw | 500 messages/s, 1 client | 0.5 | 0.19 (0.15 to 0.32) | 0.57 (0.37 to 0.59) | 1.06 (0.76 to 1.80) | 0.0 and 1.2 |
| amd64 | Raw | 30% of the peak | 51.8 (23.6 to 54.6) | 0.73 (0.56 to 1.03) | 5.17 (5.12 to 6.32) | 7.68 (6.86 to 8.40) | 1.0 and 2.3 |
| amd64 | Raw | 60% of the peak | 103.5 (47.2 to 109.3) | 1.93 (1.69 to 2.68) | 88.5 (7.27 to 142) | 119 (9.22 to 176) | 1.2 and 2.2 |
| amd64 | Raw | 90% of the peak | 146.0 (67.0 to 149.3) | 996 (626 to 1,193) | 1,094 (1,016 to 1,265) | 1,094 (1,021 to 1,270) | 1.7 and 1.8 |
| amd64 | .NET SDK | 500 messages/s, 1 client | 0.5 | 0.20 (0.19 to 0.36) | 0.64 (0.34 to 0.73) | 1.14 (1.11 to 1.34) | 0.1 and 1.2 |
| amd64 | .NET SDK | 30% of the peak | 11.5 (4.2 to 11.8) | 0.16 (0.15 to 0.44) | 15.9 (2.48 to 45.7) | 21.2 (4.79 to 60.6) | 0.7 and 2.5 |
| amd64 | .NET SDK | 60% of the peak | 23.0 (8.3 to 23.6) | 1.24 (0.88 to 1.61) | 1,232 (1,009 to 1,357) | 1,278 (1,022 to 1,383) | 1.0 and 2.4 |
| amd64 | .NET SDK | 90% of the peak | 29.7 (11.9 to 29.9) | 1,940 (1,245 to 2,071) | 2,254 (2,097 to 2,372) | 2,254 (2,100 to 2,376) | 1.1 and 2.3 |
| arm64 | Raw | 500 messages/s, 1 client | 0.5 | 0.36 (0.15 to 0.41) | 0.50 (0.24 to 0.57) | 1.70 (1.00 to 2.19) | 0.1 and 1.2 |
| arm64 | Raw | 30% of the peak | 25.4 (23.6 to 46.3) | 1.02 (0.58 to 1.08) | 4.17 (3.99 to 4.66) | 6.04 (5.73 to 7.53) | 1.1 and 2.4 |
| arm64 | Raw | 60% of the peak | 50.8 (47.2 to 92.7) | 1.91 (1.38 to 2.25) | 6.27 (5.53 to 8.29) | 9.68 (8.45 to 15.6) | 1.1 and 2.4 |
| arm64 | Raw | 90% of the peak | 71.8 (66.6 to 139.0) | 796 (305 to 957) | 976 (606 to 1,055) | 983 (612 to 1,062) | 1.4 and 1.9 |
| arm64 | .NET SDK | 500 messages/s, 1 client | 0.5 | 0.48 (0.18 to 0.51) | 0.75 (0.28 to 1.04) | 2.11 (1.52 to 2.36) | 0.2 and 1.4 |
| arm64 | .NET SDK | 30% of the peak | 3.8 (3.3 to 12.0) | 0.52 (0.15 to 0.54) | 3.24 (2.83 to 17.8) | 6.66 (5.30 to 27.6) | 0.6 and 2.3 |
| arm64 | .NET SDK | 60% of the peak | 7.6 (6.7 to 24.1) | 1.48 (1.13 to 1.56) | 950 (619 to 1,029) | 983 (652 to 1,047) | 0.8 and 2.5 |
| arm64 | .NET SDK | 90% of the peak | 11.3 (10.0 to 32.6) | 996 (931 to 1,271) | 1,691 (1,514 to 1,963) | 1,691 (1,520 to 1,963) | 1.0 and 2.3 |

#### Where the time goes at a low rate

The raw client with 1 client at 500 messages/s, on [5 machines of each architecture](https://github.com/thomhurst/Route127/actions/runs/51352080373). [`limits.sh`](https://github.com/thomhurst/Route127/blob/main/bench/README.md#what-limits-peek-lock-and-complete) records the scheduler of the kernel, and follows each message from thread to thread. The values are medians in µs:

| | arm64, part 0xd49 | amd64, AMD EPYC 9V74 | amd64, AMD EPYC 7763 | amd64, Intel Xeon 8573C | amd64, Intel Xeon 6975P-C |
|---|---:|---:|---:|---:|---:|
| Machines | 5 | 2 | 1 | 1 | 1 |
| p50 without tracing | 384 | 230 | 309 | 302 | 170 |
| p50 while tracing | 445 | 308 | 408 | 344 | 194 |
| Client: code | 51 | 33 | 45 | 41 | 35 |
| Client: system calls | 85 | 49 | 71 | 54 | 25 |
| Client: woken threads that do not run yet | 65 | 50 | 75 | 62 | 29 |
| Server: code | 82 | 44 | 56 | 55 | 28 |
| Server: system calls | 98 | 55 | 78 | 54 | 23 |
| Server: woken threads that do not run yet | 56 | 73 | 83 | 75 | 55 |
| Threads that wake one after the other, client and server | 6.3 and 5.4 | 5.5 and 5.9 | 5.7 and 6.3 | 5.6 and 4.8 | 4.8 and 4.0 |

- **The server has 53% to 57% of the time**, on every processor. The client has the rest, so the p50 is not the latency of the server alone.
- **On arm64, no part stands out.** System calls are 41% of the time, code is 30%, and waiting for woken threads is 27%. On amd64, that waiting is 39% to 44%.
- **Each message passes through 9 to 12 threads**, one after the other. The [next section](#what-wakes-the-threads-of-the-server) names those of the server.
- **The goal depends on the processor.** Two of the five amd64 machines are just above 0.3 ms too, and an earlier arm64 machine with part 0xd84 had 0.15 ms. The goal stays, because the server has more than half of the time.
- **Tracing makes the latency 13% to 34% longer**, so use the parts for their shares and not as absolute times. On every machine, the p50 of the followed messages is within 1.5% of the p50 that the client measured in the same run. At most 0.5% of the messages could not be followed.
- **Part 0xd84 is confirmed separately.** No machine of this run has it. In the runs of the next section, the p50 of the followed messages on three such machines is within 4% of the one that the client measured.

#### What wakes the threads of the server

[`limits.sh wake-ups`](https://github.com/thomhurst/Route127/blob/main/bench/README.md#what-limits-peek-lock-and-complete) also records the code that wakes each thread. A message needs two round trips: the send, which delivers it to the receiver, and the settlement, which the server answers. Threads of the server that wake one after the other, for each message, [before](https://github.com/thomhurst/Route127/actions/runs/51365583970) and [after](https://github.com/thomhurst/Route127/actions/runs/51365590628) the change below:

| Woken by | Why | arm64, part 0xd49 | amd64, AMD EPYC 9V45 |
|---|---|---:|---:|
| The client | Data arrives, and the event loop of the sockets waits for it | 2.0 and 2.0 | 2.0 and 2.0 |
| The event loop of the sockets | It [gives the work to the thread pool](https://github.com/dotnet/runtime/blob/v11.0.1/src/libraries/System.Net.Sockets/src/System/Net/Sockets/SocketAsyncEngine.Unix.cs), and never runs our code itself | 2.0 and 2.0 | 2.0 and 2.0 |
| `ConnectionOutbox`, for a delivery | The writer always continued on another thread | 0.88 and 0 | 0 and 0 |
| `ConnectionOutbox`, for the answer to a settlement | The same | 0.26 and 0 | 0 and 0 |
| The thread pool | A worker takes one piece of work, sees more, and [wakes another worker for it](https://github.com/dotnet/runtime/blob/v11.0.1/src/libraries/System.Private.CoreLib/src/System/Threading/ThreadPoolWorkQueue.cs) | 0.19 and 0.35 | 0.86 and 0.66 |
| Kestrel | Its receive loop hands the data to our read loop | 0.03 and 0.05 | 0.14 and 0.19 |

The values are from 2 and 1 machines with part 0xd49, and from one with the EPYC in each run. Kestrel and the outbox often queue work without a wake-up on this path, because the worker that queued it takes it next.

- **Four wake-ups are not ours.** They are the event loop and one worker for each round trip. The [socket settings](#rejected-settings) that remove them made the server slower.
- **The change:** after each received buffer, the read loop runs the waiting writer on its own thread. It holds no lock there, and [the writer moves away after two flushes](architecture.md#connection-outbox). That removes both wake-ups of the outbox.

[Both servers took turns](https://github.com/thomhurst/Route127/actions/runs/51366747111) on five arm64 machines, in 8 rounds of 10 seconds. Raw client, 1 client at 500 messages/s:

| Machine | p50 before and after, µs | Change of the p50, median of the rounds | Change of the server's CPU time |
|---|---:|---:|---:|
| Part 0xd49 | 369 and 339 | -8.7% | -9% |
| Part 0xd49 | 354 and 322 | -8.7% | -10% |
| Part 0xd49 | 341 and 311 | -8.0% | -8% |
| Part 0xd84 | 148 and 149 | 0.0% | -2% |
| Part 0xd84 | 146 and 144 | -1.4% | -3% |

- **On part 0xd49 the p50 is lower in 23 of the 24 rounds.** On part 0xd84 the change is within the noise: there the outbox hardly ever woke a thread on this path.
- **Throughput is not lower.** [The comparison](https://github.com/thomhurst/Route127/actions/runs/51362633243) of single sends, receive-and-delete, and peek-lock and complete with 8 or 64 clients, with 1, 2 and 4 CPUs for the server, has median changes between -0.5% and +3.8%. The clearest is peek-lock and complete with 4 CPUs on arm64, part 0xd84: +2.7%, and higher in all 8 rounds.
- **The goal of 0.3 ms stays.** Part 0xd49 still misses it by 4% to 13%. None of the wake-ups that are left on that part starts in our code, so the next step would have to be less code or fewer system calls.

### Where the CPU time goes

Share of the server's CPU samples, with 8 clients and 1 KB messages. The raw client ran peek-lock and complete, and the .NET SDK the others. Each cell is amd64 and arm64, from one run each. The parts can overlap, so they do not add up.

| Cost | Peek-lock and complete | Batches | Sessions | Topic with 10 subscriptions |
|---|---:|---:|---:|---:|
| Sending on the sockets | 17% and 21% | 21% and 24% | 19% and 15% | 14% and 21% |
| Receiving from the sockets | 16% and 18% | 20% and 17% | 24% and 17% | 17% and 17% |
| The event loop of the sockets | 9% and 8% | 13% and 12% | 15% and 13% | 14% and 12% |
| All AMQP frames, with the work of the broker | 34% and 29% | 16% and 14% | 23% and 31% | 28% and 23% |
| Of these, incoming messages | 14% and 12% | 4% and 3% | 8% and 11% | 4% and 4% |
| Of these, credit, which hands over waiting messages | 8% and 7% | 12% and 11% | 8% and 10% | 11% and 9% |
| Of these, settlement | 11% and 8% | | 6% and 8% | 10% and 8% |
| Idle thread pool threads that wait for work | 3% and 2% | 5% and 6% | 3% and 3% | 7% and 4% |

In the first measurements, idle threads took 17% to 19% of the samples of peek-lock and complete. They [no longer spin](#thread-pool-and-sockets).

## Garbage collector

**Decision:** the server uses the Server collector with adaptation and concurrent collection, and [at most two heaps](#the-number-of-heaps). The image sets `GLIBC_TUNABLES=glibc.malloc.arena_max=1`.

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

## The number of heaps

**Decision:** the collector uses at most two heaps (`System.GC.MaxHeapCount`), and the server tries again when it has no memory for the content of a message, or for the buffer that collects a message of several frames. It makes failures rare, and has [no measurable cost](#speed-and-memory-with-two-heaps) with up to 4 CPUs. The failures below are from a laptop, and [runs on GitHub](#the-default-memory-budget) also failed much less with the limit. `DOTNET_GCMaxHeapCount`, a hexadecimal number, sets another limit, and 0 removes it.

Without the limit, the Server collector can use a heap for each CPU. The server then ran out of memory while the messages needed only 60% of the heap limit, because of how .NET 11 handles that limit:

1. **The last collection cannot compact.** Before .NET throws an `OutOfMemoryException`, it runs a full collection that should compact. Each heap needs a free region for that, and cannot use those of another heap. When [one heap has none](https://github.com/dotnet/runtime/blob/v11.0.1/src/coreclr/gc/plan_phase.cpp#L4649), all heaps only sweep. More heaps make this more likely.
2. **It then gives up.** Only a compacting collection [counts as a success](https://github.com/dotnet/runtime/blob/v11.0.1/src/coreclr/gc/allocation.cpp#L3399). After a sweep, .NET throws at once, and does not look at the memory that the sweep has freed.

In three failures, the last collection had not compacted. It left 29 to 78 MB of gaps between objects, and 16 to 53 MB that belonged to no generation.

Failed runs of 20 seconds with batches of 1 KB messages and a budget of 60%, on an arm64 laptop, in containers of 256 MB and 512 MB with 4 and 10 CPUs:

| Setting | Failed |
|---|---:|
| No limit | 8 of 9 |
| No limit, and a second attempt | 5 of 9 |
| Two heaps | 1 of 24 |
| Two heaps, and a second attempt | 0 of 24 |
| One heap | 0 of 24 |

- **Other loads:** with two heaps, all five loads were also run once with 4, 10 and 18 CPUs and both limits. One of these 30 runs failed, and 9 of 30 without the limit.
- **Three or four heaps** still failed with 4 CPUs.
- **Other settings** did not help: a lower `GCHighMemPercent` and a lower `GCGen0MaxBudget` both had failures.
- `GCHeapCount` also limits the heaps, but turns adaptation off.

### Speed and memory with two heaps

[A run on GitHub](https://github.com/thomhurst/Route127/actions/runs/51367872047) compared the limits, with 6 rounds of each. All settings took turns on one machine for each row. The server had 4 CPUs, 512 MB and the second attempt for the content of a message. Peek-lock and complete with 8 clients, in messages/s, as the median with the lowest and highest round:

| Machine | No limit | Two heaps | One heap |
|---|---:|---:|---:|
| amd64 | 81,415 (79,492 to 82,250) | 81,143 (78,167 to 81,967) | 80,508 (80,080 to 80,934) |
| arm64 | 154,720 (154,484 to 156,856) | 153,722 (151,477 to 156,321) | 155,201 (153,862 to 156,042) |

Resident memory in MB:

| Machine | Memory | No limit | Two heaps | One heap |
|---|---|---:|---:|---:|
| amd64 | Idle | 26.1 (26.0 to 26.1) | 25.9 (25.9 to 26.0) | 25.9 (25.8 to 26.0) |
| arm64 | Idle | 27.7 (27.7 to 27.7) | 27.6 (27.5 to 27.7) | 27.6 (27.5 to 27.8) |
| amd64 | Under load, highest | 44.8 (44.5 to 45.1) | 46.3 (44.4 to 46.5) | 44.5 (44.5 to 44.7) |
| arm64 | Under load, highest | 46.3 (46.1 to 46.5) | 47.1 (45.8 to 49.9) | 46.1 (44.0 to 46.4) |

- **Speed:** no clear difference. The median with two heaps is within 1% of no limit, and so is the CPU time of the server for each message on amd64. On arm64 that is 1% higher.
- **p99 latency:** the ranges of all three settings overlap, with and without a backlog of 100,000 messages.
- **Memory:** no difference when idle. Under load, the median with two heaps is 1 to 2 MB higher, but the ranges overlap.
- **1 CPU:** no difference either, but .NET then uses the Workstation collector, which has one heap in any case.
- **More than 4 CPUs:** the speed is not known. The server used only 1.4 to 1.7 of its 4 CPUs, so the client was probably the limit. On a busy arm64 laptop with 10 CPUs, the ranges overlapped. The idle memory of the same image there was 25.0 MB with two heaps and 25.3 MB without a limit, the median of 5 starts.

## The default memory budget

**Decision:** clients can use 40% of the memory that .NET gives the server, which is 75% of the limit of the container. That is 76 MB in a container of 256 MB, and 153 MB in one of 512 MB. `ROUTE127_MEMORY_BUDGET_MB` sets another value.

[A tool](https://github.com/thomhurst/Route127/blob/main/bench/README.md#full-memory-budget) kept the budget full for a minute, while 8 clients sent without a pause and others received. A run fails when a client gets another error than a refusal.

Failed runs on GitHub with 4 CPUs, [before](https://github.com/thomhurst/Route127/actions/runs/51347970781) and [after](https://github.com/thomhurst/Route127/actions/runs/51367907307) the server [limited the number of heaps](#the-number-of-heaps) and tried again for the content of a message. Each number is from 30 runs: 5 loads in 3 rounds, on amd64 and arm64.

| Container | 40%, before | 40%, after | 50%, before | 50%, after | 60%, before | 60%, after |
|---|---:|---:|---:|---:|---:|---:|
| 256 MB | 1 | 0 | 8 | 0 | 16 | 0 |
| 512 MB | 0 | 0 | 0 | 0 | 3 | 1 |

- **60% is still not safe.** The failed run sent batches of 1 KB messages, on arm64. The server had no memory for a small object of a new session, and closed the connection. The second attempt is only for the content of messages, so it does not help there. The server now [refuses only that session](architecture.md#errors). This was not measured again.
- **50% had no failure either,** but the default stays at 40%, because the runs cover only 4 CPUs and two sizes. More CPUs made it worse before the limit: on an arm64 laptop with 10 CPUs for the server, 40% failed in 1 of 8 runs with each size. The percentages have not been compared with more than 4 CPUs since.

The peak resident memory with 40%, in MB, from the later run. Each value is the median of 3 rounds, with the lowest and highest in brackets. In these units, the containers have 268 and 537 MB:

| Load | 256 MB, amd64 | 256 MB, arm64 | 512 MB, amd64 | 512 MB, arm64 |
|---|---:|---:|---:|---:|
| 100 bytes, in batches | 224 (224 to 225) | 227 (226 to 228) | 431 (431 to 432) | 433 (433 to 433) |
| 1 KB, in batches | 223 (223 to 223) | 226 (224 to 226) | 427 (426 to 427) | 431 (428 to 433) |
| 250 KB | 168 (168 to 169) | 172 (169 to 172) | 320 (307 to 324) | 355 (352 to 360) |
| 1 KB in batches, and 250 KB | 194 (190 to 200) | 194 (192 to 200) | 382 (369 to 400) | 356 (351 to 364) |
| 1 KB in batches, to 10 subscriptions | 219 (218 to 222) | 221 (219 to 225) | 424 (417 to 426) | 430 (423 to 430) |

- **The container is not the limit.** No run that finished reached the memory limit of its container, with any percentage. .NET lets the heap grow to 75% of it, and the heap is what runs out.
- **The peak says little about the percentage.** With small messages, the collector uses most of the heap before it frees garbage, so 60% has almost the same peaks as 40%. The failures decide.
- **Why not less than 40%:** a container of 512 MB still holds about 127,000 messages of 1 KB. A smaller budget would refuse more messages.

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

### How long it stops the server

The collection stops every thread. **Decision:** it stays aggressive. The longest measured pause was 0.23 seconds, with close to 25% of a large peak still held, which is the most that can be left when it runs. It comes only after 10 seconds without a message and at most once a minute, and the time limits of clients are much longer.

"Drained" is a peak of 100,000 messages of 1 KB that were all settled, with 512 MB for the server. "Held" is a peak of 600,000 of which 144,000 stay, with 2 GB. The default memory budget was 60% then. With the 40% of today, that peak needs a server with 3 GB. Each value is the median of 3 rounds with the lowest and highest value in brackets. The longest wait is that of a client that asked for `/health` every 10 ms, for 25 seconds after the last message was settled. Memory is resident memory in MB.

| Peak | Architecture | Collection | Collection time, ms | Longest wait, ms | Memory before | Memory after |
|---|---|---|---:|---:|---:|---:|
| Drained | amd64 | Aggressive (used) | 27.1 (25.1 to 36.1) | 19.9 (19.2 to 27.9) | 160 | 26 |
| Drained | amd64 | Blocking, compacting | 18.9 (16.7 to 23.9) | 17.0 (11.2 to 19.0) | 160 | 38 |
| Drained | amd64 | Blocking | 18.4 (16.6 to 25.2) | 17.0 (14.0 to 24.0) | 159 | 38 |
| Drained | amd64 | Background | 17.9 (0.6 to 24.0) | 17.4 (1.1 to 21.3) | 160 | 38 (38 to 152) |
| Drained | arm64 | Aggressive (used) | 21.1 (20.9 to 22.0) | 16.1 (15.0 to 18.8) | 161 | 27 |
| Drained | arm64 | Blocking, compacting | 11.6 (11.5 to 12.5) | 6.3 (3.5 to 9.4) | 161 | 39 |
| Drained | arm64 | Blocking | 11.5 (11.5 to 11.8) | 6.3 (3.1 to 7.9) | 161 | 39 (39 to 41) |
| Drained | arm64 | Background | 11.5 (0.6 to 12.7) | 4.3 (1.0 to 5.1) | 161 | 39 (39 to 158) |
| Held | amd64 | Aggressive (used) | 221 (160 to 224) | 215 (160 to 222) | 830 | 210 (210 to 211) |
| Held | amd64 | Blocking, compacting | 140 (110 to 203) | 133 (105 to 195) | 831 | 524 (516 to 525) |
| Held | amd64 | Blocking | 144 (110 to 173) | 134 (105 to 172) | 830 | 525 (516 to 525) |
| Held | amd64 | Background | 0.4 | 1.2 (1.1 to 7.0) | 819 | 791 (790 to 806) |
| Held | arm64 | Aggressive (used) | 127 (97 to 127) | 123 (95 to 123) | 839 | 214 (213 to 214) |
| Held | arm64 | Blocking, compacting | 86 (69 to 88) | 83 (61 to 86) | 825 | 524 (518 to 527) |
| Held | arm64 | Blocking | 78 (65 to 90) | 76.9 (55.6 to 86.9) | 821 | 528 (525 to 529) |
| Held | arm64 | Background | 0.4 (0.3 to 0.5) | 0.7 (0.5 to 1.4) | 825 | 803 (792 to 810) |

- **Drained:** the collection stops the server for 21 to 36 ms. The other blocking collections are 8 to 10 ms shorter, but leave 12 MB more in use.
- **Held:** the other blocking collections are 32% to 38% shorter, but leave about 310 MB more in use.
- **Background:** hardly stops the server, but gives almost nothing back. The collection time is only that of the call that starts it. After a drained peak, that call took as long as a blocking collection in 2 of 3 rounds on each architecture, and gave as much back.
- **Longest wait:** the collection causes it. It is up to 10 ms shorter than the collection, because the collection can start between two requests. No other collection ran after the last message in any of these runs.

**Earlier results:** until [#324](https://github.com/thomhurst/Route127/issues/324), this table had a collection time of 3 ms for a drained peak, with a longest wait of 13 to 25 ms that nothing explained. The measurement itself was the cause. Its requests were 1 ms apart, and after about 14,000 of them the server had allocated enough for a collection of its own. That one emptied the heap and caused the wait, so the collection that was timed had almost nothing left to do. [Six machines](https://github.com/thomhurst/Route127/actions/runs/51360841205) showed where the wait comes from:

- Two client processes waited at the same moment, without a collection in the client. The wait was therefore not in the client.
- With two clients it came after 8 to 9 seconds instead of 16 to 17, in the 13 of 18 runs that had it. It depends on the number of requests, not on time.
- An idle server without a load peak had no wait above 6 ms.
- In a local run that logged every collection of the server, the wait of 33 ms was at the time of a full collection that took 34 ms.

Messages allocate too. A client that goes on after a load peak can therefore wait as long for such a collection, with or without the one that gives memory back.

The server logs each collection with its duration. [The benchmark guide](https://github.com/thomhurst/Route127/blob/main/bench/README.md#pause-after-a-load-peak) explains how to repeat the measurement. The results are from GitHub-hosted runners, with a new machine for each round and all collections of a round on the same one. They are in the artifacts of [the workflow run](https://github.com/thomhurst/Route127/actions/runs/51361990909), until GitHub deletes them.

### Near the lowest peak

A collection needs a peak of more than 32 MB in the budget, which is between 25,000 and 28,000 messages of 1 KB. The [reasons](https://github.com/thomhurst/Route127/blob/main/docs/architecture.md#memory-after-a-load-peak) for this and the other conditions use these results. Resident memory is in MB. "Before" is right after the last message was settled, and "after" is 25 seconds later.

| Messages | Left | Collection | Collection time, ms | Memory before | Memory after |
|---:|---:|---|---:|---:|---:|
| 7,000 | 0 | Only with a lower limit | 9.9 (6.9 to 10.3) | 33 | 24 |
| 14,000 | 0 | Only with a lower limit | 11.5 (7.0 to 12.7) | 43 | 24 |
| 14,000 | 0 | None | | 43 | 47 |
| 25,000 | 0 | None | | 58 (58 to 60) | 61 (61 to 63) |
| 28,000 | 0 | Yes | 13.3 (12.8 to 26.1) | 62 (61 to 62) | 25 (24 to 25) |
| 28,000 | 6,000 | Yes | 22.8 (17.1 to 23.8) | 61 | 32 |
| 56,000 | 0 | Yes | 36.7 (18.5 to 43.6) | 100 (99 to 100) | 25 (24 to 26) |

Each value is the median of 3 rounds, with the lowest and highest value in brackets when they differ. The server was commit ef927d2, with 4 CPUs and 512 MB. The rows with a lower limit used a build with 1 MB instead of 32 MB. These results are from one arm64 machine, a Mac with Docker, on which other work ran at the same time. The memory hardly changed between rounds, but the times did, so do not compare them with those of the section above.
