# Benchmarks

Tools that measure the speed, start time, memory and size of Route127. They measure Route127 only.

| Project | What it does |
|---|---|
| `Micro` | BenchmarkDotNet benchmarks for small pieces of code, on the normal runtime and on Native AOT |
| `Load` | Throughput, latency and long runs through the .NET SDK or a small AMQP client. Also compares result files |
| `Footprint` | Binary size, image size, start time and memory, also with a full memory budget |
| `Common` | The result format, the comparison and the Docker code that the tools share |

You need the .NET SDK from `global.json`. `Load --image` and `Footprint` also need Docker, on Linux or macOS. Run every command from the repository root. Build the server image first:

```shell
docker/build.sh route127-azure:local
```

The tests of the tools use a sample image with a small fake server. It is not a benchmark target. It supports every preset except `sessions`:

```shell
dotnet build tests/Route127.Bench.SampleServer -c Release
docker build -t route127-bench-sample:local tests/Route127.Bench.SampleServer/bin/Release/net11.0
```

## Micro benchmarks

```shell
dotnet run --project bench/Micro -c Release -- --filter '*'
```

The arguments are those of BenchmarkDotNet, for example `--list flat` or `--filter '*Histogram*'`. Native AOT needs the [platform tools](https://learn.microsoft.com/dotnet/core/deploying/native-aot/#prerequisites). The result files are `BenchmarkDotNet.Artifacts/micro-*.json`, one for each runtime. `--artifacts <directory>` puts them in another directory.

Write `jit` or `native-aot` before the arguments to measure one runtime only. Without Native AOT there is little to compile, so a run is much shorter:

```shell
dotnet run --project bench/Micro -c Release -- jit --filter '*Queue*'
```

The Native AOT code is compiled for the default instruction set, as the server is, and not for the processor of your machine.

### Allocations

CI fails when a benchmark allocates more than its value in [`Micro/allocations.json`](Micro/allocations.json), on the normal runtime or on Native AOT. It also fails when a benchmark has no value there, and when a value has no benchmark. Run the same check with:

```shell
dotnet run --project bench/Micro -c Release -- allocations
```

It takes six to nine minutes on a GitHub-hosted runner. Each value is the bytes for one operation, rounded to whole bytes. The check calls each benchmark a fixed number of times, so its times mean nothing.

When you add, rename or remove a benchmark, or allocate less, write the new values with `allocations --update` and commit the file. To raise a value, do the same and explain in the pull request why the memory is needed.

### Adding a benchmark

To add a benchmark, create a class in the folder of its component, for example `Micro/Codec/FrameDecodeBenchmarks.cs`. Benchmark only code that exists. Each benchmark adds about 40 seconds to the [nightly run](#every-night), because it runs on both runtimes. The step `Micro benchmarks` in [`bench.yml`](../.github/workflows/bench.yml) has a limit that ends a hang, so raise it before the benchmarks need more than half of it.

## Load

Each command in this table starts the server with 4 CPUs and 512 MB, and the client in a second container on the same Docker network.

| Preset | What is measured | Command |
|---|---|---|
| `send-single` | Sending one message at a time | `dotnet run --project bench/Load -c Release -- throughput --image route127-azure:local --server-config bench/Config.json --preset send-single --output results/send-single.json` |
| `send-batch` | Sending up to 100 messages, or 200 KB, at a time | `dotnet run --project bench/Load -c Release -- throughput --image route127-azure:local --server-config bench/Config.json --preset send-batch --output results/send-batch.json` |
| `receive-and-delete` | Receiving without a lock | `dotnet run --project bench/Load -c Release -- throughput --image route127-azure:local --server-config bench/Config.json --preset receive-and-delete --output results/receive-and-delete.json` |
| `peek-lock-complete` | Receiving with a lock, and completing | `dotnet run --project bench/Load -c Release -- throughput --image route127-azure:local --server-config bench/Config.json --preset peek-lock-complete --output results/peek-lock-complete.json` |
| `processor` | The same through `ServiceBusProcessor` | `dotnet run --project bench/Load -c Release -- throughput --image route127-azure:local --server-config bench/Config.json --preset processor --output results/processor.json` |
| `sessions` | The same through `ServiceBusSessionProcessor` | `dotnet run --project bench/Load -c Release -- throughput --image route127-azure:local --server-config bench/Config.json --preset sessions --output results/sessions.json` |
| `fan-out-10` | One topic with ten subscriptions, until a message is completed on all ten | `dotnet run --project bench/Load -c Release -- throughput --image route127-azure:local --server-config bench/Config.json --preset fan-out-10 --output results/fan-out-10.json` |

`bench/Config.json` declares the queues, the topic and the subscriptions that the presets use. `--entity` uses another queue or topic. A topic needs subscriptions named `sub-0` to `sub-9`.

Every preset works in three modes:

- `throughput` is a closed loop. Each client keeps a fixed number of operations in flight.
- `latency` is an open loop. It sends at a fixed `--rate`, and measures each message from the time it was *meant* to be sent. When the server stalls, every message that had to wait shows the wait. `late-sends` counts the sends that started more than 1 ms late. `throughput` covers the time until the last measured message finished, so it is below the rate when the server falls behind. To send on time, the client busy-waits for up to 2 ms before each send. At high rates `tool-cpu` therefore includes up to one CPU of waiting, and says little about the cost of the client.
- `soak` is a closed loop of 10 minutes that also samples memory every 10 seconds.

```shell
dotnet run --project bench/Load -c Release -- latency --image route127-azure:local --server-config bench/Config.json --preset peek-lock-complete --rate 5000 --output results/latency.json
dotnet run --project bench/Load -c Release -- soak --image route127-azure:local --server-config bench/Config.json --preset peek-lock-complete --output results/soak.json
```

| Option | Default | Meaning |
|---|---|---|
| `--size` | 1024 | Body size in bytes. The standard sizes are 256, 1024, 65536 and 204800 |
| `--clients` | 1 | Connections. The standard numbers are 1, 8 and 64 |
| `--queues` | 1 | Queues that the clients share, at most one for each client. With more than one, they are named after the entity: `bench-queue-0`, `bench-queue-1` and so on. `--in-process` creates them. Another server must have them already. `bench/Config.json` does not, and `bench/many-queues.sh 64` prints a configuration with 64 of them. Not for sessions or topics |
| `--in-flight` | 16 | Operations in flight for each client |
| `--duration`, `--messages` | 30 seconds | When the measurement ends |
| `--held` | 0 | Messages that wait in `bench-held-queue` during the run, so that the server has a large heap. Needs `--image` |
| `--sample-interval` | 10 seconds for `soak`, otherwise no samples | Seconds between the entries of `memorySamples` in the result, which have the time of day, the message count and the memory |
| `--warm-up` | 5 seconds | Time before the measurement, which is not in the results |
| `--tls` | | Turns TLS on in the server container, with a certificate that it creates, and uses it. The clients accept every certificate. Needs `--image` |
| `--server-cpuset`, `--client-cpuset` | all | The CPUs that each container may use, for example `0,1`. Without them, the client and the server compete for the same CPUs. With `--client-cpuset`, the number of CPUs in the result is that of the client. Needs `--image` |
| `--target` | | A connection string, instead of `--image`, for a server that is running already |

With 64 clients and large messages, lower `--in-flight`. Up to twice `clients × in-flight` messages can wait in the server, and its memory limit is 512 MB.

### Mixed soak run

`mixed-soak` shows that the server neither grows nor loses messages. It uses these at the same time through the .NET SDK, with the entities in [`Soak.json`](Soak.json):

| Part of the messages | Where | What happens to them |
|---:|---|---|
| 50% | A queue, half of them in batches | Completed. 1 of 50 is dead-lettered by the receiver, and 1 of 50 abandoned once |
| 20% | A topic with 3 subscriptions, half of them in batches | Completed at each subscription |
| 29% | A queue with sessions | Completed. A session gets 100 messages and a state that is removed again, and is never used again |
| 1% | A queue with a lock of 5 seconds | Completed too late, which the server must refuse, once or until it dead-letters them |

A quarter of the senders open a new connection for every 100 messages, receive up to 3 messages on it and close it.

```shell
dotnet run --project bench/Load -c Release -- mixed-soak --image route127-azure:local --server-config bench/Soak.json --output results/mixed-soak.json
```

The run first measures the peak of this mix for 30 seconds, and then sends at half of it for an hour. The exit code is 1, and the result has a `failure`, when one of these is not true:

- **Every accepted message is settled everywhere**, and arrives again only for a reason: it was abandoned, dead-lettered or its lock expired. The tool compares the times of the locks, so a message that comes back too early fails too.
- **Memory levels off.** The average resident memory of the last quarter is within 5% of the average of the second quarter. For an hour, these are the last 15 minutes, and minutes 15 to 30.
- **Nothing is left.** When all clients are gone, the numbers of connections, AMQP sessions, links and messages, and the counted memory, are what they were before the run. The tool reads the [metrics](../docs/metrics.md) of the server through its diagnostic socket.

| Option | Default | Meaning |
|---|---|---|
| `--duration` | 3600 seconds | The time after the peak. A short run says nothing about memory, so raise `--memory-change` for it |
| `--load` | 0.5 | The part of the peak to use |
| `--rate` | | Messages per second. The peak is then not measured |
| `--memory-change` | 5 | How many percent memory can change, up or down |

`memorySamples` in the result file has the memory and the counts every 10 seconds. `unseen-deliveries` counts messages that a client had in its buffer when it closed. They come back when their lock expires, and are not a failure. `late-deliveries` counts those that the client returned after all, after their lock had expired and a later delivery had arrived. The SDK does that when its process was paused. A delivery that arrives more than 10 minutes after its message was settled is a failure. When an operation fails, the run ends early, and the result still has the samples until then.

CI runs a short version for each pull request, and the tests of the tool run one in their own process. [Start the full run](#soak-run) by hand.

### Clients

`--client` chooses what sends and receives. The result file has it as the parameter `client`, and `compare` never compares results of different clients.

| Client | What it is | Use it to measure |
|---|---|---|
| `sdk`, the default | The official .NET SDK with its default settings | What users see. The SDK often needs more CPU time than the server, and is then the limit |
| `raw` | A small AMQP client in `bench/Load/Raw` | The server, with much less work in the client |

```shell
dotnet run --project bench/Load -c Release -- throughput --image route127-azure:local --server-config bench/Config.json --client raw --preset peek-lock-complete --output results/raw.json
```

The raw client supports `send-single`, `receive-and-delete` and `peek-lock-complete`, in every mode. Other presets end with exit code 3. It sends and completes each message on its own, and waits for the answer of the server, as the SDK does. It differs from the SDK in these ways:

- Each connection has one AMQP session with one link for sending and one for receiving. The credit of the receiving link is `--in-flight`.
- Its messages have a body and nothing else.
- It does not send a token, because Route127 accepts everybody.

To see which side was the limit, compare `tool-cpu` with `server-cpu`. They are the CPUs that the client and the server used on average. When `server-cpu` is near `--server-cpus`, the result measures the server. When both are low, something else was the limit, for example waiting for answers. Then use more `--in-flight` or `--clients`, or a machine that is less busy.

### In this process

`--in-process` runs the AMQP engine and the broker in the process of the tool, and connects the raw client to them through memory. There is no container, socket or Kestrel. Use it for profiles, and to see what the network costs:

```shell
dotnet run --project bench/Load -c Release -- throughput --in-process --preset peek-lock-complete --output results/in-process.json
```

- It creates the queue itself, with the settings in `bench/Config.json`. The `--server-*` options are refused, because they are for the container.
- The client and the server share the CPUs of the machine, without a limit. `tool-cpu` covers both, and `server-cpu` is `null`.
- The server runs on the normal runtime with the garbage collector mode of the tool, not on Native AOT. `serverMode` is therefore `in-process-jit`, and `compare` never compares these results with those of a container.

### When a run fails

Every run receives everything it sends, also when it measures only sending. The exit code is 1 when an accepted message is lost or arrives twice, when an operation fails, or when the run ends before it measured the number of `--messages`. The result file then has a `failure`, and `compare` refuses it. The exit code is 3 when the server does not speak AMQP, does not support the preset or does not have its queue or topic.

A message that comes back after its lock expires is only noticed while the run lasts. To check that completed messages stay completed, run for longer than the lock duration, which is one minute in `Config.json`.

## Footprint

```shell
dotnet run --project bench/Footprint -c Release -- measure --image route127-azure:local --server-config bench/Config.json --output results/footprint.json
```

| Metric | How it is measured |
|---|---|
| `binary-size` | Bytes of the executable that the image starts. Null when it is not stripped |
| `image-size-*` | The layers in the image manifest, compressed and uncompressed. When Docker stores images uncompressed, the compressed size is that of the layers after gzip, and the result says so |
| `process-start-*` | From the start of the executable to the first `200` from `/health`, 30 times. The start is known to within 1 ms. A start that the probe saw later than that is discarded and repeated |
| `container-start-*` | From `docker run` to the first `200` through a published port, 12 times |
| `memory-idle-*` | 10 seconds after the server is ready. The median of 5 servers |
| `memory-connections-*` | With 1,000 idle connections, each with one link |
| `memory-messages-*` | Holding 100,000 messages of 1 KB |
| `memory-drained-*` | 30 seconds after the last message is settled |

`-rss` is `VmRSS` of the process. `-cgroup` is `memory.current` of its cgroup. A value that needs a feature the server lacks is `null`, and its note names the reason. Any other error ends the run.

`--tls` turns TLS on in the server, with a certificate that it creates, and uses it for the connections. The server then accepts [fewer connections with less memory](../docs/performance.md#the-limit-for-tls-connections): 1,331 with the default of 512 MB. A run with more fails, so raise `--server-memory` for it.

Start time is measured to `/health`. The parameter `ready` in the result says which was used.

### Pause after a load peak

The container gives memory back [when a load peak is over](../docs/performance.md#memory-after-a-load-peak), which stops the server for a moment. `pause` sends messages, receives all but those of `--keep`, and measures that moment:

```shell
dotnet run --project bench/Footprint -c Release -- pause --image route127-azure:local --server-config bench/Config.json --output results/pause.json
dotnet run --project bench/Footprint -c Release -- pause --image route127-azure:local --server-config bench/Config.json --messages 600000 --keep 144000 --server-memory 3g --output results/pause-held.json
```

| Metric | How it is measured |
|---|---|
| `pause` | The duration in the log of the server. Null when the server did not log exactly one collection |
| `longest-request` | The longest of the requests to `/health` that one client makes, 10 ms apart, for `--drain-settle` seconds |
| `memory-before-*` | Right after the last message is settled |
| `memory-after-*` | At the end |

The collection comes 10 to 20 seconds after the last message, and only when less than 25% of the peak is left.

`longest-request` shows a pause up to 10 ms too short, because the pause can start between two requests. It cannot show pauses below about 6 ms: an idle server without a load peak has waits as long as that. Use `pause` for the exact time.

The requests are not closer together because each makes the server allocate about 1.4 KB. With one every millisecond, they [caused a collection of their own](../docs/performance.md#how-long-it-stops-the-server) before the one that `pause` reads. `longest-request` has a note when it is more than 10 ms longer than `pause`, which is a sign of that.

### Full memory budget

`full-budget` measures the most memory that a server needs while clients keep its memory budget full:

```shell
dotnet run --project bench/Footprint -c Release -- full-budget --image route127-azure:local --server-config bench/Config.json --server-memory 256m --load small --output results/full-budget.json
```

8 clients send through the .NET SDK until the server refuses a message, and then for another minute (`--duration`). They never wait after a refusal. Each refusal lets the receivers complete 15% of the messages, so that the budget fills again and again. `--load` chooses the messages:

| Load | Messages |
|---|---|
| `tiny` | 100 bytes, in batches of 100 |
| `small`, the default | 1 KB, in batches of 100 |
| `large` | 250 KB |
| `mixed` | Those of `small` and `large` in turns |
| `topic` | Those of `small`, to a topic with 10 subscriptions |

`peak-rss` and `peak-cgroup` are the peaks that the kernel recorded for the process and for its container. `limit-hits` counts how often the container reached its limit. The exit code is 1, and the result has a `failure`, when a client gets another error than a refusal. That happens when the server runs out of memory.

`full-budget.sh` runs all loads with 256 MB and 512 MB, in about 12 minutes. `PERCENTAGES` compares other budgets, in percent of the memory that .NET gives the server, and `CPUS` sets the processors of the server. Give more than 4 when the machine has them, because the server then needs more memory:

```shell
dotnet build bench/Footprint -c Release
PERCENTAGES="default 50 60" CPUS=10 bench/full-budget.sh route127-azure:local 1 results/full-budget
bench/baseline.sh summary results/full-budget
```

### Stored values

CI fails when the image is larger, or needs more memory when idle, than [`Footprint/budgets.json`](Footprint/budgets.json) allows for its architecture:

| Metric | Fails when |
|---|---|
| `binary-size`, `image-size-compressed` | More than 2% larger |
| `memory-idle-rss` | More than 10% larger |

It also fails when a value was not measured. Run the same check on a result file with:

```shell
dotnet run --project bench/Footprint -c Release -- check --result results/footprint.json
```

- **To change a value:** copy the measured values that the `image` job prints when it fails, once for each architecture, and explain in the pull request why the server needs more. Do not use values from your own machine. `check --update` writes the values of a result file, for example one that CI measured.
- **Earlier growth counts:** each pull request is compared with the stored value and not with `main`, so several small increases can add up until one of them fails. Raise the value then too, and say so.
- **Base image:** its size counts, because users download it. If `image-size-compressed` fails and the binary did not grow, look for a new version of the base image. Raise the value when there is one.
- **Huge pages:** idle memory is compared only when `transparentHugePages` is the same as in the file. Otherwise the check says that it did not compare it, and the job shows a warning. Store new values when GitHub changes the setting of its runners.

## Results

Each run writes one JSON file, with a `schemaVersion`. Keep the files out of the repository.

`serverMode` says how the measured code ran: `container-native-aot`, `container-jit`, `in-process-jit`, `in-process-native-aot` or `external`. `environment` describes the machine, the image and the limits. A fact that could not be found is `null`. These two cannot be read from a Native AOT executable, so they come from a label of the image or an option of the command. `docker/build.sh` sets both labels. A plain `docker build` leaves the .NET version empty, which gives `null`:

| Fact | Image label | Option |
|---|---|---|
| .NET version of the server | `route127.dotnet-version` | `--server-dotnet-version` |
| Garbage collector mode of the server | `route127.gc-mode` | `--server-gc` |

Look at `transparentHugePages` before you compare memory. It can change the idle memory of the same program from 18 MB to 45 MB.

## Comparing

Put the result files of several runs of each version in two directories:

```shell
dotnet run --project bench/Load -c Release -- compare results/base results/candidate
```

This works for the results of all tools. It prints the medians, the change and a confidence interval of at least 95%, and says "no clear difference" when the interval includes zero. It needs at least 4 runs of each version. Run the two versions in turns, not one after the other, so that a change in the machine's load affects both.

`--fail-above 10` also ends with exit code 1 when a throughput, or a latency up to p99, is clearly more than 10% worse. Clearly means that the whole interval is beyond the limit, so a noisy result passes. A run that exists on one side only, or too few runs, fails.

Only runs with the same tool, scenario, server mode and parameters are compared. A difference in the environment, or another image name, gives a warning.

To measure and compare two images in one step, give an output directory that has no results yet:

```shell
bench/compare.sh route127-azure:base route127-azure:candidate results/comparison
```

It runs three throughput presets and one latency preset with the raw client, in 5 rounds, and applies the limit of 10%. This takes about 12 minutes. `ROUNDS`, `DURATION` and `LIMIT` change it.

`GROUP` chooses other scenarios. `contention` needs `jq`:

| Group | Scenarios |
|---|---|
| `main`, the default | The four above, with 8 clients |
| `limits` | The raw client with 1 CPU for the server, and the latency at 500 messages/s |
| `own-cpus` | The raw client with 2 CPUs for the server and 2 others for the client |
| `contention` | 64 raw clients on one queue, and on 64 queues |
| `sdk` | The .NET SDK with batches, processors, sessions, and a topic with 10 subscriptions |
| `tls` | The candidate over TLS and the base over TCP: the scenarios of `main`, messages of 64 KB, and the .NET SDK |
| `tls-limits` | The same for the raw client with 1 CPU for the server, and the latency at 500 messages/s |
| `tls-connections` | The memory with 1,000 and 5,000 idle connections, for the candidate over TLS and the base over TCP. The server has 2 GB for 5,000, because it accepts fewer TLS connections with less |

Give the three `tls` groups the same image twice. They only report the results, because TLS always costs something.

[In CI](#two-commits) can run all groups on amd64 and arm64.

A change that saves a few nanoseconds does not show in these scenarios. To compare the micro benchmarks of two commits, make a checkout of the base for it, because the script copies the `bench` directory into it:

```shell
git worktree add --detach ../route127-base <base commit>
RUNTIME=jit FILTER='*DuplicateDetection*' bench/compare-micro.sh ../route127-base results/micro
```

`RUNTIME=native-aot` measures the code of the container. Each run then compiles for about a minute first. Do not edit either checkout meanwhile, because every run builds the benchmarks from the source.

## Budgets

`baseline.sh` measures everything that the [performance page](../docs/performance.md) has a budget for, except allocations: throughput for each size, number of clients and client, processors, sessions, a topic with 10 subscriptions, 64 clients on 64 queues, latency at a low rate and at 30%, 60% and 90% of the peak, and the footprint. Give it an image, the number of the round and a directory. Both commands need `jq`:

```shell
dotnet build bench/Load -c Release
dotnet build bench/Footprint -c Release
bench/baseline.sh measure route127-azure:local 1 results
bench/baseline.sh summary results
```

The budgets come from 5 rounds on GitHub-hosted runners, so results of another machine do not compare with them. [In CI](#in-ci) has the command.

A round takes about 30 minutes. For a quick look, limit it, for example with `SIZES=1024 CLIENTS=8 DURATION=5`. The sizes must include 1024 and the clients 8, because the latency rates come from that run. The script stops at once if they do not.

`budgets` runs only the loads that have a budget, 3 times each. `check` compares these results, and those of `Footprint`, with [`budgets.json`](budgets.json):

```shell
bench/baseline.sh budgets route127-azure:local results/budgets
dotnet run --project bench/Load -c Release -- check results/footprint.json results/budgets
```

- It takes the median of the runs with the same settings, and exits with code 1 for a value outside its budget and allowance. `Footprint` runs once, and takes its own medians of the start times. The [allowance](../docs/performance.md#allowances-of-the-nightly-check) covers processors that the measurements for the budgets did not include.
- A value that is missing, a failed run, and a run with other settings than the budget fail too. The table names the reason.
- On your own machine this only shows that the tools work. The budgets are for GitHub-hosted runners.
- To change a budget, measure it as above, explain the reason in the pull request, and change the table in the performance page too.

`summary` keeps the architectures apart, so the directory can hold the downloaded results of both.

With 64 clients, batches and messages of 64 KB or more use 2 operations in flight instead of 16. Otherwise the waiting messages could fill the memory of the server.

## Profiles

`profile.sh` builds the image with symbols and shows which methods use the CPU time of the server, on Native AOT:

```shell
bench/profile.sh results/profile
```

It writes `self.txt`, `inclusive.txt` and `callers.txt`. Options after the directory go to the load tool, instead of the default load. It starts a privileged container that sees all processes of the machine, or of the virtual machine of Docker Desktop.

Native AOT has no allocation profile. Publish the server with `-p:PublishAot=false`, run it on the normal runtime, and record it with `dotnet-trace collect --profile gc-verbose` while `Load` runs with `--target`. PerfView opens the file. To get bytes for each message, let the trace cover a whole run with `--messages`, because tracing makes the server slower.

## What limits peek-lock and complete

`limits.sh` finds out whether the server or the client is the limit, and where the latency at a low rate comes from. It needs `jq`, an image, the number of the round and a directory. A round takes about 6 minutes:

```shell
dotnet build bench/Load -c Release
bench/limits.sh measure route127-azure:local 1 results
bench/limits.sh summary results
```

| Result | What it is |
|---|---|
| `shared-*` | The usual setup: the client and the server share all CPUs. `-8` has 8 clients on one queue, and `-64` has 64 clients with a queue each |
| `server-cpus-1-*` to `server-cpus-3-*` | The server has that many CPUs of its own, and the client has the others. When `tool-cpu` is near the number of its CPUs, the client is still the limit |
| `counts-1`, `counts-2` | What the server does for each message with 1 and 2 CPUs of its own and 8 clients: system calls, thread switches, and the CPU time of parts of the kernel. Each value is for the messages that finished while it was collected, because collecting slows the server down. It also adds to the CPU time. The time of a kernel function includes what it calls, so do not add `__schedule` or `try_to_wake_up` to the time of the system calls |
| `in-process-*` | [Without sockets](#in-this-process), on the normal runtime |
| `low-rate` | The latency at 500 messages/s with 1 client |
| `low-rate-traced`, `low-rate-parts` | The same while the kernel records its scheduler, and the parts of that latency |

`summary` adds the CPU time for each message, and keeps the processors apart. Two CPUs can be one core, which `lscpu.txt` shows.

The command `latency-parts` of the load tool finds the parts. It starts where the client has read the last answer for a message, and goes back from each thread to the one that woke it, until the start of the send. Each moment on that path is one of these:

| Part | Meaning |
|---|---|
| `*-code` | A thread runs outside a system call |
| `*-system-calls` | A thread is in a system call. Sending on a local socket includes the work of the receiving end |
| `*-wake-ups` | A thread was woken and does not run yet |
| `other` | Another process, or a thread that lost its CPU |

`*-threads-woken` counts the threads that had to wake one after the other. The parts are means over the half of the messages nearest to the median, so that they add up. The time between the planned start of a send and the first wake-up is not in them, and the time in which the client handles the last answer is. A thread that waits busily for an answer counts as `*-code`, because the scheduler does not see what it does. `messages-dropped-share` is the share of messages whose path could not be followed. The command fails when the kernel lost events of the trace, when the trace has fewer messages than the measurement, or when more than 20% of its messages were dropped, because the parts could then be wrong.

`bench/limits.sh wake-ups 1 results` builds the server of the checkout with symbols, and records the call stack of each wake-up too. `wake-ups-parts` then also has:

| Metric | Meaning |
|---|---|
| `woken-by <code>` | The threads of the server that this code woke, for each message. `client` is data that arrives. `ThreadPoolWorkQueue.Dispatch` is a worker of the thread pool that takes one piece of work and sees more |
| `wait-after <code>` | How long each of these threads needed until it ran |

The script starts privileged containers that see all processes of the machine. Run it on a machine that does nothing else.

## Garbage collector settings

`collector.sh` compares five collector settings, the image without the glibc arena limit, and other limits for the number of heaps. All others have the limit of the server, two heaps. Native AOT fixes the collector when it links, so `build` makes an image for each setting. The arguments of the others are the CPUs of the server, the number of rounds and a directory for the results. Every round measures each setting once:

```shell
dotnet build bench/Load -c Release
dotnet build bench/Footprint -c Release
bench/collector.sh build
bench/collector.sh load 4 5 results/collector-load
bench/collector.sh backlog 4 5 results/collector-backlog
bench/collector.sh memory 4 5 results/collector-memory
bench/collector.sh summary results/collector-load
```

`load` uses the raw client and takes about 7 minutes for each round. `backlog` measures latency while the server holds 100,000 messages. `memory` runs `Footprint`, which uses the .NET SDK, and takes about 10 minutes for each round. `summary` needs `jq`. The [performance page](../docs/performance.md) has the results and the decision.

## In CI

### Pull requests

When a pull request changes the server, the [Performance workflow](../.github/workflows/performance.yml) builds the base and the change on one amd64 runner, and runs `bench/compare.sh`. The run fails when the change is clearly more than 10% slower, and `CI Passed` fails with it. The summary of the run has the table, and the artifact `performance` has the JSON files.

The server is `src/`, `docker/` and the files in the root that decide the build of the image. The first job of the workflow has the exact list, and its summary says why it compares or not. Two labels change the decision:

| Label | Effect |
|---|---|
| `performance` | Compares a pull request that does not change the server, for example one that changes `bench/compare.sh` |
| `performance-skip` | Does not compare. Give the reason in the description of the pull request, for example that only comments in `src/` changed. It wins over `performance` |

- Drafts are not measured. Set a label before you mark the pull request ready, so that auto-merge waits for the right result.
- Adding or removing one of these labels on a ready pull request starts the check again, and stops a comparison in progress.
- Absolute numbers are never checked, because hosted runners are shared.
- To accept a slower change, explain why in the pull request, add the label `performance-skip` and push again. Without a push, run the failed `CI Passed` job again after the label has started a new check.

### Two commits

To compare the last commit of a branch with another commit, also while its pull request is a draft, start the [Benchmarks workflow](../.github/workflows/bench.yml) by hand. The base can be a branch, a tag or a full commit SHA:

```shell
gh workflow run bench.yml --ref <branch> -f compare-base=main
```

Each [group](#comparing) runs on a machine of its own, on amd64 and on arm64, with both commits in turns. The summary of the run has the tables, and the artifacts `compare-<group>-<runner>` have the JSON files. A job fails when the change is clearly more than 10% slower. `compare-groups` limits the groups, for example to `'["contention"]'`, and `compare-rounds` changes the 5 rounds. The groups `micro`, `tls`, `tls-limits` and `tls-connections` are not in the default. The last three compare TLS with TCP, so give your own branch as the base:

```shell
gh workflow run bench.yml --ref <branch> -f compare-base=<branch> -f compare-groups='["tls", "tls-limits", "tls-connections"]'
```

The group `micro` compares the micro benchmarks in `compare-filter` on Native AOT. It only reports the results, so its job also passes when the change is slower. Read the table:

```shell
gh workflow run bench.yml --ref <branch> -f compare-base=main -f compare-groups='["micro"]' -f compare-filter='*DuplicateDetection*'
```

If the base is a branch, it can have commits that yours does not. Give the commit that you started from to measure only your change.

### Every night

The [Benchmarks workflow](../.github/workflows/bench.yml) runs all tools on amd64 and arm64, and uploads the JSON files as `bench-<runner>`. GitHub keeps them for 90 days. The run fails when a tool or the server does not work, for example when a message is lost, and when a value is outside its [budget](#budgets) by more than the allowance.

The budgets are compared for start time, memory with messages, throughput and latency, on each architecture. The other loads have different settings, so the run also measures the loads that have a budget. The comparison comes after all measurements, and the results are uploaded also when it fails. The summary of the run has the table. It also names the processor, because the speed depends on it.

When a budget is missed, compare the nights before and after, as below, to find the change. Do not start the run again to get a passing one.

To see a trend, download several nights before and after a date into two directories, and [compare](#comparing) them. Look at the warnings about the environment first, because the nights can run on different machines:

```shell
gh run list --workflow bench.yml --event schedule
gh run download <run id> --name bench-ubuntu-24.04 --dir results/before/<run id>
```

You can also start it by hand:

```shell
gh workflow run bench.yml -f presets='send-single peek-lock-complete' -f clients='sdk raw'
```

To compare the garbage collector settings instead, give the number of rounds:

```shell
gh workflow run bench.yml -f collector-rounds=5
```

`collector-kinds` and `collector-settings` limit what is measured and compared.

To measure everything that has a budget, and take CPU profiles of peek-lock and complete, batches, sessions and a topic with 10 subscriptions, give the numbers of the rounds. Each round has a machine of its own:

```shell
gh workflow run bench.yml -f baseline-rounds='[1,2,3,4,5]'
```

To find out [what limits peek-lock and complete](#what-limits-peek-lock-and-complete), do the same with `limits-rounds`:

```shell
gh workflow run bench.yml -f limits-rounds='[1,2,3,4,5]'
```

Hosted runners are shared, so do not trust small differences in their absolute numbers. The results are labelled with the runner.

### Peak memory

This runs [`full-budget.sh`](#full-memory-budget) on amd64 and arm64. Each round and each memory limit has a machine of its own. A job fails when a server runs out of memory:

```shell
gh workflow run bench.yml -f full-budget-rounds='[1,2,3]' -f full-budget-percentages='default 50 60'
```

### Soak run

This starts the [mixed soak run](#mixed-soak-run) for an hour on amd64 and on arm64. The job fails when a check fails, and its summary has the table. It accepts at most 90 minutes:

```shell
gh workflow run bench.yml -f soak-minutes=60
```
