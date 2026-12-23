# Performance

How the performance settings of the Docker image were chosen, with the measurements behind them. [The benchmark guide](https://github.com/thomhurst/Route127/blob/main/bench/README.md#garbage-collector-settings) explains how to repeat them.

## Garbage collector

**Decision:** the server uses the Server collector with adaptation and concurrent collection. The image sets `GLIBC_TUNABLES=glibc.malloc.arena_max=1`.

Native AOT fixes the collector when it links, so this cannot be changed when the container starts. The settings were compared in this order: the memory budget, then p99 latency, then throughput.

1. **Memory budget:** no collector setting is ruled out. The budgets are still provisional ([#25](https://github.com/thomhurst/Route127/issues/25)). Every setting is within 35 MB when idle and 170 MB when holding 100,000 messages. None is within 60 MB after the drain, which needs [#24](https://github.com/thomhurst/Route127/issues/24).
2. **p99 latency:** no setting is reliably better. In the first run, non-concurrent collection with the Server collector had a 7% lower p99 on amd64 with 4 CPUs. [A second run with 12 rounds](#12-rounds-of-the-two-adaptive-settings) did not confirm it: the change was 0% on amd64 and +3% on arm64, with no clear difference. With a backlog and 1 CPU, the results of the Workstation collector without concurrent collection pointed in opposite directions: 10% better on arm64, and 17% worse on amd64.
3. **Throughput:** no clear difference.

That leaves a tie, and two other results decide it:

- **Memory under load, with 4 CPUs:** the default peaks at 36 to 37 MB, and so does its non-concurrent version. Both Workstation settings need 64 MB, and the Server collector without adaptation needs 77 to 96 MB.
- **Pauses with a backlog:** with 1 CPU on amd64, both non-concurrent settings had runs with [a p99.9 of 18 ms or more](#p999-with-a-backlog). The highest p99.9 of the default was 3.4 ms. This did not happen on arm64 or with 4 CPUs. On arm64 with 1 CPU, their p99.9 was 13% to 15% lower than that of the default. The long pauses on amd64 weigh more here, because they are several times the normal p99.9.

With 1 CPU, .NET uses the Workstation collector even when the Server collector is linked, so the three Server settings differ only in concurrent collection.

## The glibc arena limit

`arena_max=1` limits glibc to one memory pool.

- **amd64:** no effect on memory, throughput or latency.
- **arm64:** saves 19 MB when idle with 1 CPU, and 31 MB with 4 CPUs. Without it, arm64 with 4 CPUs exceeds the provisional budgets for idle memory and for holding 100,000 messages. There is no clear difference in throughput or latency.

The image keeps the setting on both architectures, because it costs nothing on amd64.

## Results

Each cell is the median, with the lowest and highest value in brackets. MB is 1,000,000 bytes, and memory is the resident memory of the server process.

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
