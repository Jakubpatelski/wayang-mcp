# Speed: does Wayang choose the fastest platform?

> **Preliminary.** Other programs were using this machine during the run, so these times must be measured again on a quiet machine.

## With all three platforms

Allowed: java, spark, flink. Wayang ran on the platform with the lowest median in 4 of 8 cases.

| Rows | Query | Wayang ran on | Fastest | Same? | Time lost against the fastest | Planning alone | Within the noise? |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | Java Streams | java | yes | +196 ms (+2358%) | 304 ms | unknown |
| 10,000 | filter | Java Streams | java | yes | +189 ms (+2997%) | 310 ms | unknown |
| 10,000 | join | Java Streams | java | yes | +366 ms (+3550%) | 643 ms | unknown |
| 10,000 | 2 joins | Java Streams | java | yes | +686 ms (+5005%) | 1061 ms | unknown |
| 1,000,000 | group | Apache Flink + Java Streams | spark | no | +1985 ms (+730%) | 323 ms | unknown |
| 1,000,000 | filter | Apache Flink + Java Streams | spark | no | +1915 ms (+1077%) | 331 ms | unknown |
| 1,000,000 | join | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +2085 ms (+543%) | 684 ms | unknown |
| 1,000,000 | 2 joins | Java Streams + Apache Flink | java | no | +2431 ms (+509%) | 1132 ms | unknown |

## Without Flink (what demo/catalog.json allows)

Allowed: java, spark. Wayang ran on the platform with the lowest median in 6 of 8 cases.

| Rows | Query | Wayang ran on | Fastest | Same? | Time lost against the fastest | Planning alone | Within the noise? |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | Java Streams | java | yes | +7 ms (+82%) | 14 ms | unknown |
| 10,000 | filter | Java Streams | java | yes | +8 ms (+129%) | 12 ms | unknown |
| 10,000 | join | Java Streams | java | yes | +16 ms (+155%) | 25 ms | unknown |
| 10,000 | 2 joins | Java Streams | java | yes | +26 ms (+188%) | 37 ms | unknown |
| 1,000,000 | group | Java Streams | spark | no | +55 ms (+20%) | 14 ms | unknown |
| 1,000,000 | filter | Java Streams | spark | no | +17 ms (+10%) | 13 ms | unknown |
| 1,000,000 | join | Java Streams | java | yes | +18 ms (+5%) | 23 ms | unknown |
| 1,000,000 | 2 joins | Java Streams | java | yes | +29 ms (+6%) | 41 ms | unknown |

"A + B" means that one query ran partly on A and partly on B. "Time lost" is the whole difference for the user:
a slower platform, moving data between platforms, and planning. "Planning alone" is the time of
`explain_query`, which plans without running. It is only an indication: it can be more than the planning inside a query.
"Within the noise": every setting was started 1 times. If the medians of those starts overlap for the two
settings, this benchmark cannot tell them apart.

## Times in ms: median (middle half of the runs)

| Rows | Query | java | spark | flink | wayang | wayang without flink |
| --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | 8 (8–8) | 95 (93–95) | 374 (361–379) | 204 (198–207) | 15 (15–16) |
| 10,000 | filter | 6 (6–7) | 78 (75–89) | 358 (357–371) | 195 (174–228) | 14 (14–15) |
| 10,000 | join | 10 (10–12) | 132 (127–133) | 412 (409–413) | 376 (335–426) | 26 (26–28) |
| 10,000 | 2 joins | 14 (13–14) | 148 (140–154) | 437 (433–440) | 699 (619–742) | 39 (38–41) |
| 1,000,000 | group | 319 (318–319) | 272 (266–273) | 1010 (999–1464) | 2257 (2229–2270) | 327 (327–328) |
| 1,000,000 | filter | 212 (211–212) | 178 (174–183) | 476 (467–510) | 2092 (2064–2142) | 195 (194–196) |
| 1,000,000 | join | 384 (384–384) | 696 (684–711) | 1406 (1305–1478) | 2468 (2456–2547) | 402 (401–403) |
| 1,000,000 | 2 joins | 478 (477–480) | 1549 (1542–1570) | 1632 (1623–1767) | 2909 (2900–2966) | 507 (506–507) |

Measured in the MCP client, so this is what a user waits for. Every answer was equal to the answer of plain Python.

## First query after start-up, in ms (not included above)

| Setting | Median | Lowest–highest |
| --- | --- | --- |
| java | 419 | 128–710 |
| spark | 1493 | 1451–1535 |
| flink | 1945 | 1332–2557 |
| wayang | 2443 | 220–4666 |
| wayang without flink | 414 | 167–660 |

This is one random query on any of the sizes. Spark starts its own services during that query.

## How it was measured

- Date: 2026-12-30
- Machine: Apple M5, 10 cores, 16 GB memory, macOS-26.5-arm64-arm-64bit-Mach-O
- Java: openjdk version "17.0.4.1" 2022-08-12; Python 3.14.6
- Wayang 1.2.0, Spark 3.5.8, Flink 1.20.0
- One engine at a time. For each size, 1 rounds; each round starts every setting once, in random order.
- Per start: 3 runs of each query are thrown away, then 3 runs of each are measured, in random order (seed 1).
- System load during the run (1-minute average; 1 = one busy core, and our own queries count too): 4.1 to 6.7.
- The whole run took 2.9 minutes.

