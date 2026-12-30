# Speed: does Wayang choose the fastest platform?

> **Preliminary.** Other programs were using this machine during the run, so these times must be measured again on a quiet machine.

## With all three platforms

Allowed: java, spark, flink. Wayang ran on the platform with the lowest median in 4 of 12 cases.

| Rows | Query | Wayang ran on | Fastest | Same? | Time lost against the fastest | Planning alone | Within the noise? |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | Java Streams | java | yes | +198 ms (+2149%) | 303 ms | no |
| 10,000 | filter | Java Streams | java | yes | +218 ms (+3025%) | 310 ms | no |
| 10,000 | join | Java Streams | java | yes | +350 ms (+3154%) | 642 ms | no |
| 10,000 | 2 joins | Java Streams | java | yes | +631 ms (+4262%) | 1046 ms | no |
| 100,000 | group | Apache Flink + Java Streams | java | no | +655 ms (+1910%) | 303 ms | no |
| 100,000 | filter | Apache Flink + Java Streams | java | no | +680 ms (+3078%) | 309 ms | no |
| 100,000 | join | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +903 ms (+2085%) | 639 ms | no |
| 100,000 | 2 joins | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +1143 ms (+2052%) | 1042 ms | no |
| 1,000,000 | group | Apache Flink + Java Streams | spark | no | +1994 ms (+675%) | 327 ms | no |
| 1,000,000 | filter | Apache Flink + Java Streams | spark | no | +1919 ms (+990%) | 332 ms | no |
| 1,000,000 | join | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +2206 ms (+591%) | 693 ms | no |
| 1,000,000 | 2 joins | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +2422 ms (+522%) | 1123 ms | no |

## Without Flink (what demo/catalog.json allows)

Allowed: java, spark. Wayang ran on the platform with the lowest median in 10 of 12 cases.

| Rows | Query | Wayang ran on | Fastest | Same? | Time lost against the fastest | Planning alone | Within the noise? |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | Java Streams | java | yes | +6 ms (+67%) | 14 ms | no |
| 10,000 | filter | Java Streams | java | yes | +8 ms (+106%) | 14 ms | no |
| 10,000 | join | Java Streams | java | yes | +13 ms (+120%) | 24 ms | no |
| 10,000 | 2 joins | Java Streams | java | yes | +22 ms (+149%) | 37 ms | no |
| 100,000 | group | Java Streams | java | yes | +8 ms (+24%) | 13 ms | no |
| 100,000 | filter | Java Streams | java | yes | +8 ms (+38%) | 13 ms | no |
| 100,000 | join | Java Streams | java | yes | +14 ms (+33%) | 24 ms | no |
| 100,000 | 2 joins | Java Streams | java | yes | +23 ms (+41%) | 38 ms | no |
| 1,000,000 | group | Java Streams | spark | no | +26 ms (+9%) | 13 ms | no |
| 1,000,000 | filter | Java Streams | spark | no | +0 ms (+0%) | 13 ms | yes |
| 1,000,000 | join | Java Streams | java | yes | +30 ms (+8%) | 24 ms | no |
| 1,000,000 | 2 joins | Java Streams | java | yes | +40 ms (+9%) | 41 ms | no |

"A + B" means that one query ran partly on A and partly on B. "Time lost" is the whole difference for the user:
a slower platform, moving data between platforms, and planning. "Planning alone" is the time of
`explain_query`, which plans without running. It is only an indication: it can be more than the planning inside a query.
"Within the noise": every setting was started 3 times. If the medians of those starts overlap for the two
settings, this benchmark cannot tell them apart.

## Times in ms: median (middle half of the runs)

| Rows | Query | java | spark | flink | wayang | wayang without flink |
| --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | 9 (9–9) | 90 (77–94) | 367 (364–369) | 207 (187–221) | 15 (15–17) |
| 10,000 | filter | 7 (7–8) | 86 (76–92) | 370 (369–382) | 225 (192–259) | 15 (14–16) |
| 10,000 | join | 11 (10–12) | 106 (102–113) | 395 (385–405) | 361 (343–473) | 24 (24–25) |
| 10,000 | 2 joins | 15 (13–16) | 152 (141–163) | 422 (412–428) | 646 (588–687) | 37 (37–38) |
| 100,000 | group | 34 (34–36) | 100 (98–111) | 423 (418–425) | 690 (672–732) | 42 (41–44) |
| 100,000 | filter | 22 (22–22) | 87 (82–95) | 367 (356–376) | 702 (669–708) | 30 (29–31) |
| 100,000 | join | 43 (43–44) | 172 (162–173) | 472 (466–476) | 946 (874–952) | 58 (57–60) |
| 100,000 | 2 joins | 56 (54–57) | 261 (250–272) | 588 (575–602) | 1199 (1069–1222) | 79 (75–80) |
| 1,000,000 | group | 298 (296–307) | 295 (292–305) | 898 (852–910) | 2290 (2184–2313) | 321 (313–324) |
| 1,000,000 | filter | 196 (181–202) | 194 (191–199) | 447 (436–500) | 2113 (2012–2131) | 194 (189–219) |
| 1,000,000 | join | 374 (362–377) | 722 (707–751) | 1225 (1159–1235) | 2579 (2424–2598) | 404 (388–405) |
| 1,000,000 | 2 joins | 464 (452–465) | 1563 (1526–1582) | 1614 (1553–1631) | 2886 (2750–2976) | 504 (497–510) |

Measured in the MCP client, so this is what a user waits for. Every answer was equal to the answer of plain Python.

## First query after start-up, in ms (not included above)

| Setting | Median | Lowest–highest |
| --- | --- | --- |
| java | 197 | 126–640 |
| spark | 1482 | 1156–3068 |
| flink | 1406 | 1126–3788 |
| wayang | 1928 | 206–3731 |
| wayang without flink | 216 | 162–642 |

This is one random query on any of the sizes. Spark starts its own services during that query.

## How it was measured

- Date: 2026-12-30
- Machine: Apple M5, 10 cores, 16 GB memory, macOS-26.5-arm64-arm-64bit-Mach-O
- Java: openjdk version "17.0.4.1" 2022-08-12; Python 3.14.6
- Wayang 1.2.0, Spark 3.5.8, Flink 1.20.0
- One engine at a time. For each size, 3 rounds; each round starts every setting once, in random order.
- Per start: 3 runs of each query are thrown away, then 3 runs of each are measured, in random order (seed 1).
- System load during the run (1-minute average; 1 = one busy core, and our own queries count too): 3.0 to 6.6.
- The whole run took 10.9 minutes.

