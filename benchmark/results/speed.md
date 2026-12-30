# Speed: does Wayang choose the fastest platform?

> **Preliminary.** Other programs were using this machine during the run, so these times must be measured again on a quiet machine.

## With all three platforms

Allowed: java, spark, flink. Wayang ran on the platform with the lowest median in 4 of 12 cases.

| Rows | Query | Wayang ran on | Fastest | Same? | Time lost against the fastest | Planning alone | Within the noise? |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | Java Streams | java | yes | +102 ms (+1343%) | 163 ms | no |
| 10,000 | filter | Java Streams | java | yes | +116 ms (+1520%) | 165 ms | no |
| 10,000 | join | Java Streams | java | yes | +180 ms (+1592%) | 353 ms | no |
| 10,000 | 2 joins | Java Streams | java | yes | +332 ms (+2320%) | 547 ms | no |
| 100,000 | group | Apache Flink + Java Streams | java | no | +590 ms (+1740%) | 181 ms | no |
| 100,000 | filter | Apache Flink + Java Streams | java | no | +611 ms (+2667%) | 175 ms | no |
| 100,000 | join | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +698 ms (+1631%) | 383 ms | no |
| 100,000 | 2 joins | Java Streams + Apache Flink | java | no | +1908 ms (+3420%) | 612 ms | no |
| 1,000,000 | group | Apache Flink + Java Streams | java | no | +687 ms (+275%) | 168 ms | no |
| 1,000,000 | filter | Apache Flink + Java Streams | spark | no | +377 ms (+242%) | 169 ms | no |
| 1,000,000 | join | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +1108 ms (+363%) | 345 ms | no |
| 1,000,000 | 2 joins | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +1656 ms (+417%) | 558 ms | no |

## Without Flink (what demo/catalog.json allows)

Allowed: java, spark. Wayang ran on the platform with the lowest median in 11 of 12 cases.

| Rows | Query | Wayang ran on | Fastest | Same? | Time lost against the fastest | Planning alone | Within the noise? |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | Java Streams | java | yes | +7 ms (+87%) | 12 ms | no |
| 10,000 | filter | Java Streams | java | yes | +6 ms (+78%) | 12 ms | no |
| 10,000 | join | Java Streams | java | yes | +14 ms (+120%) | 18 ms | no |
| 10,000 | 2 joins | Java Streams | java | yes | +17 ms (+119%) | 27 ms | no |
| 100,000 | group | Java Streams | java | yes | +2 ms (+6%) | 9 ms | yes |
| 100,000 | filter | Java Streams | java | yes | +3 ms (+11%) | 9 ms | yes |
| 100,000 | join | Java Streams | java | yes | +8 ms (+18%) | 17 ms | no |
| 100,000 | 2 joins | Java Streams | java | yes | +10 ms (+17%) | 23 ms | yes |
| 1,000,000 | group | Java Streams | java | yes | +11 ms (+4%) | 9 ms | yes |
| 1,000,000 | filter | Java Streams | spark | no | +13 ms (+9%) | 9 ms | yes |
| 1,000,000 | join | Java Streams | java | yes | +23 ms (+8%) | 15 ms | no |
| 1,000,000 | 2 joins | Java Streams | java | yes | +26 ms (+7%) | 22 ms | no |

"A + B" means that one query ran partly on A and partly on B. "Time lost" is the whole difference for the user:
a slower platform, moving data between platforms, and planning. "Planning alone" is the time of
`explain_query`, which plans without running. It is only an indication: it can be more than the planning inside a query.
"Within the noise": every setting was started 3 times. If the medians of those starts overlap for the two
settings, this benchmark cannot tell them apart.

## Times in ms: median (middle half of the runs)

| Rows | Query | java | spark | flink | wayang | wayang without flink |
| --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | 8 (7–9) | 82 (77–91) | 414 (367–444) | 110 (100–127) | 14 (14–16) |
| 10,000 | filter | 8 (7–9) | 78 (72–84) | 393 (379–404) | 123 (103–135) | 14 (13–14) |
| 10,000 | join | 11 (10–12) | 124 (120–127) | 436 (402–471) | 191 (188–262) | 25 (23–26) |
| 10,000 | 2 joins | 14 (14–14) | 172 (163–176) | 490 (408–504) | 346 (310–402) | 31 (31–36) |
| 100,000 | group | 34 (29–36) | 107 (101–113) | 439 (421–463) | 624 (598–633) | 36 (35–38) |
| 100,000 | filter | 23 (21–25) | 79 (77–89) | 392 (372–401) | 634 (592–671) | 26 (25–26) |
| 100,000 | join | 43 (41–45) | 158 (144–178) | 497 (454–515) | 741 (665–904) | 51 (46–53) |
| 100,000 | 2 joins | 56 (53–60) | 263 (258–286) | 631 (597–666) | 1964 (1914–2086) | 66 (62–67) |
| 1,000,000 | group | 250 (249–269) | 260 (242–262) | 853 (754–881) | 937 (898–987) | 261 (254–262) |
| 1,000,000 | filter | 166 (164–178) | 156 (155–165) | 442 (418–467) | 533 (519–577) | 169 (168–170) |
| 1,000,000 | join | 305 (303–315) | 680 (675–730) | 1159 (1087–1225) | 1413 (1338–1432) | 328 (327–329) |
| 1,000,000 | 2 joins | 397 (395–401) | 1519 (1490–1623) | 1535 (1451–1644) | 2053 (1863–2113) | 423 (422–424) |

Measured in the MCP client, so this is what a user waits for. Every answer was equal to the answer of plain Python.

## First query after start-up, in ms (not included above)

| Setting | Median | Lowest–highest |
| --- | --- | --- |
| java | 241 | 126–628 |
| spark | 1608 | 1162–2978 |
| flink | 1878 | 1256–3928 |
| wayang | 1884 | 188–3932 |
| wayang without flink | 226 | 144–579 |

This is one random query on any of the sizes. Spark starts its own services during that query.

## How it was measured

- Date: 2026-12-30
- Machine: Apple M5, 10 cores, 16 GB memory, macOS-26.5-arm64-arm-64bit-Mach-O
- Java: openjdk version "17.0.4.1" 2022-08-12; Python 3.14.6
- Wayang 1.2.0, Spark 3.5.8, Flink 1.20.0
- One engine at a time. For each size, 3 rounds; each round starts every setting once, in random order.
- Per start: 3 runs of each query are thrown away, then 3 runs of each are measured, in random order (seed 1).
- System load during the run (1-minute average; 1 = one busy core, and our own queries count too): 4.1 to 13.7.
- The whole run took 10.3 minutes.

