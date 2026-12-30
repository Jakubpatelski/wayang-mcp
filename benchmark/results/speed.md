# Speed: does Wayang choose the fastest platform?

## With all three platforms

Allowed: java, spark, flink. Wayang ran on the platform with the lowest median in 4 of 12 cases.

| Rows | Query | Wayang ran on | Fastest | Same? | Time lost against the fastest | Planning alone | Within the noise? |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | Java Streams | java | yes | +202 ms (+2629%) | 304 ms | no |
| 10,000 | filter | Java Streams | java | yes | +218 ms (+3158%) | 309 ms | no |
| 10,000 | join | Java Streams | java | yes | +355 ms (+3319%) | 644 ms | no |
| 10,000 | 2 joins | Java Streams | java | yes | +634 ms (+4598%) | 1051 ms | no |
| 100,000 | group | Apache Flink + Java Streams | java | no | +654 ms (+1852%) | 303 ms | no |
| 100,000 | filter | Apache Flink + Java Streams | java | no | +658 ms (+2980%) | 308 ms | no |
| 100,000 | join | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +854 ms (+1955%) | 642 ms | no |
| 100,000 | 2 joins | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +1105 ms (+2020%) | 1042 ms | no |
| 1,000,000 | group | Apache Flink + Java Streams | spark | no | +2055 ms (+669%) | 336 ms | no |
| 1,000,000 | filter | Apache Flink + Java Streams | spark | no | +2001 ms (+1014%) | 352 ms | no |
| 1,000,000 | join | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +2216 ms (+570%) | 691 ms | no |
| 1,000,000 | 2 joins | Apache Flink + Java Streams / Java Streams + Apache Flink | java | no | +2528 ms (+531%) | 1134 ms | no |

## Without Flink (what demo/catalog.json allows)

Allowed: java, spark. Wayang ran on the platform with the lowest median in 10 of 12 cases.

| Rows | Query | Wayang ran on | Fastest | Same? | Time lost against the fastest | Planning alone | Within the noise? |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | Java Streams | java | yes | +7 ms (+95%) | 15 ms | no |
| 10,000 | filter | Java Streams | java | yes | +8 ms (+119%) | 14 ms | no |
| 10,000 | join | Java Streams | java | yes | +14 ms (+130%) | 24 ms | no |
| 10,000 | 2 joins | Java Streams | java | yes | +24 ms (+171%) | 38 ms | no |
| 100,000 | group | Java Streams | java | yes | +8 ms (+23%) | 13 ms | no |
| 100,000 | filter | Java Streams | java | yes | +8 ms (+38%) | 13 ms | yes |
| 100,000 | join | Java Streams | java | yes | +16 ms (+35%) | 24 ms | no |
| 100,000 | 2 joins | Java Streams | java | yes | +22 ms (+41%) | 38 ms | no |
| 1,000,000 | group | Java Streams | spark | no | +10 ms (+3%) | 13 ms | yes |
| 1,000,000 | filter | Java Streams | spark | no | -10 ms (-5%) | 13 ms | yes |
| 1,000,000 | join | Java Streams | java | yes | -1 ms (-0%) | 23 ms | yes |
| 1,000,000 | 2 joins | Java Streams | java | yes | +15 ms (+3%) | 39 ms | yes |

"A + B" means that one query ran partly on A and partly on B. "Time lost" is the whole difference for the user:
a slower platform, moving data between platforms, and planning. "Planning alone" is the time of
`explain_query`, which plans without running. It is only an indication: it can be more than the planning inside a query.
"Within the noise": every setting was started 3 times. If the medians of those starts overlap for the two
settings, this benchmark cannot tell them apart.

## Times in ms: median (middle half of the runs)

| Rows | Query | java | spark | flink | wayang | wayang without flink |
| --- | --- | --- | --- | --- | --- | --- |
| 10,000 | group | 8 (7–8) | 80 (75–84) | 367 (365–377) | 210 (190–221) | 15 (14–16) |
| 10,000 | filter | 7 (6–7) | 82 (70–85) | 361 (352–372) | 225 (194–260) | 15 (14–15) |
| 10,000 | join | 11 (10–12) | 118 (106–127) | 388 (387–389) | 366 (342–473) | 25 (24–26) |
| 10,000 | 2 joins | 14 (13–14) | 154 (153–166) | 416 (406–426) | 648 (590–701) | 37 (37–38) |
| 100,000 | group | 35 (34–42) | 100 (93–108) | 414 (404–422) | 689 (666–731) | 44 (43–46) |
| 100,000 | filter | 22 (21–32) | 84 (80–93) | 371 (353–373) | 681 (664–698) | 31 (29–31) |
| 100,000 | join | 44 (43–52) | 168 (157–170) | 470 (454–483) | 898 (883–952) | 59 (59–60) |
| 100,000 | 2 joins | 55 (53–63) | 263 (253–276) | 569 (533–586) | 1160 (1050–1210) | 77 (76–79) |
| 1,000,000 | group | 320 (314–378) | 307 (289–326) | 962 (891–1043) | 2362 (2329–2419) | 317 (313–329) |
| 1,000,000 | filter | 216 (185–287) | 197 (184–200) | 459 (446–468) | 2198 (2105–2213) | 187 (185–193) |
| 1,000,000 | join | 389 (378–448) | 725 (717–769) | 1259 (1206–1359) | 2604 (2494–2690) | 388 (385–404) |
| 1,000,000 | 2 joins | 476 (475–541) | 1563 (1539–1662) | 1688 (1621–1759) | 3004 (2834–3063) | 491 (488–513) |

Measured in the MCP client, so this is what a user waits for. Every answer was equal to the answer of plain Python.

## First query after start-up, in ms (not included above)

| Setting | Median | Lowest–highest |
| --- | --- | --- |
| java | 192 | 124–703 |
| spark | 1407 | 1128–3171 |
| flink | 1315 | 1199–3690 |
| wayang | 1967 | 204–4151 |
| wayang without flink | 234 | 168–635 |

This is one random query on any of the sizes. Spark starts its own services during that query.

## How it was measured

- Date: 2026-12-30
- Machine: Apple M5, 10 cores, 16 GB memory, macOS-26.5-arm64-arm-64bit-Mach-O
- Java: openjdk version "17.0.4.1" 2022-08-12; Python 3.14.6
- Wayang 1.2.0, Spark 3.5.8, Flink 1.20.0
- One engine at a time. For each size, 3 rounds; each round starts every setting once, in random order.
- Per start: 3 runs of each query are thrown away, then 3 runs of each are measured, in random order (seed 1).
- System load during the run (1-minute average; 1 = one busy core, and our own queries count too): 2.3 to 9.0.
- The whole run took 11.1 minutes.

