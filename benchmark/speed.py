"""Does Wayang choose the fastest platform, and how much time is lost when it does not?

Run: python benchmark/speed.py           (a few minutes)
     python benchmark/speed.py --long    (also 5 million rows, and more repeats)
"""
import argparse
import asyncio
import os
import random
import statistics
import tempfile
import time
from collections import defaultdict
from pathlib import Path

from common import JOIN, employees, machine, make_catalog, make_data, save, server, table

ALL = ("java", "spark", "flink")
# Name of the setting -> the platforms the catalog allows. In the last two Wayang may choose.
CHOICES = {"wayang": ALL, "wayang without flink": ("java", "spark")}
SETTINGS = {"java": ("java",), "spark": ("spark",), "flink": ("flink",), **CHOICES}
LOG = Path(__file__).with_name("speed.log")
RESULT = [{"fn": "count"}, {"fn": "avg", "column": "salary"}]
QUERIES = {
    "group": {"dataset": "employees", "group_by": ["city"], "aggregates": RESULT},
    "filter": {"dataset": "employees", "aggregates": RESULT, "filters": [
        {"column": "city", "op": "eq", "value": "Odense"}, {"column": "hire_year", "op": "ge", "value": 2024}]},
    "join": {"dataset": "employees", "join": JOIN, "group_by": ["departments.name"], "aggregates": RESULT},
    "2 joins": {"dataset": "employees", "group_by": ["departments.name", "cities.region"], "aggregates": RESULT,
                "joins": [JOIN, {"dataset": "cities", "left_column": "city", "right_column": "name"}]},
}
REGIONS = {"Copenhagen": "East", "Odense": "Middle", "Aarhus": "West"}


def add_cities(folder):
    """A second lookup dataset, for the query with two joins."""
    lines = ["name,region", *(f"{city},{region}" for city, region in REGIONS.items())]
    Path(folder, "data/cities.csv").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return {"name": "cities", "path": "data/cities.csv", "columns": [
        {"name": "name", "access": "key", "unique": True}, {"name": "region", "access": "public"}]}


def truth(folder):
    """The answers according to plain Python, in the form {query: {group columns: (count, average)}}."""
    salaries = {name: defaultdict(list) for name in QUERIES}
    for e in employees(folder):
        salaries["group"][e["city"],].append(e["salary"])
        salaries["join"][e["department"],].append(e["salary"])
        salaries["2 joins"][e["department"], REGIONS[e["city"]]].append(e["salary"])
        if e["city"] == "Odense" and e["hire_year"] >= 2024:
            salaries["filter"][()].append(e["salary"])
    answers = {}
    for name, groups in salaries.items():
        answers[name] = {}
        for key, values in groups.items():
            known = [v for v in values if v is not None]
            if len(values) >= 5:  # smaller groups are left out by the privacy rule
                answers[name][key] = (len(values), sum(known) / len(known))
    return answers


def check(reply, expected, where):
    """An error text if the answer is wrong. The last two columns are the results, the ones before are the group."""
    got = {tuple(row[:-2]): row[-2:] for row in reply["rows"]}
    same = got.keys() == expected.keys() and all(
        got[k][0] == expected[k][0] and abs(got[k][1] - expected[k][1]) < 0.011 for k in got)
    return None if same else f"Wrong answer from {where}: {got}, expected {expected}"


async def one_engine(folder, setting, size, start, args, expected, log):
    """Start one engine, warm it up, measure, and stop it again."""
    rows, problem = [], None
    catalog = make_catalog(folder, f"{setting}.json", platforms=SETTINGS[setting], extra=[add_cities(folder)])
    async with server(catalog, log) as ask:
        for phase, repeats in (("warmup", args.warmup), ("measured", args.repeats)):
            order = list(QUERIES) * repeats
            random.shuffle(order)  # so that no query always profits from the one before it
            for i, name in enumerate(order):
                began = time.perf_counter()
                reply, error = await ask(QUERIES[name])
                total = (time.perf_counter() - began) * 1000
                where = f"{setting}, {size} rows, query '{name}'"
                problem = f"{where}: {error}" if error else check(reply, expected[name], where)
                if problem:
                    break
                rows.append({"rows": size, "setting": setting, "query": name, "start": start,
                             "phase": "first" if phase == "warmup" and i == 0 else phase,
                             "wayang_ms": reply["wayang_ms"], "total_ms": round(total, 1),
                             "ran_on": " + ".join(reply["platforms_used"]),
                             "load": round(os.getloadavg()[0], 1) if hasattr(os, "getloadavg") else ""})
            if problem:
                break
        if not problem:
            for name in list(QUERIES) * args.repeats:  # how long does Wayang think, before it runs anything?
                began = time.perf_counter()
                _, problem = await ask(QUERIES[name], "explain_query")
                rows.append({"rows": size, "setting": setting, "query": name, "start": start, "phase": "planning only",
                             "wayang_ms": "", "total_ms": round((time.perf_counter() - began) * 1000, 1),
                             "ran_on": "", "load": ""})
    if problem:
        raise SystemExit(f"{problem}\nThe reason is in {LOG}")
    return rows


def summarise(rows, args, minutes):
    measured = defaultdict(list)   # (size, query, setting) -> every measured time
    per_start = defaultdict(lambda: defaultdict(list))  # the same, but separately for each engine start
    ran_on = defaultdict(set)
    planning = defaultdict(list)
    for r in rows:
        if r["phase"] == "planning only":
            planning[r["rows"], r["query"], r["setting"]].append(r["total_ms"])
        if r["phase"] == "measured":
            key = (r["rows"], r["query"], r["setting"])
            measured[key].append(r["total_ms"])
            per_start[key][r["start"]].append(r["total_ms"])
            ran_on[key].add(r["ran_on"])

    def cell(key):
        q1, mid, q3 = statistics.quantiles(measured[key], n=4, method="inclusive")
        return f"{mid:.0f} ({q1:.0f}–{q3:.0f})"

    def spread(key):
        """Lowest and highest median over the engine starts. If two of these overlap, we call it a tie."""
        medians = [statistics.median(v) for v in per_start[key].values()]
        return min(medians), max(medians)

    times, verdicts = [], {}
    cases = [(size, q) for size in args.sizes for q in QUERIES]
    for size, q in cases:
        times.append([f"{size:,}", q, *(cell((size, q, s)) for s in SETTINGS)])
    for choice, allowed in CHOICES.items():
        right, lines = 0, []
        for size, q in cases:
            middle = {s: statistics.median(measured[size, q, s]) for s in SETTINGS}
            fastest = min(allowed, key=middle.get)
            chosen = ran_on[size, q, choice]
            lost = middle[choice] - middle[fastest]
            (low, high), (low2, high2) = spread((size, q, choice)), spread((size, q, fastest))
            tie = low <= high2 and low2 <= high
            right += chosen == ran_on[size, q, fastest]
            lines.append([f"{size:,}", q, " / ".join(sorted(chosen)), fastest,
                          "yes" if chosen == ran_on[size, q, fastest] else "no",
                          f"{lost:+.0f} ms ({lost / middle[fastest]:+.0%})",
                          f"{statistics.median(planning[size, q, choice]):.0f} ms",
                          "unknown" if args.starts < 2 else "yes" if tie else "no"])
        verdicts[choice] = f"""Allowed: {", ".join(allowed)}. Wayang ran on the platform with the lowest median in {right} of {len(cases)} cases.

{table(["Rows", "Query", "Wayang ran on", "Fastest", "Same?", "Time lost against the fastest", "Planning alone", "Within the noise?"], lines)}"""

    first = []
    for s in SETTINGS:
        values = [r["total_ms"] for r in rows if r["phase"] == "first" and r["setting"] == s]
        first.append([s, f"{statistics.median(values):.0f}", f"{min(values):.0f}–{max(values):.0f}"])
    loads = [r["load"] for r in rows if r["load"] != ""]
    load = f"{min(loads)} to {max(loads)}" if loads else "unknown"
    note = "" if args.quiet else ("\n> **Preliminary.** Other programs were using this machine during the run, so "
                                  "these times must be measured again on a quiet machine.\n")
    return f"""# Speed: does Wayang choose the fastest platform?
{note}
## With all three platforms

{verdicts["wayang"]}

## Without Flink (what demo/catalog.json allows)

{verdicts["wayang without flink"]}

"A + B" means that one query ran partly on A and partly on B. "Time lost" is the whole difference for the user:
a slower platform, moving data between platforms, and planning. "Planning alone" is the time of
`explain_query`, which plans without running. It is only an indication: it can be more than the planning inside a query.
"Within the noise": every setting was started {args.starts} times. If the medians of those starts overlap for the two
settings, this benchmark cannot tell them apart.

## Times in ms: median (middle half of the runs)

{table(["Rows", "Query", *SETTINGS], times)}

Measured in the MCP client, so this is what a user waits for. Every answer was equal to the answer of plain Python.

## First query after start-up, in ms (not included above)

{table(["Setting", "Median", "Lowest–highest"], first)}

This is one random query on any of the sizes. Spark starts its own services during that query.

## How it was measured

{chr(10).join(machine())}
- One engine at a time. For each size, {args.starts} rounds; each round starts every setting once, in random order.
- Per start: {args.warmup} runs of each query are thrown away, then {args.repeats} runs of each are measured, in random order (seed {args.seed}).
- System load during the run (1-minute average; 1 = one busy core, and our own queries count too): {load}.
- The whole run took {minutes:.1f} minutes.
"""


async def main(args):
    random.seed(args.seed)
    began = time.time()
    rows = []
    with tempfile.TemporaryDirectory() as tmp, open(LOG, "w") as log:
        for size in args.sizes:
            folder = Path(tmp, str(size))
            make_data(folder, size)
            expected = truth(folder)
            for start in range(1, args.starts + 1):
                settings = list(SETTINGS)
                random.shuffle(settings)  # so that a busy moment does not always hit the same platform
                for setting in settings:
                    rows += await one_engine(folder, setting, size, start, args, expected, log)
                    print(f"{size:>9,} rows, round {start}, {setting}: done after {time.time() - began:.0f} s", flush=True)
            for file in folder.rglob("*.csv"):
                file.unlink()  # the large files are not needed any more
    save("speed", rows, summarise(rows, args, (time.time() - began) / 60))


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--long", action="store_true", help="also 5 million rows, and more repeats")
    p.add_argument("--sizes", type=int, nargs="+", help="numbers of rows")
    p.add_argument("--starts", type=int, help="how often each setting is started per size")
    p.add_argument("--repeats", type=int, help="measured runs of each query per start")
    p.add_argument("--warmup", type=int, help="runs of each query that are thrown away per start")
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--quiet", action="store_true", help="nothing else was running: leave out the 'preliminary' warning")
    a = p.parse_args()
    a.sizes = a.sizes or [10_000, 100_000, 1_000_000] + ([5_000_000] if a.long else [])
    a.starts = a.starts or (5 if a.long else 3)
    a.repeats = a.repeats or (10 if a.long else 3)
    a.warmup = a.warmup or (5 if a.long else 3)
    asyncio.run(main(a))
