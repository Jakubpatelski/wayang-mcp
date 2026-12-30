"""End-to-end check of several joins, buckets, trends and clustering, compared with plain Python.

Needs WAYANG_MCP_CLASSPATH. Run: python tests/test_analysis.py [java] [spark] [java,spark]
"""
import asyncio
import csv
import json
import os
import random
import subprocess
import sys
import tempfile
from collections import Counter, defaultdict
from fractions import Fraction
from pathlib import Path

from mcp import Client, StdioServerParameters

ROOT = Path(__file__).resolve().parent.parent
COUNT = {"fn": "count"}
TO_SHOP = {"dataset": "shops", "left_column": "shop", "right_column": "id"}
TO_REGION = {"dataset": "regions", "left_column": "shops.region", "right_column": "id"}
TO_JOB = {"dataset": "jobs", "left_column": "job", "right_column": "id"}


def column(name, access=None, number=False, **more):
    return {"name": name, **({"access": access} if access else {}), **({"type": "number"} if number else {}), **more}


def write(folder, name, rows):
    with open(Path(folder, f"{name}.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, rows[0].keys())
        w.writeheader()
        w.writerows(rows)


def make_data(folder):
    """staff -> shops -> regions is a chain; staff -> jobs makes it a star too."""
    rnd = random.Random(1)
    regions = [{"id": "R1", "name": "North", "tax": 10}, {"id": "R2", "name": "South", "tax": 20},
               {"id": "R3", "name": "Island", "tax": 30}]
    shops = [{"id": f"S{i}", "region": f"R{i % 2 + 1}", "size": 10 * i, "rent": 1000 + i} for i in range(6)]
    shops += [{"id": "S8", "region": "R3", "size": 5, "rent": 1}, {"id": "S9", "region": "", "size": 5, "rent": 1}]
    jobs = [{"id": "J1", "title": "Clerk"}, {"id": "J2", "title": "Manager"}]
    staff = []
    for i in range(1500):
        year = rnd.randint(2019, 2024)
        staff.append({
            "id": f"P{i}", "shop": rnd.choice(["S0", "S1", "S2", "S3", "S4", "S5", "S9", "S77", ""]),
            "job": rnd.choice(["J1", "J2"]), "age": rnd.randint(18, 69), "score": rnd.randint(-30, 30) / 10,
            "start": f"{year}-{rnd.randint(1, 12):02}-{rnd.randint(1, 28):02}{rnd.choice(['', 'T10:00:00', ' 23:59'])}",
            "secret_date": "2020-01-01", "pay": rnd.choice(["", 1000 + 100 * (year - 2019) + rnd.randint(0, 50)])})
    # Too few people: 3 on the island, 3 who started in 2017. 2018 has nobody, so it is a gap in the trend.
    for i in range(3):
        staff.append({**staff[0], "id": f"T{i}", "shop": "S8", "start": "2020-05-05", "pay": 5000})
        staff.append({**staff[0], "id": f"U{i}", "shop": "S0", "start": "2017-05-05", "pay": 9000})
    for i in range(6):
        staff.append({**staff[0], "id": f"V{i}", "shop": "S0", "start": "2015-12-31", "pay": 700 + i})
        staff.append({**staff[0], "id": f"W{i}", "shop": "S0", "start": ["2020-13-01", "soon", ""][i % 3], "pay": 1})
    for name, rows in (("regions", regions), ("shops", shops), ("jobs", jobs), ("staff", staff)):
        write(folder, name, rows)

    # Three clearly separated groups, plus 3 people far away. Income would drown visits if columns were not scaled.
    blobs = [(30, 2), (60, 2), (45, 9)]
    points = [{"id": f"C{i}", "income": blobs[i % 3][0] * 1000 + rnd.randint(-2000, 2000),
               "visits": round(blobs[i % 3][1] + rnd.uniform(-0.5, 0.5), 2), "blob": f"b{i % 3}", "debt": i}
              for i in range(600)]
    # One person with 40 rows is still one person, and must not become a group.
    few = [{"id": f"X{i % 3}", "income": 150_000 + i % 3, "visits": 30, "blob": "few", "debt": 7} for i in range(40)]
    missing = [{"id": f"M{i}", "income": "", "visits": 5, "blob": "b0", "debt": 1} for i in range(20)]
    write(folder, "customers", points + few + missing)
    return staff, {s["id"]: s for s in shops}, {r["id"]: r for r in regions}, {j["id"]: j for j in jobs}, points


CATALOG = {
    "policy": {"min_group_size": 5, "max_rows": 200},
    "features": ["clustering"],
    "datasets": [
        {"name": "staff", "path": "staff.csv", "subject": "id", "columns": [
            column("id"), column("shop", "key"), column("job", "key"), column("age", "public", True),
            column("score", "public", True), column("start", "public"), column("secret_date"),
            column("pay", "aggregate", True)]},
        {"name": "shops", "path": "shops.csv", "columns": [
            column("id", "key", unique=True), column("region", "key"), column("size", "public", True),
            column("rent", "aggregate", True)]},
        {"name": "regions", "path": "regions.csv", "columns": [
            column("id", "key", unique=True), column("name", "public"), column("tax")]},
        {"name": "jobs", "path": "jobs.csv", "columns": [column("id", "key", unique=True), column("title", "public")]},
        {"name": "customers", "path": "customers.csv", "subject": "id", "columns": [
            column("id"), column("income", "public", True), column("visits", "public", True),
            column("blob", "public"), column("debt", "aggregate", True)]},
        {"name": "rows", "path": "customers.csv", "columns": [  # no subject: every row is a person
            column("income", "public", True), column("visits", "public", True), column("blob", "public")]},
    ]}


def noise_catalog():
    """The same catalog with what noise mode requires: bounds, and which data is not about people."""
    bounds = {"pay": (0, 10_000), "debt": (0, 1000)}
    datasets = []
    for d in CATALOG["datasets"]:
        if d["name"] == "rows":  # customers.csv again, with another meaning: refused in noise mode on purpose
            continue
        if "subject" in d:
            columns = [{**c, **dict(zip(("lower", "upper"), bounds.get(c["name"], ())))} for c in d["columns"]]
            datasets.append({**d, "columns": columns})
        else:
            datasets.append({**d, "about_people": False})
    return {**CATALOG, "policy": {**CATALOG["policy"], "privacy": "noise"}, "datasets": datasets}


def average(values):
    return sum(values) / len(values)


def released(groups):
    """Plain Python version of the rules: at least 5 people per group, and 5 with a value for an average."""
    return {key: (len(pay), average([float(p) for p in pay if p != ""]) if sum(p != "" for p in pay) >= 5 else None)
            for key, pay in groups.items() if len(pay) >= 5}


def same(got, want):
    assert set(got) == set(want), (set(got) ^ set(want))
    for key, (count, avg) in want.items():
        assert got[key][0] == count, (key, got[key], count)
        assert (got[key][1] is None) == (avg is None) and (avg is None or abs(got[key][1] - avg) < 0.0051), key


def straight_line(points):
    """Least squares with exact fractions."""
    points = [(Fraction(x), Fraction(y)) for x, y in points]
    mx, my = average([x for x, _ in points]), average([y for _, y in points])
    return float(sum((x - mx) * (y - my) for x, y in points) / sum((x - mx) ** 2 for x, _ in points))


async def session(folder, catalog, work):
    Path(folder, "catalog.json").write_text(json.dumps(catalog))
    env = {**os.environ, "WAYANG_MCP_CATALOG": f"{folder}/catalog.json"}
    params = StdioServerParameters(command=sys.executable, args=[str(ROOT / "server/server.py")], env=env)
    async with Client(params) as client:
        async def call(tool, **query):
            r = await client.call_tool(tool, {"query": query})
            text = r.content[0].text
            return r.is_error, text if r.is_error else json.loads(text)

        async def ok(tool="run_query", **query):
            error, reply = await call(tool, **query)
            assert not error, reply
            return reply

        async def refused(expected, tool="run_query", **query):
            error, text = await call(tool, **query)
            assert error and expected in text, (expected, text)

        await work(client, ok, refused)


async def check(platforms):
    with tempfile.TemporaryDirectory() as folder:
        staff, shops, regions, jobs, points = make_data(folder)

        async def joins(client, ok, refused):
            # Chain and star in one query.
            want = defaultdict(list)
            for s in staff:
                region = regions.get(shops.get(s["shop"], {}).get("region"))
                if region:
                    want[region["name"], jobs[s["job"]]["title"]].append(s["pay"])
            q = dict(dataset="staff", joins=[TO_SHOP, TO_REGION, TO_JOB], group_by=["regions.name", "jobs.title"],
                     aggregates=[COUNT, {"fn": "avg", "column": "pay"}])
            r = await ok(**q)
            same({(a, b): (n, avg) for a, b, n, avg in r["rows"]}, released(want))
            assert r["small_groups_suppressed"] and "Island" not in str(r)
            assert all(any(p in used.lower() for p in platforms) for used in r["platforms_used"]), r
            print("  3 joins match plain Python; ran on", r["platforms_used"], r["wayang_ms"], "ms")
            plan = await ok("explain_query", **q)
            assert str(plan).count("JoinOperator") >= 3, plan

            # A filter on the far end of the chain, and a public lookup column inside an aggregate.
            sizes = [shops[s["shop"]]["size"] for s in staff if shops.get(s["shop"], {}).get("region") == "R2"]
            r = await ok(dataset="staff", joins=[TO_SHOP, TO_REGION],
                         aggregates=[COUNT, {"fn": "sum", "column": "shops.size"}],
                         filters=[{"column": "regions.name", "op": "eq", "value": "South"}])
            assert r["rows"] == [[len(sizes), sum(sizes)]], r
            # A list with one join is the same as the older 'join'.
            old, new = [await ok(dataset="staff", group_by=["shops.size"], aggregates=[COUNT], order_by="shops.size", **j)
                        for j in ({"join": TO_SHOP}, {"joins": [TO_SHOP]})]
            assert old["rows"] == new["rows"] and old["rows"]

            # Every privacy rule holds for every joined dataset.
            both = dict(dataset="staff", joins=[TO_SHOP, TO_REGION])
            await refused("cannot be aggregated through a join", **both, aggregates=[{"fn": "avg", "column": "shops.rent"}])
            await refused("Policy", **both, aggregates=[COUNT], group_by=["shops.rent"])
            await refused("Policy", **both, aggregates=[COUNT], group_by=["regions.id"])
            await refused("Policy", **both, aggregates=[{"fn": "max", "column": "pay"}])
            await refused("Policy", **both, aggregates=[COUNT], filters=[{"column": "shops.rent", "op": "gt", "value": 1}])
            await refused("No column 'tax' in 'regions'", **both, aggregates=[COUNT], group_by=["regions.tax"])
            await refused("No column 'nope' in 'regions'", **both, aggregates=[COUNT], group_by=["regions.nope"])
            await refused("No column 'tax'", dataset="staff", aggregates=[COUNT],
                          joins=[TO_SHOP, {**TO_REGION, "right_column": "tax"}])
            await refused("cannot be a join key", dataset="staff", aggregates=[COUNT],
                          joins=[TO_SHOP, {**TO_REGION, "left_column": "shops.rent"}])
            await refused("not unique", dataset="regions", aggregates=[COUNT],
                          joins=[{"dataset": "shops", "left_column": "id", "right_column": "region"}])
            await refused("No column", dataset="staff", joins=[TO_REGION, TO_SHOP], aggregates=[COUNT])  # wrong order
            await refused("only once", dataset="staff", joins=[TO_SHOP, TO_SHOP], aggregates=[COUNT])
            await refused("not both", dataset="staff", join=TO_JOB, joins=[TO_SHOP], aggregates=[COUNT])
            await refused("joins", dataset="staff", joins=[TO_JOB] * 4, aggregates=[COUNT])

        async def trends(client, ok, refused):
            def bucket(date, unit):
                year, month = date[:4], date[5:7]
                if not month.isdigit() or int(month) > 12:
                    return None
                return {"year": year, "quarter": f"{year}-Q{(int(month) + 2) // 3}", "month": f"{year}-{month}"}[unit]

            for unit in ("year", "quarter", "month"):
                want = defaultdict(list)
                for s in staff:
                    want[bucket(s["start"], unit)].append(s["pay"])
                r = await ok(dataset="staff", group_by=[f"start:{unit}"], aggregates=[COUNT, {"fn": "avg", "column": "pay"}])
                assert r["columns"][0] == f"start:{unit}"
                same({b: (n, avg) for b, n, avg in r["rows"]}, released(want))
                assert r["small_groups_suppressed"] and "2017" not in str(r["rows"]) and "trends" not in r
                order = [row[0] for row in r["rows"]]
                assert order == sorted(b for b in order if b) + [None]  # oldest first, no date last

            for width in ("10", "0.1", "0.25"):  # exact buckets, also below zero
                name = "age" if width == "10" else "score"
                want = Counter(float(Fraction(str(s[name])) // Fraction(width) * Fraction(width)) for s in staff)
                r = await ok(dataset="staff", group_by=[f"{name}:{width}"], aggregates=[COUNT])
                assert dict(r["rows"]) == {b: n for b, n in want.items() if n >= 5}, (width, r["rows"], want)

            # A trend is recalculated here from nothing but the rows in the same reply.
            for group_by, joined in ((["start:year"], []), (["start:quarter", "jobs.title"], [TO_JOB]), (["age:10"], [])):
                r = await ok(dataset="staff", group_by=group_by, joins=joined, trend=True,
                             aggregates=[COUNT, {"fn": "avg", "column": "pay"}])
                def place(b):
                    if group_by == ["age:10"]:
                        return b / 10
                    return int(b) if len(b) == 4 else int(b[:4]) * 4 + int(b[-1])
                series = defaultdict(list)
                for row in r["rows"]:
                    for i in range(len(group_by), len(row)):
                        if row[0] is not None and row[i] is not None:
                            series[r["columns"][i], str(row[1]) if joined else ""].append((place(row[0]), row[i], row[0]))
                assert len(r["trends"]) == len(series) == (4 if joined else 2), r["trends"]
                for t in r["trends"]:
                    p = sorted(series[t["of"], t["group"].get("jobs.title", "")])
                    assert (t["first_bucket"], t["first"], t["last_bucket"], t["last"]) == (p[0][2], p[0][1], p[-1][2], p[-1][1])
                    assert t["buckets_used"] == len(p)
                    change = (p[-1][1] - p[0][1]) / (p[-1][0] - p[0][0])
                    assert abs(t["average_change_per_bucket"] - change) < 1e-6, t
                    assert abs(t["slope_per_bucket"] - straight_line([(x, y) for x, y, _ in p])) < 1e-6, t
            r = await ok(dataset="staff", group_by=["start:year"], aggregates=[COUNT], trend=True,
                         filters=[{"column": "start", "op": "lt", "value": "2016"}, {"column": "start", "op": "gt", "value": "2"}])
            assert r["trends"] == [{"of": "count", "group": {}, "buckets_used": 1}], r
            r = await ok(dataset="staff", group_by=["start:month"], aggregates=[COUNT], trend=True, limit=3)
            assert r["truncated"] and isinstance(r["trends"], str), r

            # Buckets need the same access as the column itself.
            count = dict(dataset="staff", aggregates=[COUNT])
            await refused("Policy", **count, group_by=["pay:1000"])
            await refused("Policy", **count, group_by=["shop:year"])
            await refused("No column 'secret_date'", **count, group_by=["secret_date:year"])
            await refused("No column 'nope'", **count, group_by=["nope:year"])
            await refused("number column", **count, group_by=["age:year"])
            await refused("text column", **count, group_by=["start:5"])
            await refused("larger than 0", **count, group_by=["age:0"])
            await refused("No column", **count, group_by=["age:1e9"])
            await refused("exactly one bucketed", **count, group_by=["age"], trend=True)
            await refused("exactly one bucketed", **count, group_by=["age:10", "start:year"], trend=True)

        async def clustering(client, ok, refused):
            find = lambda **q: ok("find_groups", **{"dataset": "customers", "columns": ["income", "visits"], **q})
            want = sorted([average([p[c] for p in points if p["blob"] == b]) for c in ("income", "visits")]
                          for b in ("b0", "b1", "b2"))

            # k=4: the 3 far-away people get a group of their own, which is not shown. Neither is a hint about it.
            r = await find(k=4)
            got = [list(g["averages"].values()) for g in r["groups"]]
            assert len(got) == 3 and all(abs(x - y) < 0.0051 for a, b in zip(got, want) for x, y in zip(a, b)), (got, want)
            assert [g["size_rounded"] for g in r["groups"]] == [200, 200, 200]
            assert set(r) == {"groups", "note", "platforms_used", "wayang_ms"} and "suppressed" not in str(r)
            assert all(set(g) == {"size_rounded", "averages"} for g in r["groups"])
            assert "150" not in str(r["groups"])
            assert all(any(p in used.lower() for p in platforms) for used in r["platforms_used"]), r
            print("  clusters match the invented groups; ran on", r["platforms_used"], r["wayang_ms"], "ms")

            # The same words when nothing was left out, and the same answer when asked again.
            clean = [{"column": "blob", "op": "ne", "value": "few"}]
            r4 = await find(k=4, filters=clean)
            assert r4["note"] == r["note"] and len(r4["groups"]) == 4, r4
            assert (await find(k=4))["groups"] == r["groups"]
            r = await find(k=3, filters=clean)
            assert [list(g["averages"].values()) for g in r["groups"]] == got

            # Data without clear groups, so the loop has to work: once it has settled, sending everyone to the nearest
            # average (in scaled units) and averaging again changes nothing. One round is not enough for that.
            people = [(s["age"], s["score"]) for s in staff]
            mean = [average([p[i] for p in people]) for i in (0, 1)]
            scale = [average([(p[i] - mean[i]) ** 2 for p in people]) ** 0.5 for i in (0, 1)]

            def movement(centres):
                clusters = defaultdict(list)
                for p in people:
                    clusters[min(centres, key=lambda c: sum(((p[i] - c[i]) / scale[i]) ** 2 for i in (0, 1)))].append(p)
                return max(abs(average([p[i] for p in clusters[c]]) - c[i]) / scale[i] for c in centres for i in (0, 1))

            moved = {}
            for rounds in (1, 30):
                r = await find(dataset="staff", columns=["age", "score"], k=3, iterations=rounds)
                assert len(r["groups"]) == 3
                moved[rounds] = movement([tuple(g["averages"].values()) for g in r["groups"]])
            print("  average still moves by", {k: round(v, 4) for k, v in moved.items()}, "after 1 and 30 rounds")
            assert moved[30] < 0.02 < moved[1], moved

            # Only a few people: nothing is shown, although they have 40 rows.
            only = [{"column": "blob", "op": "eq", "value": "few"}]
            assert (await find(k=2, filters=only))["groups"] == []
            assert (await find(k=2, filters=[{"column": "blob", "op": "eq", "value": "nobody"}]))["groups"] == []
            # Without a subject every row is a person: 40 rows make a group of 40.
            r = await find(dataset="rows", k=2, filters=only, columns=["visits"])
            assert r["groups"] == [{"size_rounded": 40, "averages": {"visits": 30.0}}], r

            bad = lambda expected, **q: refused(expected, "find_groups", **{"dataset": "customers", "columns": ["income"], **q})
            await bad("Policy", columns=["income", "debt"])
            await bad("Policy", filters=[{"column": "debt", "op": "gt", "value": 1}])
            await bad("Policy", dataset="staff", columns=["pay"])
            await bad("number column", columns=["blob"])
            await bad("No column 'id'", columns=["id"])
            await bad("twice", columns=["income", "income"])
            await bad("k", k=11)
            await bad("k", k=1)
            await bad("iterations", iterations=1000)
            await bad("columns", columns=[])

        async def everything(client, ok, refused):
            tools = [t.name for t in (await client.list_tools()).tools]
            assert sorted(tools) == ["describe_dataset", "explain_query", "find_groups", "list_datasets", "run_query"], tools
            await joins(client, ok, refused)
            await trends(client, ok, refused)
            await clustering(client, ok, refused)

        async def other_privacy_mode(client, ok, refused):
            """These analyses were not reviewed for other privacy modes, so they are refused there."""
            say = "not available in this privacy mode"
            await refused(say, dataset="staff", joins=[TO_SHOP], aggregates=[COUNT])
            await refused(say, dataset="staff", group_by=["age:10"], aggregates=[COUNT])
            await refused(say, dataset="staff", group_by=["age:10"], aggregates=[COUNT], trend=True)
            await refused(say, "find_groups", dataset="customers", columns=["income"])

        async def switched_off(client, ok, refused):
            assert "find_groups" not in [t.name for t in (await client.list_tools()).tools]

        await session(folder, {**CATALOG, "platforms": platforms}, everything)
        if platforms == ["java"]:  # these do not depend on the platform
            await session(folder, {**noise_catalog(), "platforms": platforms}, other_privacy_mode)
            await session(folder, {**CATALOG, "platforms": platforms, "features": []}, switched_off)
            # 'S0' and 'S0 ' join as the same key, so such a column is not unique and the server must not start.
            with open(f"{folder}/shops.csv", "a", encoding="utf-8") as f:
                f.write("S0 ,R1,1,1\n")
            env = {**os.environ, "WAYANG_MCP_CATALOG": f"{folder}/catalog.json"}
            start = subprocess.run([sys.executable, str(ROOT / "server/server.py")], env=env, stdin=subprocess.DEVNULL,
                                   capture_output=True, text=True, timeout=60)
            assert start.returncode != 0 and "repeated values" in start.stderr, start
        print("  all checks passed")


for choice in sys.argv[1:] or ["java", "spark", "java,spark"]:
    print(choice)
    asyncio.run(check(choice.split(",")))
