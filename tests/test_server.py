"""End-to-end check: a real MCP client starts the server, and answers are compared with plain Python.

Needs WAYANG_MCP_CLASSPATH. Run: python tests/test_server.py
"""
import asyncio
import csv
import json
import os
import subprocess
import sys
import tempfile
from collections import defaultdict
from pathlib import Path

from mcp import Client, StdioServerParameters

ROOT = Path(__file__).resolve().parent.parent
JOIN = {"dataset": "departments", "left_column": "department_id", "right_column": "id"}
AVG = {"fn": "avg", "column": "salary"}


def rows(folder, name):
    with open(Path(folder) / f"{name}.csv", newline="", encoding="utf-8") as f:
        return list(csv.DictReader(f))


async def check(platforms, mode):
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run([sys.executable, str(ROOT / "demo/make_data.py"), "2000", f"{tmp}/data"], check=True)
        catalog = json.loads((ROOT / "demo/catalog.json").read_text())
        catalog["platforms"] = platforms
        # visits: many rows about few people, to prove that people are counted and not rows
        with open(f"{tmp}/data/visits.csv", "w") as f:
            f.write("person,ward,cost\n")
            for i in range(60):
                f.write(f"p{i % 2},small,{100 + i}\n")
            for i in range(60):
                f.write(f"q{i % 20},big,{i if i % 20 < 3 else ''}\n")
        catalog["datasets"].append({"name": "visits", "path": "data/visits.csv", "subject": "person", "columns": [
            {"name": "person"}, {"name": "ward", "access": "public"},
            {"name": "cost", "type": "number", "access": "aggregate"}]})
        Path(tmp, "catalog.json").write_text(json.dumps(catalog))

        env = {**os.environ, "WAYANG_MCP_CATALOG": f"{tmp}/catalog.json"}
        params = StdioServerParameters(command=sys.executable, args=[str(ROOT / "server/server.py")], env=env)
        employees = rows(f"{tmp}/data", "employees")
        names = {d["id"]: d["name"] for d in rows(f"{tmp}/data", "departments")}

        async with Client(params, mode=mode) as client:
            async def call(tool, **args):
                r = await client.call_tool(tool, args)
                text = r.content[0].text
                return r.is_error, text if r.is_error else json.loads(text)

            async def query(**q):
                error, reply = await call("run_query", query=q)
                assert not error, reply
                return reply

            async def refused(expected, **q):
                error, text = await call("run_query", query=q)
                assert error and expected in text, (expected, text)

            tools = [t.name for t in (await client.list_tools()).tools]
            assert sorted(tools) == ["describe_dataset", "explain_query", "list_datasets", "run_query"], tools
            _, described = await call("describe_dataset", dataset="employees")
            assert [c["name"] for c in described["columns"]] == ["department_id", "city", "hire_year", "salary"]

            # Correct answers: join + group + average, compared with plain Python.
            want = defaultdict(list)
            for e in employees:
                if e["salary"]:
                    want[names[e["department_id"]]].append(float(e["salary"]))
            r = await query(dataset="employees", join=JOIN, group_by=["departments.name"],
                            aggregates=[AVG, {"fn": "count", "column": "salary"}], order_by="avg_salary")
            got = {name: (avg, n) for name, avg, n in r["rows"]}
            assert set(got) == set(want) - {"Legal"} and r["small_groups_suppressed"]
            for name, (avg, n) in got.items():
                assert n == len(want[name]) and abs(avg - sum(want[name]) / n) < 0.011, name
            assert [x[1] for x in r["rows"]] == sorted((x[1] for x in r["rows"]), reverse=True)
            assert all(any(p in used.lower() for p in platforms) for used in r["platforms_used"]), r
            print("  answer matches plain Python; ran on", r["platforms_used"], r["wayang_ms"], "ms")

            # Filters, including a quoted-CSV file, 'in' and numeric ranges.
            r = await query(dataset="employees", aggregates=[{"fn": "count"}, {"fn": "min", "column": "hire_year"}],
                            filters=[{"column": "city", "op": "in", "value": ["Odense", "Aarhus"]},
                                     {"column": "hire_year", "op": "ge", "value": 2020}])
            n = sum(e["city"] in ("Odense", "Aarhus") and int(e["hire_year"]) >= 2020 for e in employees)
            assert r["rows"] == [[n, 2020.0]], (r, n)

            # Privacy: people are counted, not rows; and a value held by few people is withheld.
            r = await query(dataset="visits", group_by=["ward"], aggregates=[{"fn": "count"}, {"fn": "avg", "column": "cost"}])
            assert r["rows"] == [["big", 60, None]] and r["small_groups_suppressed"], r

            # Refusals.
            await refused("Policy", dataset="employees", aggregates=[{"fn": "max", "column": "salary"}])
            await refused("Policy", dataset="employees", aggregates=[{"fn": "count"}], group_by=["salary"])
            await refused("Policy", dataset="employees", aggregates=[{"fn": "count"}],
                          filters=[{"column": "salary", "op": "gt", "value": 90000}])
            await refused("Policy", dataset="employees", join=JOIN, aggregates=[{"fn": "avg", "column": "departments.budget"}])
            await refused("No column", dataset="employees", aggregates=[{"fn": "count"}], group_by=["name"])
            await refused("not unique", dataset="departments", aggregates=[{"fn": "count"}],
                          join={"dataset": "employees", "left_column": "id", "right_column": "department_id"})
            await refused("Unknown dataset", dataset="../../etc/passwd", aggregates=[{"fn": "count"}])

            error, plan = await call("explain_query", query={"dataset": "employees", "aggregates": [{"fn": "count"}]})
            assert not error and plan["stages"], plan
            print("  protocol", client.protocol_version, "- all checks passed")


for platforms, mode in ((["java"], "auto"), (["spark"], "auto"), (["java", "spark"], "legacy")):
    print(platforms, mode)
    asyncio.run(check(platforms, mode))
