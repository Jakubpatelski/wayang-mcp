"""End-to-end check of the data sources: CSV, Parquet, PostgreSQL, and joins across them.

A real MCP client asks the questions, and every answer is compared with plain Python.

Needs WAYANG_MCP_CLASSPATH and: pip install pyarrow "psycopg[binary]". For PostgreSQL it starts a temporary Docker
container and removes it afterwards; to use another empty test database, set WAYANG_MCP_TEST_PG=postgresql://...
Run: python tests/test_sources.py
"""
import asyncio
import csv
import json
import os
import random
import secrets
import subprocess
import sys
import tempfile
import time
import uuid
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from mcp import Client, StdioServerParameters
from psycopg.conninfo import conninfo_to_dict

ROOT = Path(__file__).resolve().parent.parent
SERVER = str(ROOT / "server/server.py")
CONTAINER = "wayang-mcp-test-pg"
READER_PASSWORD = secrets.token_hex(12)
K = 5  # min_group_size


# ---------- the database ----------

@contextmanager
def database():
    """Address of a PostgreSQL server for this test."""
    if os.environ.get("WAYANG_MCP_TEST_PG"):
        yield os.environ["WAYANG_MCP_TEST_PG"]
        return
    password = secrets.token_hex(12)
    subprocess.run(["docker", "run", "-d", "--rm", "--name", CONTAINER, "-e", "POSTGRES_PASSWORD", "-p", "127.0.0.1::5432",
                    "postgres:16-alpine"], check=True, stdout=subprocess.DEVNULL,
                   env={**os.environ, "POSTGRES_PASSWORD": password})
    try:
        port = subprocess.run(["docker", "port", CONTAINER, "5432"], check=True, capture_output=True, text=True)
        yield f"postgresql://postgres:{password}@{port.stdout.strip()}/postgres"
    finally:
        subprocess.run(["docker", "stop", CONTAINER], check=True, stdout=subprocess.DEVNULL)


def connect(address):
    for attempt in range(60):  # a new container needs a moment
        try:
            return psycopg.connect(address, autocommit=True)
        except psycopg.OperationalError:
            if attempt == 59:
                raise
            time.sleep(1)


# ---------- the data ----------

def make_data():
    """Invented people and orders, with missing values and types that are easy to get wrong."""
    rnd = random.Random(7)
    start = datetime(2024, 1, 1, tzinfo=timezone.utc)
    maybe = lambda value: None if rnd.random() < 0.05 else value
    regions = [{"id": f"R{i}", "name": name, "opened": date(2000 + i, 3, 31), "budget": 1000 * i}
               for i, name in enumerate(["North", "South", "East", "West"])]
    customers = [{
        "id": i,
        "Full Name": f"Person, {i}",  # a name that only works when it is quoted
        "region": f"R{min(int(rnd.expovariate(0.8)), 3)}",
        "segment": rnd.choice(["home", "business"]),
        "age": maybe(rnd.randint(18, 90)),
        "balance": maybe(Decimal(rnd.randint(-999999, 9999999)) / 100),
        "score": maybe(rnd.random() * 1000),
        "active": maybe(rnd.random() < 0.7),
        "joined": maybe(date(2023, 10, 28) + timedelta(days=rnd.randint(0, 3))),
        "seen": maybe(start + timedelta(hours=rnd.randint(0, 5))),
        # Includes 02:30 on the night when European clocks skip that hour.
        "created": maybe(datetime(2024, 3, 31, rnd.randint(0, 5), 30)),
        "big": 9007199254740993 + rnd.randint(0, 3),  # too large for a floating-point number to be exact
        "token": uuid.UUID(int=i % 3),
    } for i in range(600)]
    orders = [{"customer": maybe(rnd.randint(0, 650)), "amount": maybe(rnd.randint(1, 99999) / 100),
               "day": date(2024, 1, 1) + timedelta(days=rnd.randint(0, 4))} for _ in range(3000)]
    return regions, customers, orders


COLUMNS = [
    {"name": "id", "access": "key", "unique": True}, {"name": "Full Name"},
    {"name": "region", "access": "public"}, {"name": "segment", "access": "public"},
    {"name": "age", "type": "number", "access": "public"}, {"name": "balance", "type": "number", "access": "aggregate"},
    {"name": "score", "type": "number", "access": "aggregate"}, {"name": "active", "access": "public"},
    {"name": "joined", "access": "public"}, {"name": "seen", "access": "public"},
    {"name": "created", "access": "public"}, {"name": "big", "access": "public"}, {"name": "token", "access": "public"},
]
REGIONS = [{"name": "id", "access": "key", "unique": True}, {"name": "name", "access": "public"},
           {"name": "opened", "access": "public"}, {"name": "budget", "type": "number", "access": "public"}]
ORDERS = [{"name": "customer", "access": "key"}, {"name": "amount", "type": "number", "access": "public"},
          {"name": "day", "access": "public"}]


def fill_database(address, regions, customers, orders):
    with connect(address) as db:
        db.execute("DROP SCHEMA IF EXISTS sales CASCADE")
        db.execute("DROP TABLE IF EXISTS public.twins")
        db.execute("DROP ROLE IF EXISTS wayang_test_reader")
        db.execute("CREATE SCHEMA sales")
        db.execute("CREATE TYPE sales.segment AS ENUM ('home', 'business')")
        db.execute("""CREATE TABLE sales.customers (id integer PRIMARY KEY, "Full Name" text, region character(6),
            segment sales.segment, age smallint, balance numeric(12,2), score double precision, active boolean,
            joined date, seen timestamptz, created timestamp, big bigint, token uuid)""")
        db.execute("CREATE TABLE sales.regions (id text, name varchar(20), opened date, budget numeric)")
        db.execute('CREATE TABLE sales."Order Lines" (customer bigint, amount numeric(10,2), day date)')
        db.execute("CREATE TABLE public.twins (id text, clean text)")  # 'A' and 'A ' would match the same key
        db.execute("INSERT INTO public.twins VALUES ('A', 'A'), ('A ', 'B')")
        for table, rows in (("customers", customers), ("regions", regions), ('"Order Lines"', orders)):
            with db.cursor() as cursor:
                cursor.executemany(f"INSERT INTO sales.{table} VALUES ({', '.join(['%s'] * len(rows[0]))})",
                                   [list(r.values()) for r in rows])
        # This user may not read the hidden name: if the engine ever asked for it, every query would fail.
        db.execute(f"CREATE ROLE wayang_test_reader LOGIN PASSWORD '{READER_PASSWORD}'")
        db.execute("GRANT USAGE ON SCHEMA sales TO wayang_test_reader")
        readable = ", ".join(c["name"] for c in COLUMNS if c.get("access"))
        db.execute(f"GRANT SELECT ({readable}) ON sales.customers TO wayang_test_reader")
        db.execute('GRANT SELECT ON sales.regions, sales."Order Lines", public.twins TO wayang_test_reader')


def write_files(folder, regions, customers, orders):
    folder.mkdir()
    # Parquet column names cannot have spaces here; the hidden columns include a nested one.
    people = [{**{k: v for k, v in c.items() if k != "Full Name"}, "name": c["Full Name"], "tags": ["a"],
               "token": str(c["token"])} for c in customers]
    schema = pa.schema([
        ("tags", pa.list_(pa.string())), ("name", pa.string()), ("id", pa.int32()), ("region", pa.string()),
        ("segment", pa.dictionary(pa.int8(), pa.string())), ("age", pa.int8()), ("balance", pa.decimal128(12, 2)),
        ("score", pa.float64()), ("active", pa.bool_()), ("joined", pa.date32()), ("seen", pa.timestamp("us", tz="UTC")),
        ("created", pa.timestamp("us")), ("big", pa.int64()), ("token", pa.string())])
    pq.write_table(pa.Table.from_pylist(people, schema), folder / "customers.parquet")
    # The same decimals, stored as whole numbers instead of bytes.
    pq.write_table(pa.Table.from_pylist(people, schema), folder / "customers2.parquet", store_decimal_as_integer=True)
    pq.write_table(pa.Table.from_pylist(regions), folder / "regions.parquet")
    pq.write_table(pa.Table.from_pylist(orders), folder / "orders.parquet")
    pq.write_table(pa.table({"id": ["A", "A "]}), folder / "twins.parquet")
    pq.write_table(pa.table({"t": pa.array([1], pa.timestamp("ns"))}), folder / "nanos.parquet")
    for name, rows in (("regions", regions), ("orders", orders)):
        # Not in the folder with a space: Wayang on Spark cannot read a CSV file there (Parquet works).
        with open(folder.parent / f"{name}.csv", "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow(rows[0])
            writer.writerows(r.values() for r in rows)


# ---------- the same questions in plain Python ----------

def text(v):
    """How a value is shown to the model."""
    if isinstance(v, bool):
        return str(v).lower()
    if isinstance(v, datetime):
        return v.isoformat()
    return None if v is None else str(v)


def expected(rows, group_by, column, join=None, keep=lambda r: True):
    """Rows of [group..., count, count of column, sum, avg], without groups that are too small."""
    groups = {}
    for r in rows:
        if join:
            left, lookup, right, name = join
            match = [x for x in lookup if r[left] is not None and str(x[right]) == str(r[left])]
            if not match:
                continue
            r = {**r, **{f"{name}.{k}": v for k, v in match[0].items()}}
        if keep(r):
            key = tuple(r[g] if g == "age" else text(r[g]) for g in group_by)
            groups.setdefault(key, []).append(r[column])
    result = {}
    for key, values in groups.items():
        n, present = len(values), [float(v) for v in values if v is not None]
        if n >= K:
            enough = len(present) >= K
            result[key] = [n, len(present), sum(present), sum(present) / len(present)] if enough else [n, None, None, None]
    return result


def same(reply, want, groups):
    got = {tuple(r[:groups]): r[groups:] for r in reply["rows"]}
    assert len(got) == len(reply["rows"]) and set(got) == set(want), (sorted(map(str, got)), sorted(map(str, want)))
    for key, values in want.items():
        for a, b in zip(got[key], values, strict=True):
            assert a == b or abs(a - b) < 0.011, (key, got[key], values)


# ---------- the checks ----------

def make_catalog(address, platforms):
    server = conninfo_to_dict(address)
    url = f"jdbc:postgresql://{server['host']}:{server['port']}/{server['dbname']}"
    shop = {"url": url, "user": "wayang_test_reader", "password_env": "SHOP_PG_PASSWORD"}
    parquet_columns = [{"name": "name"} if c["name"] == "Full Name" else c for c in COLUMNS]
    return {
        "policy": {"min_group_size": K, "max_rows": 1000}, "platforms": platforms, "features": ["clustering"],
        "connections": {"shop": shop, "other": {**shop}},
        "datasets": [
            {"name": "customers_pg", "type": "postgres", "connection": "shop", "table": "sales.customers", "columns": COLUMNS},
            {"name": "regions_pg", "type": "postgres", "connection": "shop", "table": "sales.regions", "columns": REGIONS},
            {"name": "regions_other", "type": "postgres", "connection": "other", "table": "sales.regions", "columns": REGIONS},
            {"name": "orders_pg", "type": "postgres", "connection": "shop", "table": "sales.Order Lines", "columns": ORDERS},
            {"name": "customers_pq", "type": "parquet", "path": "my dåta/customers.parquet", "columns": parquet_columns},
            {"name": "customers_pq2", "type": "parquet", "path": "my dåta/customers2.parquet", "columns": parquet_columns},
            {"name": "regions_pq", "type": "parquet", "path": "my dåta/regions.parquet", "columns": REGIONS},
            {"name": "orders_pq", "type": "parquet", "path": "my dåta/orders.parquet", "columns": ORDERS},
            {"name": "regions_csv", "path": "regions.csv", "columns": REGIONS},
            {"name": "orders_csv", "type": "csv", "path": "orders.csv", "columns": ORDERS},
        ]}


def aggregates(column):
    return [{"fn": "count"}] + [{"fn": fn, "column": column} for fn in ("count", "sum", "avg")]


async def check_small_install(folder, address):
    """The desktop extension has no Parquet or PostgreSQL libraries: it leaves those datasets out and still starts."""
    lib = ROOT / "engine/target/lib"
    jars = [str(j) for name in (ROOT / "extension/jars.txt").read_text().split() for j in lib.glob(f"{name}-[0-9]*.jar")]
    (folder / "catalog.json").write_text(json.dumps(make_catalog(address, ["java"])))
    env = {**os.environ, "WAYANG_MCP_CATALOG": str(folder / "catalog.json"), "SHOP_PG_PASSWORD": READER_PASSWORD,
           "WAYANG_MCP_CLASSPATH": os.pathsep.join([str(ROOT / "engine/target/classes"), *jars])}
    async with Client(StdioServerParameters(command=sys.executable, args=[SERVER], env=env)) as client:
        r = await client.call_tool("list_datasets", {})
        names = [d["name"] for d in json.loads(r.content[0].text)["datasets"]]
        assert names == ["regions_csv", "orders_csv"], names
        r = await client.call_tool("run_query", {"query": {"dataset": "orders_csv", "aggregates": [{"fn": "count"}]}})
        assert not r.is_error, r
    print("without the optional libraries: CSV still works")


async def check_noise(folder, address):
    """Noise mode: Parquet works like CSV, PostgreSQL only for data that is not about people."""
    def noisy(people, regions):
        catalog = make_catalog(address, ["java"])
        catalog["policy"] |= {"privacy": "noise", "epsilon_per_query": 1000, "epsilon_budget": 5000}  # hardly any noise
        del catalog["features"]
        chosen = {d["name"]: d for d in catalog["datasets"]}
        columns = [{**c, "lower": -10000, "upper": 100000} if c.get("access") == "aggregate" else c
                   for c in chosen[people]["columns"]]
        catalog["datasets"] = [{**chosen[people], "subject": "id", "columns": columns},
                               {**chosen[regions], "about_people": False}]
        return catalog

    env = {**os.environ, "WAYANG_MCP_CATALOG": str(folder / "noise.json"), "SHOP_PG_PASSWORD": READER_PASSWORD}
    (folder / "noise.json").write_text(json.dumps(noisy("customers_pg", "regions_csv")))
    r = subprocess.run([sys.executable, SERVER], env=env, stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=120)
    assert r.returncode != 0 and "not supported for PostgreSQL data about people" in r.stderr, r.stderr[-2000:]

    (folder / "noise.json").write_text(json.dumps(noisy("customers_pq", "regions_pg")))
    regions, customers, _ = make_data()
    async with Client(StdioServerParameters(command=sys.executable, args=[SERVER], env=env)) as client:
        async def ask(tool="run_query", **query):
            r = await client.call_tool(tool, {"query": {"dataset": "customers_pq", "aggregates": [{"fn": "count"}], **query}})
            return r.content[0].text if r.is_error else json.loads(r.content[0].text)

        join = {"dataset": "regions_pg", "left_column": "region", "right_column": "id"}
        r = await ask(group_by=["regions_pg.name"], join=join)
        want = {k[0]: v[0] for k, v in expected(customers, ["regions_pg.name"], "age", ("region", regions, "id", "regions_pg")).items()}
        assert r["noisy"] and r["rows"] and all(abs(n - want[name]) <= 2 for name, n in r["rows"]), (r, want)
        assert r["privacy_budget"]["customers_pq"]["remaining"] == 4000, r
        again = await ask(group_by=["regions_pg.name"], join=join)
        assert again["repeated_answer"] and again["rows"] == r["rows"], again
        os.utime(folder / "my dåta/customers.parquet", (1, 1))  # a changed file is a new, paid question
        r = await ask(group_by=["regions_pg.name"], join=join)
        assert not r["repeated_answer"] and r["privacy_budget"]["customers_pq"]["remaining"] == 3000, r
        assert "Policy" in await ask("explain_query")
        # Data that is not about people is exact.
        r = await ask(dataset="regions_pg", aggregates=[{"fn": "sum", "column": "budget"}, {"fn": "count"}], filters=[])
        assert "noisy" not in r and r["columns"] == ["sum_budget", "count"], r
    saved = json.loads((folder / "privacy-budget.json").read_text())
    assert list(saved["datasets"]) == ["my dåta/customers.parquet"], saved
    print("noise mode: works for Parquet; PostgreSQL data about people is refused")


async def check_answers(folder, address, data, platforms):
    regions, customers, orders = data
    catalog = make_catalog(address, platforms)
    (folder / "catalog.json").write_text(json.dumps(catalog))
    env = {**os.environ, "WAYANG_MCP_CATALOG": str(folder / "catalog.json"), "SHOP_PG_PASSWORD": READER_PASSWORD}
    # The answers must not depend on this computer's time zone.
    env["TZ"] = "Europe/Copenhagen"
    replies = []

    async with Client(StdioServerParameters(command=sys.executable, args=[SERVER], env=env)) as client:
        async def call(tool, **args):
            r = await client.call_tool(tool, args)
            replies.append(r.content[0].text)
            return r.is_error, r.content[0].text if r.is_error else json.loads(r.content[0].text)

        async def query(dataset, **q):
            error, reply = await call("run_query", query={"dataset": dataset, **q})
            assert not error, (dataset, q, reply)
            used = " ".join(reply["platforms_used"]).lower()
            touched = " ".join([dataset] + [j["dataset"] for j in [q.get("join", {"dataset": ""}), *q.get("joins", [])]])
            assert ("postgres" in used) == ("_pg" in touched), (touched, used)
            assert any(p in used for p in platforms), used
            return reply

        async def refused(message, **q):
            error, reply = await call("run_query", query=q)
            assert error and message in reply, (message, reply)

        # The model learns neither the hidden columns nor where the data is.
        _, described = await call("describe_dataset", dataset="customers_pg")
        assert [c["name"] for c in described["columns"]] == [c["name"] for c in COLUMNS if c.get("access")]

        for dataset in ("customers_pg", "customers_pq", "customers_pq2"):
            # Every type as a group, with missing values as their own group; decimals and floats as numbers.
            for column in ("region", "segment", "age", "active", "joined", "seen", "created", "big", "token"):
                number = "score" if column in ("age", "joined") else "balance"
                r = await query(dataset, group_by=[column], aggregates=aggregates(number))
                same(r, expected(customers, [column], number), 1)
            # A count that needs no column, and filters on a date, a number and a boolean.
            r = await query(dataset, aggregates=[{"fn": "count"}])
            assert r["rows"] == [[len(customers)]], r
            r = await query(dataset, group_by=["region"], aggregates=aggregates("balance"), filters=[
                {"column": "joined", "op": "ge", "value": "2023-10-29"}, {"column": "age", "op": "lt", "value": 60},
                {"column": "active", "op": "eq", "value": "true"}])
            same(r, expected(customers, ["region"], "balance", keep=lambda c: c["joined"] and c["joined"] >= date(2023, 10, 29)
                             and c["age"] is not None and c["age"] < 60 and c["active"]), 1)
            await refused("Policy", dataset=dataset, group_by=["balance"], aggregates=[{"fn": "count"}])
            await refused("No column", dataset=dataset, group_by=["name"], aggregates=[{"fn": "count"}])
            await refused("No column", dataset=dataset, group_by=["Full Name"], aggregates=[{"fn": "count"}])
        print("  each source: answers match plain Python")

        # Joins: every pair of sources, with an integer key and with a text key (padded with spaces in PostgreSQL).
        for main in ("orders_csv", "orders_pg", "orders_pq"):
            for lookup in ("customers_pg", "customers_pq"):
                group = [f"{lookup}.segment", "day"]
                r = await query(main, group_by=group, aggregates=aggregates("amount"),
                                filters=[{"column": f"{lookup}.region", "op": "in", "value": ["R0", "R1"]}],
                                join={"dataset": lookup, "left_column": "customer", "right_column": "id"})
                same(r, expected(orders, group, "amount", ("customer", customers, "id", lookup),
                                 lambda o: o[f"{lookup}.region"] in ("R0", "R1")), 2)
                print("  join", main, "+", lookup, "on", r["platforms_used"], r["wayang_ms"], "ms")
        for main in ("customers_pg", "customers_pq"):
            for lookup in ("regions_csv", "regions_pg", "regions_pq"):
                group = [f"{lookup}.name", f"{lookup}.opened"]
                r = await query(main, group_by=group, aggregates=aggregates("balance"),
                                join={"dataset": lookup, "left_column": "region", "right_column": "id"})
                same(r, expected(customers, group, "balance", ("region", regions, "id", lookup)), 2)

        # Three sources in one query, as a chain: orders -> customers -> regions, in every order of storage.
        for main, middle, last in (("orders_csv", "customers_pg", "regions_pq"), ("orders_pq", "customers_pg", "regions_csv"),
                                   ("orders_pg", "customers_pq", "regions_csv"), ("orders_csv", "customers_pq", "regions_pg")):
            group = [f"{last}.name", f"{middle}.segment"]
            want = expected([{**o, **{f"{middle}.{k}": v for k, v in customers[o["customer"]].items()}} for o in orders
                             if o["customer"] is not None and o["customer"] < len(customers)],
                            group, "amount", (f"{middle}.region", regions, "id", last))
            r = await query(main, group_by=group, aggregates=aggregates("amount"), joins=[
                {"dataset": middle, "left_column": "customer", "right_column": "id"},
                {"dataset": last, "left_column": f"{middle}.region", "right_column": "id"}])
            same(r, want, 2)
        # Dates are text in every source, so buckets work on them too.
        for dataset in ("orders_csv", "orders_pg", "orders_pq", "customers_pg", "customers_pq"):
            column, number = ("day", "amount") if "orders" in dataset else ("seen", "balance")
            rows = [{**r, "m": r[column] and r[column].isoformat()[:7]} for r in (orders if "orders" in dataset else customers)]
            r = await query(dataset, group_by=[f"{column}:month"], aggregates=aggregates(number))
            same(r, expected(rows, ["m"], number), 1)
        print("  all joins match plain Python")

        # Clustering reads the same rows from every source, so it must find the same groups.
        found = []
        for dataset in ("customers_pg", "customers_pq"):
            error, reply = await call("find_groups", query={"dataset": dataset, "columns": ["age"], "k": 2})
            assert not error and len(reply["groups"]) == 2, reply
            found.append(reply["groups"])
        assert found[0] == found[1], found
        print("  clustering agrees for PostgreSQL and Parquet")

        await refused("two different databases", dataset="customers_pg", aggregates=[{"fn": "count"}],
                      join={"dataset": "regions_other", "left_column": "region", "right_column": "id"})
        # Text from the model is only compared, never run as SQL.
        for value in ("'; DROP TABLE sales.regions; --", "R0' OR '1'='1"):
            r = await query("customers_pg", aggregates=[{"fn": "count"}],
                            filters=[{"column": "region", "op": "eq", "value": value}])
            assert r["rows"] == [], r
        await refused("No column", dataset="regions_pg", aggregates=[{"fn": "count"}], group_by=["name FROM sales.regions; --"])

        # Wayang leaves database connections open; many questions must not use them all up.
        for _ in range(120 if platforms == ["java"] else 5):
            await query("regions_pg", aggregates=[{"fn": "count"}])
        error, plan = await call("explain_query", query={"dataset": "customers_pg", "aggregates": [{"fn": "count"}]})
        assert not error and "PostgresProjectionOperator" in json.dumps(plan), plan

    everything = "\n".join(replies)
    for secret in (READER_PASSWORD, "SHOP_PG_PASSWORD", "jdbc:", "wayang_test_reader", "Person,"):
        assert secret not in everything, secret


def check_startup(folder, address):
    """A catalog that does not fit the real data stops the server, with a clear message and without the password."""
    def fails(message, change, password=READER_PASSWORD):
        catalog = make_catalog(address, ["java"])
        datasets = {d["name"]: d for d in catalog["datasets"]}
        change(catalog, datasets)
        (folder / "bad.json").write_text(json.dumps(catalog))
        env = {**os.environ, "WAYANG_MCP_CATALOG": str(folder / "bad.json"), "SHOP_PG_PASSWORD": password}
        if password is None:
            del env["SHOP_PG_PASSWORD"]
        r = subprocess.run([sys.executable, SERVER], env={k: v for k, v in env.items() if v is not None},
                           stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=120)
        assert r.returncode != 0 and message in r.stderr, (message, r.stderr[-3000:])
        assert r.stdout == "" and not (password and password in r.stderr), "leak"

    twins = [{"name": "id", "access": "key", "unique": True}]
    add = lambda **d: lambda c, _: c["datasets"].append({"name": "extra", "columns": twins, **d})
    pg = {"type": "postgres", "connection": "shop"}
    fails("not in the database", add(**pg, table="sales.regions; DROP TABLE sales.regions"))
    fails("not in the database", add(**pg, table='sales.regions" --'))
    fails("no column 'nope'", add(**pg, table="sales.regions", columns=[{"name": "nope"}]))
    fails("repeated values", add(**pg, table="twins"))
    fails("repeated values", add(type="parquet", path="my dåta/twins.parquet"))
    fails("microseconds", add(type="parquet", path="my dåta/nanos.parquet", columns=[]))
    fails("does not contain numbers", add(**pg, table="sales.regions", columns=[{"name": "name", "type": "number", "access": "public"}]))
    fails("can only be hidden", lambda c, d: d["customers_pq"]["columns"].append({"name": "tags", "access": "public"}))
    fails("unknown 'connection'", add(type="postgres", connection="nope", table="twins"))
    fails("not in the catalog", lambda c, d: c["connections"]["shop"].update(password="x"))
    fails("not in the catalog", lambda c, d: c["connections"]["shop"].update(url=c["connections"]["shop"]["url"] + "?password=x"))
    fails("Set the environment variable SHOP_PG_PASSWORD", lambda c, d: None, password=None)
    fails("authentication failed", lambda c, d: None, password="a-wrong-password")
    print("start-up checks: all passed")


with database() as address, tempfile.TemporaryDirectory() as tmp:
    data = make_data()
    folder = Path(tmp).resolve()
    fill_database(address, *data)
    write_files(folder / "my dåta", *data)
    check_startup(folder, address)
    asyncio.run(check_small_install(folder, address))
    asyncio.run(check_noise(folder, address))
    for platforms in (["java"], ["spark"], ["java", "spark"]):
        print(platforms)
        asyncio.run(check_answers(folder, address, data, platforms))
    with connect(address) as db:
        assert db.execute("SELECT count(*) FROM sales.regions").fetchone() == (4,), "the database is unchanged"
print("sources: all checks passed")
