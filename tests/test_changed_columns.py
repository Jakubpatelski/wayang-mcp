"""Check that a Parquet file or PostgreSQL table with changed columns is not used while the server runs.

test_privacy.py checks the same for CSV files. Needs WAYANG_MCP_CLASSPATH, Docker, and:
pip install pyarrow "psycopg[binary]". Run: python tests/test_changed_columns.py
"""
import asyncio
import json
import os
import secrets
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from mcp import Client, StdioServerParameters

SERVER = str(Path(__file__).resolve().parent.parent / "server/server.py")
CONTAINER = "wayang-mcp-test-columns"
PEOPLE = {"id": [f"p{i}" for i in range(40)], "city": ["Aarhus"] * 40, "age": [30.0] * 40}
COLUMNS = [{"name": "id"}, {"name": "city", "access": "public"}, {"name": "age", "type": "number", "access": "public"}]


async def check(folder, catalog, changes, reset):
    """Each change is made while the server runs. None means that it is harmless, so the answer must stay right."""
    (folder / "catalog.json").write_text(json.dumps(catalog))
    env = {**os.environ, "WAYANG_MCP_CATALOG": str(folder / "catalog.json")}
    async with Client(StdioServerParameters(command=sys.executable, args=[SERVER], env=env)) as client:
        async def ask():
            r = await client.call_tool("run_query", {"query": {
                "dataset": "people", "group_by": ["city"], "aggregates": [{"fn": "count"}, {"fn": "avg", "column": "age"}]}})
            return r.content[0].text if r.is_error else json.loads(r.content[0].text)["rows"]

        for name, change, expected in changes:
            assert await ask() == [["Aarhus", 40, 30.0]], name
            change()
            answer = await ask()
            assert answer == [["Aarhus", 40, 30.0]] if expected is None else expected in answer, (name, answer)
            reset()


def parquet(folder):
    file = folder / "people.parquet"
    write = lambda table: pq.write_table(pa.table(table), file)
    reset = lambda: write(PEOPLE)
    reset()
    changes = [
        ("other order", lambda: write({k: PEOPLE[k] for k in ("city", "id", "age")}), "have changed"),
        ("renamed", lambda: write({("town" if k == "city" else k): v for k, v in PEOPLE.items()}), "have changed"),
        ("dropped", lambda: write({k: PEOPLE[k] for k in ("id", "age")}), "have changed"),
        ("other type", lambda: write({**PEOPLE, "age": ["thirty"] * 40}), "have changed"),
        ("file gone", file.unlink, "cannot be read")]
    for platform in ("java", "spark"):
        dataset = {"name": "people", "type": "parquet", "path": "people.parquet", "subject": "id", "columns": COLUMNS}
        asyncio.run(check(folder, {"platforms": [platform], "datasets": [dataset]}, changes, reset))
    print("Parquet: changed columns are refused")


def postgres(folder, port, password):
    address = f"postgresql://postgres:{password}@127.0.0.1:{port}/postgres"
    for attempt in range(60):  # a new container needs a moment
        try:
            db = psycopg.connect(address, autocommit=True)
            break
        except psycopg.OperationalError:
            if attempt == 59:
                raise
            time.sleep(1)

    def create(columns):
        db.execute("DROP TABLE IF EXISTS people")
        db.execute(f"CREATE TABLE people AS SELECT {columns} FROM generate_series(1, 40) i")

    same = "'p' || i AS id, 'Aarhus' AS city, 30::int AS age"
    reset = lambda: create(same)
    reset()
    changes = [
        # Columns are read by name here, so these two are harmless.
        ("other order", lambda: create("30::int AS age, 'Aarhus' AS city, 'p' || i AS id"), None),
        ("one more column", lambda: db.execute("ALTER TABLE people ADD COLUMN extra text"), None),
        ("renamed", lambda: db.execute("ALTER TABLE people RENAME city TO town"), "have changed"),
        ("dropped", lambda: db.execute("ALTER TABLE people DROP COLUMN age"), "have changed"),
        ("other type", lambda: db.execute("ALTER TABLE people ALTER age TYPE text"), "have changed"),
        ("table gone", lambda: db.execute("DROP TABLE people"), "cannot be read")]
    os.environ["TEST_COLUMNS_PASSWORD"] = password
    connection = {"url": f"jdbc:postgresql://127.0.0.1:{port}/postgres", "user": "postgres", "password_env": "TEST_COLUMNS_PASSWORD"}
    dataset = {"name": "people", "type": "postgres", "connection": "db", "table": "people", "subject": "id", "columns": COLUMNS}
    asyncio.run(check(folder, {"connections": {"db": connection}, "datasets": [dataset]}, changes, reset))

    # Noise mode: the same table cannot be private under one name and exact under another.
    exact = {k: v for k, v in dataset.items() if k != "subject"} | {"name": "again", "about_people": False}
    for datasets in ([dataset, exact], [exact, dataset]):
        (folder / "catalog.json").write_text(json.dumps(
            {"policy": {"privacy": "noise"}, "connections": {"db": connection}, "datasets": datasets}))
        r = subprocess.run([sys.executable, SERVER], stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=60,
                           env={**os.environ, "WAYANG_MCP_CATALOG": str(folder / "catalog.json")})
        assert r.returncode != 0 and "not supported for PostgreSQL data about people" in r.stderr, r.stderr[-1500:]
    print("PostgreSQL: changed columns are refused")


with tempfile.TemporaryDirectory() as tmp:
    parquet(Path(tmp))
    password = secrets.token_hex(12)
    subprocess.run(["docker", "run", "-d", "--rm", "--name", CONTAINER, "-e", "POSTGRES_PASSWORD", "-p", "127.0.0.1::5432",
                    "postgres:16-alpine"], check=True, stdout=subprocess.DEVNULL,
                   env={**os.environ, "POSTGRES_PASSWORD": password})
    try:
        port = subprocess.run(["docker", "port", CONTAINER, "5432"], check=True, capture_output=True, text=True).stdout
        postgres(Path(tmp), port.strip().split(":")[-1], password)
    finally:
        subprocess.run(["docker", "stop", CONTAINER], check=True, stdout=subprocess.DEVNULL)
print("changed columns: all checks passed")
