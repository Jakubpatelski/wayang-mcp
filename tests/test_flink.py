"""Checks Flink: alone, together with Java and Spark, and when something goes wrong.

Needs WAYANG_MCP_CLASSPATH and a JDK. Run: python tests/test_flink.py
"""
import ast
import asyncio
import json
import os
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

from mcp import Client, StdioServerParameters

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
sys.path.insert(0, str(ROOT / "server"))
sys.path.insert(0, str(HERE))
from server import ADD_OPENS, find_java  # noqa: E402  (these imports need the lines above)
from test_privacy import one_person_with_many_rows  # noqa: E402

# test_server.py starts its own runs at the bottom when it is imported, so take only what is above them.
# This way its check() is used exactly as it is, without a copy that could become different.
path = HERE / "test_server.py"
module = ast.parse(path.read_text(encoding="utf-8"))
module.body = [part for part in module.body if not isinstance(part, ast.For)]
shared = {"__name__": "test_server", "__file__": str(path)}
exec(compile(module, str(path), "exec"), shared)

COUNT = {"dataset": "employees", "aggregates": [{"fn": "count"}]}


def demo(folder, platforms, name="catalog.json"):
    """Demo data and a catalog that allows only these platforms."""
    subprocess.run([sys.executable, str(ROOT / "demo/make_data.py"), "2000", f"{folder}/data"], check=True)
    catalog = json.loads((ROOT / "demo/catalog.json").read_text(encoding="utf-8"))
    catalog["platforms"] = platforms
    Path(folder, name).write_text(json.dumps(catalog), encoding="utf-8")


def server(folder, classpath):
    env = {**os.environ, "WAYANG_MCP_CATALOG": f"{folder}/catalog.json", "WAYANG_MCP_CLASSPATH": classpath}
    return Client(StdioServerParameters(command=sys.executable, args=[str(ROOT / "server/server.py")], env=env))


def one_process(classpath):
    """Flink, Spark and Java really run in the same Java process, and give the same rows."""
    with tempfile.TemporaryDirectory() as tmp:
        for platform in ("java", "spark", "flink"):
            demo(tmp, [platform], f"catalog-{platform}.json")
        Path(tmp, "request.json").write_text(json.dumps({"action": "query", "query": {
            "dataset": "employees", "join": shared["JOIN"], "group_by": ["departments.name"],
            "aggregates": [shared["AVG"], {"fn": "count"}], "order_by": "avg_salary"}}), encoding="utf-8")
        javac = shutil.which("javac", path=str(Path(find_java()).parent)) or "javac"
        subprocess.run([javac, "-cp", classpath, "-d", f"{tmp}/classes", str(HERE / "OneProcess.java")], check=True)
        subprocess.run([find_java(), *ADD_OPENS, "-cp", f"{tmp}/classes{os.pathsep}{classpath}",
                        "io.github.jakubpatelski.wayangmcp.OneProcess", tmp], check=True)


async def failure_is_an_error(classpath):
    """A query that crashes inside Flink must be an error, not an answer with zero rows."""
    with tempfile.TemporaryDirectory() as tmp:
        demo(tmp, ["flink"])
        async with server(tmp, classpath) as client:
            assert not (await client.call_tool("run_query", {"query": COUNT})).is_error
            Path(tmp, "data/employees.csv").unlink()
            r = await client.call_tool("run_query", {"query": COUNT})
            assert r.is_error and "failed inside Wayang" in r.content[0].text, r
            assert tmp not in r.content[0].text, "the reason may only be in the log"


async def works_without_flink(classpath):
    """The desktop extension has no Flink libraries; the server must still start."""
    with tempfile.TemporaryDirectory() as tmp:
        demo(tmp, ["java", "flink"])
        jars = [str(j) for part in classpath.split(os.pathsep) if part.endswith("*")
                for j in Path(part).parent.glob("*.jar") if "flink" not in j.name]
        folders = [part for part in classpath.split(os.pathsep) if not part.endswith("*")]
        async with server(tmp, os.pathsep.join(folders + jars)) as client:
            r = await client.call_tool("run_query", {"query": COUNT})
            assert not r.is_error and json.loads(r.content[0].text)["platforms_used"] == ["Java Streams"], r


def parquet_needs_java_or_spark(classpath):
    """Wayang has no Parquet reader for Flink; the server must say so when it starts, and not fail at every question."""
    try:
        import pyarrow
        import pyarrow.parquet
    except ImportError:
        print("  Parquet check skipped: pyarrow is not installed")
        return
    with tempfile.TemporaryDirectory() as tmp:
        pyarrow.parquet.write_table(pyarrow.table({"n": [1.0]}), f"{tmp}/n.parquet")
        Path(tmp, "catalog.json").write_text(json.dumps({"platforms": ["flink"], "datasets": [
            {"name": "n", "type": "parquet", "path": "n.parquet", "columns": [{"name": "n", "type": "number"}]}]}))
        env = {**os.environ, "WAYANG_MCP_CATALOG": f"{tmp}/catalog.json", "WAYANG_MCP_CLASSPATH": classpath}
        start = subprocess.run([sys.executable, str(ROOT / "server/server.py")], env=env, stdin=subprocess.DEVNULL,
                               capture_output=True, text=True, timeout=60)
        assert start.returncode != 0 and "cannot read Parquet files with Flink" in start.stderr, start


classpath = os.environ["WAYANG_MCP_CLASSPATH"]
for platforms, mode in ((["flink"], "auto"), (["java", "spark", "flink"], "auto")):
    print(platforms, mode)
    asyncio.run(shared["check"](platforms, mode))
print("Flink, Spark and Java by turns in one process")
one_process(classpath)
asyncio.run(failure_is_an_error(classpath))
print("Noise mode on Flink")
with tempfile.TemporaryDirectory() as folder:
    demo(folder, ["flink"])
    asyncio.run(one_person_with_many_rows(folder, ["flink"]))
asyncio.run(works_without_flink(classpath))
parquet_needs_java_or_spark(classpath)
print("flink: all checks passed")
