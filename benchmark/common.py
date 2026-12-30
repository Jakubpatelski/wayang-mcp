"""Shared by the three benchmarks: demo data, a real MCP connection to the server, and a note of the machine used."""
import csv
import json
import os
import platform
import re
import subprocess
import sys
from contextlib import asynccontextmanager
from datetime import date
from pathlib import Path

from mcp import Client, StdioServerParameters
from mcp.client.stdio import stdio_client

ROOT = Path(__file__).resolve().parent.parent
RESULTS = Path(__file__).resolve().parent / "results"
LIB = ROOT / "engine/target/lib"
CLASSPATH = os.environ.get("WAYANG_MCP_CLASSPATH") or f"{ROOT / 'engine/target/classes'}{os.pathsep}{LIB}/*"
JOIN = {"dataset": "departments", "left_column": "department_id", "right_column": "id"}


def make_data(folder, employees):
    subprocess.run([sys.executable, str(ROOT / "demo/make_data.py"), str(employees), f"{folder}/data"], check=True)


def make_catalog(folder, name="catalog.json", base="catalog.json", platforms=("java",), policy=None, extra=()):
    """A demo catalog (base), with other platforms, privacy policy or extra datasets. Returns its path."""
    catalog = json.loads((ROOT / "demo" / base).read_text(encoding="utf-8"))
    catalog["platforms"] = list(platforms)
    catalog["policy"].update(policy or {})
    catalog["datasets"] += extra
    path = Path(folder, name)
    path.write_text(json.dumps(catalog, indent=2), encoding="utf-8")
    return path


def employees(folder):
    """The employees with their department's name, read by plain Python: the truth that answers are compared with."""
    def rows(name):
        with open(Path(folder, "data", name), newline="", encoding="utf-8") as f:
            yield from csv.DictReader(f)
    names = {d["id"]: d["name"] for d in rows("departments.csv")}
    for e in rows("employees.csv"):
        yield {"department": names[e["department_id"]], "city": e["city"], "hire_year": int(e["hire_year"]),
               "salary": float(e["salary"]) if e["salary"] else None}


@asynccontextmanager
async def server(catalog, log):
    """Start the MCP server like an AI app would. Gives a function: ask(query) -> (reply, None) or (None, error text)."""
    env = {**os.environ, "WAYANG_MCP_CLASSPATH": CLASSPATH, "WAYANG_MCP_CATALOG": str(catalog),
           "WAYANG_MCP_TIMEOUT": "600"}
    env.pop("WAYANG_MCP_DATA_DIR", None)
    params = StdioServerParameters(command=sys.executable, args=[str(ROOT / "server/server.py")], env=env)
    async with Client(stdio_client(params, errlog=log), read_timeout_seconds=600) as client:
        async def ask(query, tool="run_query"):
            r = await client.call_tool(tool, {"query": query})
            text = r.content[0].text
            return (None, text) if r.is_error else (json.loads(text), None)
        yield ask


def machine():
    """Lines for the summary: a time or a version means little without them."""
    def run(*command):
        try:
            done = subprocess.run(command, capture_output=True, text=True)
            return (done.stdout or done.stderr).strip()
        except OSError:
            return ""

    if sys.platform == "darwin":
        cpu, memory = run("sysctl", "-n", "machdep.cpu.brand_string"), int(run("sysctl", "-n", "hw.memsize") or 0)
    else:
        info = Path("/proc/cpuinfo")
        found = re.search(r"model name\s*:\s*(.*)", info.read_text()) if info.exists() else None
        cpu = found[1] if found else platform.processor()
        memory = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES") if hasattr(os, "sysconf") else 0

    sys.path.insert(0, str(ROOT / "server"))
    from server import find_java

    def version(jar):
        found = [re.search(r"-(\d[\d.]*)\.jar$", j.name) for j in LIB.glob(jar)]
        return found[0][1] if found and found[0] else "not installed"
    return [
        f"- Date: {date.today()}",
        f"- Machine: {cpu}, {os.cpu_count()} cores, {memory / 2**30:.0f} GB memory, {platform.platform()}",
        f"- Java: {run(find_java(), '-version').splitlines()[0]}; Python {platform.python_version()}",
        f"- Wayang {version('wayang-core-*.jar')}, Spark {version('spark-core_*.jar')}, "
        f"Flink {version('flink-core-1*.jar')}",
    ]


def table(header, rows):
    """A Markdown table."""
    lines = [header, ["---"] * len(header), *rows]
    return "\n".join("| " + " | ".join(str(c) for c in line) + " |" for line in lines)


def save(name, rows, summary):
    """Write results/<name>.csv (every measurement) and results/<name>.md (the summary)."""
    RESULTS.mkdir(exist_ok=True)
    with open(RESULTS / f"{name}.csv", "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(rows[0]), lineterminator="\n")
        w.writeheader()
        w.writerows(rows)
    (RESULTS / f"{name}.md").write_text(summary + "\n", encoding="utf-8")
    print(summary)
    print(f"\nWritten: {RESULTS / name}.csv and .md")
