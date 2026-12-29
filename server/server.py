"""MCP server for Apache Wayang.

Speaks MCP to the AI app on one side and one-line JSON to the Java engine on the other.
The model gets four read-only tools; it never sends code and never receives raw rows.
"""

import json
import os
import subprocess
import sys
import threading
from typing import Any, Literal

from mcp.server.mcpserver import MCPServer
from mcp.server.mcpserver.exceptions import ToolError
from mcp.types import ToolAnnotations
from pydantic import BaseModel, Field

# Spark needs these on Java 17+ (same list as Wayang's own bin/wayang-submit).
ADD_OPENS = [
    f"--add-opens=java.base/{p}=ALL-UNNAMED"
    for p in (
        "java.nio", "sun.nio.ch", "java.lang", "java.util", "java.io", "java.lang.reflect",
        "sun.reflect.annotation", "java.util.concurrent", "java.net", "java.lang.invoke",
    )
]


class Engine:
    """The Java process that runs Wayang. Started once, because JVM start-up is slow."""

    def __init__(self, classpath: str, catalog: str):
        self._lock = threading.Lock()  # one request on the pipe at a time
        java = os.path.join(os.environ["JAVA_HOME"], "bin", "java") if os.environ.get("JAVA_HOME") else "java"
        self._proc = subprocess.Popen(
            [java, *ADD_OPENS, "-cp", classpath, "io.github.jakubpatelski.wayangmcp.Engine", catalog],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=sys.stderr, text=True, encoding="utf-8",
        )
        if not self._proc.stdout.readline():
            raise SystemExit("The Wayang engine did not start; see the messages above.")

    def ask(self, **request: Any) -> dict[str, Any]:
        with self._lock:
            try:
                self._proc.stdin.write(json.dumps(request) + "\n")
                self._proc.stdin.flush()
                line = self._proc.stdout.readline()
            except OSError:
                line = ""
        if not line:
            raise ToolError("The Wayang engine has stopped. Restart the MCP server.")
        reply = json.loads(line)
        if "error" in reply:
            raise ToolError(reply["error"])
        return reply


class Join(BaseModel):
    dataset: str = Field(description="Lookup dataset to join")
    left_column: str = Field(description="Key column in the main dataset")
    right_column: str = Field(description="Key column in the lookup dataset; must be unique there")


class Filter(BaseModel):
    column: str
    op: Literal["eq", "ne", "lt", "le", "gt", "ge", "in", "contains"]
    value: str | float | list[str | float] = Field(description="A list only for 'in'")


class Aggregate(BaseModel):
    fn: Literal["count", "sum", "avg", "min", "max"]
    column: str | None = Field(default=None, description="Omit only for a plain row count")


class Query(BaseModel):
    dataset: str
    aggregates: list[Aggregate] = Field(min_length=1)
    group_by: list[str] = Field(default=[], description="Columns of the joined dataset are written 'dataset.column'")
    filters: list[Filter] = Field(default=[], description="All must hold")
    join: Join | None = None
    order_by: str | None = Field(default=None, description="An output column, such as 'avg_salary' or 'count'")
    descending: bool = True
    limit: int | None = None


mcp = MCPServer(
    "apache-wayang",
    instructions=(
        "Analyses private data that stays on this machine. Call list_datasets, then describe_dataset, then "
        "run_query. Only aggregates are returned, and groups with too few people are left out: when "
        "small_groups_suppressed is true, tell the user the result is incomplete."
    ),
)
READ_ONLY = ToolAnnotations(read_only_hint=True, open_world_hint=False)
engine: Engine


@mcp.tool(annotations=READ_ONLY)
def list_datasets() -> dict[str, Any]:
    """List the datasets that can be analysed."""
    return engine.ask(action="list")


@mcp.tool(annotations=READ_ONLY)
def describe_dataset(dataset: str) -> dict[str, Any]:
    """Show a dataset's columns and what each may be used for.

    Access 'public' = filter, group, aggregate. 'aggregate' = only count, sum or avg. 'key' = only to join on.
    """
    return engine.ask(action="describe", dataset=dataset)


@mcp.tool(annotations=READ_ONLY)
def run_query(query: Query) -> dict[str, Any]:
    """Run an aggregate query. Wayang picks the platform (such as Java Streams or Spark) that it expects to be fastest."""
    return engine.ask(action="query", query=query.model_dump())


@mcp.tool(annotations=READ_ONLY)
def explain_query(query: Query) -> dict[str, Any]:
    """Show which platform and operators Wayang would choose for a query, without running it."""
    return engine.ask(action="explain", query=query.model_dump())


if __name__ == "__main__":
    engine = Engine(os.environ["WAYANG_MCP_CLASSPATH"], os.environ["WAYANG_MCP_CATALOG"])
    mcp.run()  # stdio: the AI app starts this script and talks over stdin/stdout
