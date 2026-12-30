"""MCP server for Apache Wayang.

Speaks MCP to the AI app on one side and one-line JSON to the Java engine on the other.
The model gets four read-only tools; it never sends code and never receives raw rows.
"""

import json
import os
import subprocess
import sys
import threading
from pathlib import Path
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
        "sun.util.calendar",  # for dates; missing from Wayang's list
    )
]


def find_java() -> str:
    """The desktop extension installs its own Java (the jdk4py package); otherwise use the one on this machine."""
    try:
        import jdk4py
        return str(jdk4py.JAVA)
    except ImportError:
        home = os.environ.get("JAVA_HOME")
        return os.path.join(home, "bin", "java") if home else "java"


class EngineError(Exception):
    """The Java process could not start."""


class Engine:
    """The Java process that runs Wayang. Kept running, because JVM start-up is slow; restarted if it stops."""

    def __init__(self, classpath: str, catalog: str, timeout: float = 120):
        self._command = [find_java(), *ADD_OPENS, "-cp", classpath, "io.github.jakubpatelski.wayangmcp.Engine", catalog]
        self._timeout = timeout
        self._lock = threading.Lock()  # one request on the pipe at a time
        self._proc: subprocess.Popen | None = None

    def start(self) -> None:
        """(Re)start the process, which also reloads the catalog."""
        with self._lock:
            self._start()

    def _start(self) -> None:
        self._stop()
        try:
            self._proc = subprocess.Popen(
                self._command,
                stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=sys.stderr, text=True, encoding="utf-8",
            )
        except OSError as e:
            raise EngineError(f"Java could not be started: {e}") from e
        if not self._exchange(None):
            self._stop()
            raise EngineError("The Wayang engine did not start; see the messages above.")

    def _stop(self) -> None:
        if self._proc:
            self._proc.kill()
            self._proc.wait()
            self._proc = None

    def _exchange(self, line: str | None) -> str:
        """Send a line, if any, and wait for the reply. Empty if the process stopped or ran out of time."""
        timer = threading.Timer(self._timeout, self._proc.kill)
        timer.start()
        try:
            if line is not None:
                self._proc.stdin.write(line + "\n")
                self._proc.stdin.flush()
            return self._proc.stdout.readline()
        except OSError:
            return ""
        finally:
            timer.cancel()

    def ask(self, **request: Any) -> dict[str, Any]:
        with self._lock:
            if self._proc is None or self._proc.poll() is not None:
                try:
                    self._start()
                except EngineError as e:
                    print(e, file=sys.stderr)
                    raise ToolError("The Wayang engine cannot start. Details are in the server log.") from None
            line = self._exchange(json.dumps(request))
            if not line:
                self._stop()
        reply = json.loads(line) if line else {"failed": True}
        if "failed" in reply:
            raise ToolError(f"The query was stopped: it failed or took longer than {self._timeout:g} seconds. "
                            "Try a simpler query.")
        if "error" in reply:
            raise ToolError(reply["error"])
        return reply


class Join(BaseModel):
    dataset: str = Field(description="Lookup dataset to join")
    left_column: str = Field(description="Key column in the main dataset; in 'joins' also 'dataset.column' of an "
                                         "earlier lookup dataset")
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
    group_by: list[str] = Field(default=[], description=(
        "Columns of a joined dataset are written 'dataset.column'. Add ':year', ':quarter' or ':month' to a column with "
        "dates like 2024-03-31, or ':10' (any width) to a number column, to group into buckets: 'date:year', 'age:10'"))
    filters: list[Filter] = Field(default=[], description="All must hold")
    join: Join | None = None
    joins: list[Join] = Field(default=[], max_length=3, description="Instead of 'join', to use up to 3 lookup datasets")
    order_by: str | None = Field(default=None, description="An output column, such as 'avg_salary' or 'count'")
    descending: bool = True
    limit: int | None = None
    trend: bool = Field(default=False, description=(
        "Also return the trend over the one bucketed group_by column: first and last value, slope (best straight line) "
        "and average change, per bucket. The first and last bucket may cover only part of a period"))


mcp = MCPServer(
    "apache-wayang",
    instructions=(
        "Analyses private data that stays on this machine. Call list_datasets, then describe_dataset, then "
        "run_query. Only aggregates are returned, and groups with too few people are left out: when "
        "small_groups_suppressed is 'possibly', tell the user that small groups may be missing. "
        "When a reply says noisy, the numbers are deliberately inexact to protect people: give them with their margin "
        "from margin_95, say that small groups are missing, and do not call small differences real. Each new question "
        "uses up a privacy budget that only the owner of the data can reset, so plan a few good questions and tell the "
        "user how many are left. Asking for the same thing again returns the same answer and does not make it more exact."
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
    If 'noisy' is true, answers are inexact on purpose, min and max are not available, sum and avg need columns with
    'lower' and 'upper' (values outside are moved inside), and 'privacy_budget' says how many questions are left.
    """
    return engine.ask(action="describe", dataset=dataset)


@mcp.tool(annotations=READ_ONLY)
def run_query(query: Query) -> dict[str, Any]:
    """Run an aggregate query. Wayang picks the platform (such as Java Streams or Spark) that it expects to be fastest.

    A reply with 'noisy': true is inexact on purpose. 'margin_95' has, for each aggregate, one number per row: the noise
    is at most that large in 95 of 100 cases. null means too few people. It does not cover values moved inside the
    bounds, groups close to 'groups_shown_from_about' (those are probably too high), or people with more rows or groups than 'one_person_counts_for_at_most'. More aggregates in one query and
    smaller groups mean more noise. Changing only order_by, descending or limit is free; any other change costs budget.
    """
    return engine.ask(action="query", query=query.model_dump())


@mcp.tool(annotations=READ_ONLY)
def explain_query(query: Query) -> dict[str, Any]:
    """Show which platform and operators Wayang would choose for a query, without running it. Not for noisy datasets."""
    return engine.ask(action="explain", query=query.model_dump())


class FindGroups(BaseModel):
    dataset: str
    columns: list[str] = Field(min_length=1, max_length=5, description="Public number columns that define similarity")
    k: int = Field(default=3, ge=2, le=10, description="How many groups to look for")
    iterations: int = Field(default=10, ge=1, le=30)
    filters: list[Filter] = Field(default=[], description="All must hold")


def find_groups(query: FindGroups) -> dict[str, Any]:
    """Find groups of similar people (k-means clustering). Returns only each group's rounded size and averages.

    Fewer than k groups can come back. Who is in which group is never available.
    """
    return engine.ask(action="cluster", query=query.model_dump())


def add_optional_tools(catalog: str) -> None:
    """Tools that exist only if the catalog asks for them, for example "features": ["clustering"]."""
    try:
        features = json.loads(Path(catalog).read_text(encoding="utf-8")).get("features", [])
    except (OSError, ValueError):
        return  # the engine reports a broken catalog
    if "clustering" in features:
        mcp.tool(annotations=READ_ONLY)(find_groups)


def add_settings_page(data_dir: Path) -> Path:
    """Folder mode: the user picks datasets on a local page. The model may open that page but never use it."""
    from settings_page import SettingsPage

    page = SettingsPage(data_dir, reload=lambda: engine.start())

    @mcp.tool(annotations=ToolAnnotations(read_only_hint=True, open_world_hint=False))
    def open_data_settings() -> str:
        """Open the Ask Your Data settings: a page where the user chooses which CSV files and columns you may analyse.

        Use it when the user asks for their data settings (they mean this page, not the AI app's own privacy settings),
        wants to add, change or remove a dataset, or when list_datasets is empty. Only the user can make the choices.
        """
        if not page.open():
            raise ToolError("The settings page could not be opened. The server log says where the user can find its address.")
        return "The settings page is open in the user's browser. Ask them to choose there and click Save."

    return page.catalog


if __name__ == "__main__":
    classpath = os.environ.get("WAYANG_MCP_CLASSPATH") or str(Path(__file__).resolve().parent.parent / "lib" / "*")
    folder = os.environ.get("WAYANG_MCP_DATA_DIR")
    catalog = str(add_settings_page(Path(folder))) if folder else os.environ["WAYANG_MCP_CATALOG"]
    engine = Engine(classpath, catalog, float(os.environ.get("WAYANG_MCP_TIMEOUT", 120)))
    try:
        engine.start()
    except EngineError as e:
        if not folder:
            raise SystemExit(str(e))
        print(e, file=sys.stderr)  # keep running, so the user can repair the settings on the page
    add_optional_tools(catalog)
    mcp.run()  # stdio: the AI app starts this script and talks over stdin/stdout
