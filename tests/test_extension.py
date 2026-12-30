"""End-to-end check of the packed desktop extension, installed like a new user would get it.

Needs uv. Run: python tests/test_extension.py dist/wayang-data-0.2.1.mcpb
"""
import asyncio
import json
import os
import signal
import subprocess
import sys
import tempfile
import urllib.error
import urllib.request
import zipfile
from pathlib import Path

from mcp import Client, StdioServerParameters

ROOT = Path(__file__).resolve().parent.parent


def http(url, secret=None, body=None, host=None):
    headers = {**({"X-Secret": secret} if secret else {}), **({"Host": host} if host else {})}
    request = urllib.request.Request(url, headers=headers, data=json.dumps(body).encode() if body else None)
    try:
        with urllib.request.urlopen(request, timeout=60) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()


async def main(package):
    with tempfile.TemporaryDirectory() as tmp:
        app, data, fake = Path(tmp, "Clåude app"), Path(tmp, "My døta files"), Path(tmp, "bin")
        zipfile.ZipFile(package).extractall(app)
        subprocess.run([sys.executable, str(ROOT / "demo/make_data.py"), "500", str(data / "work files")], check=True)
        (data / "excel.csv").write_text("team,points\n" + "".join(f"t{i % 2},{i}\n" for i in range(20)), "utf-8-sig")
        (data / "danish.csv").write_text("navn;løn\nA;1\n", "utf-8")
        Path(tmp, "outside.csv").write_text("a,b\n1,2\n")
        # Stands in for the browser: notes the address instead of opening it.
        fake.mkdir()
        for name in ("open", "xdg-open"):
            (fake / name).write_text(f'#!/bin/sh\necho noise\necho "$1" > "{tmp}/url"\n')
            (fake / name).chmod(0o755)

        settings = json.loads((app / "manifest.json").read_text("utf-8"))["server"]["mcp_config"]
        fill = lambda s: s.replace("${__dirname}", str(app)).replace("${user_config.data_folder}", str(data))
        env = {k: v for k, v in os.environ.items() if not k.startswith(("WAYANG", "JAVA", "VIRTUAL_ENV"))}
        env |= {"PATH": f"{fake}:{env['PATH']}", "WAYANG_MCP_TIMEOUT": "10", **{k: fill(v) for k, v in settings["env"].items()}}
        params = StdioServerParameters(command=settings["command"], args=[fill(a) for a in settings["args"]], env=env)

        async with Client(params) as client:
            async def call(tool, **args):
                r = await client.call_tool(tool, args)
                return r.is_error, r.content[0].text

            async def average():
                error, text = await call("run_query", query={
                    "dataset": "employees", "group_by": ["departments.name"], "aggregates": [{"fn": "avg", "column": "salary"}],
                    "join": {"dataset": "departments", "left_column": "department_id", "right_column": "id"}})
                return error, text if error else json.loads(text)

            assert len((await client.list_tools()).tools) == 5
            assert json.loads((await call("list_datasets"))[1]) == {"datasets": []}, "nothing is shared at first"

            # The model opens the page but never learns its address or secret.
            error, text = await call("open_data_settings")
            base, secret = Path(tmp, "url").read_text().strip().split("#")
            assert not error and secret not in text and base not in text, text
            assert http(base)[0] == 200 and http(base + "state")[0] == 403 and http(base + "state", "wrong")[0] == 403
            assert http(base + "state", secret, host="evil.example")[0] == 403
            assert http(base + "save", "wrong", {"min_group_size": 1})[0] == 403

            state = json.loads(http(base + "state", secret)[1])
            files = {f["path"]: f for f in state["files"]}
            assert set(files) == {"danish.csv", "excel.csv", "work files/departments.csv", "work files/employees.csv"}
            assert "commas" in files["danish.csv"]["problem"]
            assert all(c["access"] == "hidden" for f in files.values() for c in f["columns"]), "columns start hidden"
            assert {c["name"]: c["type"] for c in files["excel.csv"]["columns"]} == {"team": "string", "points": "number"}

            def allow(path, subject=None, **access):
                f = files[path]
                f["subject"] = subject
                for c in f["columns"]:
                    c["access"] = access.get(c["name"], "hidden")
                return f

            chosen = [allow("work files/employees.csv", "id", department_id="key", city="public", salary="aggregate"),
                      allow("work files/departments.csv", id="key", name="public"),
                      allow("excel.csv", team="public", points="aggregate")]
            save = lambda datasets, size=5: http(base + "save", secret, {"min_group_size": size, "datasets": datasets})
            assert save(chosen, 0)[0] == 400
            assert save([{**chosen[0], "name": "bad name!"}])[0] == 400
            assert save([{**chosen[0], "path": "../outside.csv"}])[0] == 400
            assert save([{**chosen[0], "columns": chosen[0]["columns"][1:]}])[0] == 400
            assert json.loads((await call("list_datasets"))[1]) == {"datasets": []}, "refused settings change nothing"
            assert save(chosen) == (200, '{"ok":true}')

            # Works at once, without a restart, and the privacy rules hold.
            error, reply = await average()
            assert not error and len(reply["rows"]) == 4 and reply["small_groups_suppressed"], reply
            for query in ({"group_by": ["name"]}, {"aggregates": [{"fn": "max", "column": "salary"}]}):
                error, text = await call("run_query", query={"dataset": "employees", "aggregates": [{"fn": "count"}], **query})
                assert error and ("No column" in text or "Policy" in text), text
            _, text = await call("run_query", query={"dataset": "excel", "group_by": ["team"], "aggregates": [
                {"fn": "count"}, {"fn": "sum", "column": "points"}]})
            assert sorted(json.loads(text)["rows"]) == [["t0", 10, 90.0], ["t1", 10, 100.0]], text

            # A crashed or stuck engine is replaced.
            def java():
                found = subprocess.run(["pgrep", "-f", str(data / "catalog.json")], capture_output=True, text=True)
                return int(found.stdout.split()[-1])
            os.kill(java(), signal.SIGKILL)
            await asyncio.sleep(0.5)
            assert not (await average())[0]
            os.kill(java(), signal.SIGSTOP)
            error, text = await average()
            assert error and "longer than 10 seconds" in text, text
            assert not (await average())[0]
            print("extension: all checks passed")


asyncio.run(main(sys.argv[1]))
