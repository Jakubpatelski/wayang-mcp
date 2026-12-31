"""Checks that Wayang can choose Spark in the packed extension with Spark. Needs uv.

Run: python tests/test_spark_extension.py dist/wayang-data-spark-0.3.1.mcpb
"""
import asyncio
import json
import os
import sys
import tempfile
import urllib.request
import zipfile
from pathlib import Path

from mcp import Client, StdioServerParameters

TOTAL = {"dataset": "sales", "group_by": ["shop"], "aggregates": [{"fn": "sum", "column": "price"}], "order_by": "shop"}
COLUMNS = [{"name": "shop", "access": "public"}, {"name": "price", "type": "number", "access": "aggregate"}]


async def main(package):
    with tempfile.TemporaryDirectory() as tmp:
        app, fake = Path(tmp, "Claude app"), Path(tmp, "bin")  # a space in the path of the app itself is fine
        zipfile.ZipFile(package).extractall(app)
        fake.mkdir()
        for name in ("open", "xdg-open"):  # stands in for the browser
            (fake / name).write_text(f'#!/bin/sh\necho "$1" > "{tmp}/url"\n')
            (fake / name).chmod(0o755)
        config = json.loads((app / "manifest.json").read_text("utf-8"))["server"]["mcp_config"]

        async def use(folder, platforms, action):
            data = Path(tmp, folder)
            data.mkdir(exist_ok=True)
            (data / "sales.csv").write_text("shop,price\n" + "".join(f"s{i % 3},{i}\n" for i in range(300)))
            if platforms:
                (data / "catalog.json").write_text(json.dumps({"platforms": platforms, "datasets": [
                    {"name": "sales", "path": "sales.csv", "columns": COLUMNS}]}))
            fill = lambda s: s.replace("${__dirname}", str(app)).replace("${user_config.data_folder}", str(data))
            env = {k: v for k, v in os.environ.items() if not k.startswith(("WAYANG", "JAVA", "VIRTUAL_ENV"))}
            env |= {"PATH": f"{fake}:{env['PATH']}", **{k: fill(v) for k, v in config["env"].items()}}
            params = StdioServerParameters(command=config["command"], args=[fill(a) for a in config["args"]], env=env)
            async with Client(params) as client:
                async def call(tool, **args):
                    r = await client.call_tool(tool, args)
                    assert not r.is_error, r.content[0].text
                    return r.content[0].text
                await action(call, data)

        right = [[f"s{s}", float(sum(range(s, 300, 3)))] for s in range(3)]

        async def on_spark(call, data):
            reply = json.loads(await call("run_query", query=TOTAL))
            assert reply["platforms_used"] == ["Apache Spark"] and sorted(reply["rows"]) == right, reply

        def offers(*platforms):
            async def check(call, data):
                assert json.loads(await call("explain_query", query=TOTAL))["available_platforms"] == list(platforms)
                assert sorted(json.loads(await call("run_query", query=TOTAL))["rows"]) == right
            return check

        async def new_user(call, data):
            """Settings saved on the page let Wayang choose between both."""
            await call("open_data_settings")
            base, secret = Path(tmp, "url").read_text().strip().split("#")

            def http(path, body=None):
                request = urllib.request.Request(base + path, headers={"X-Secret": secret}, data=body)
                return urllib.request.urlopen(request, timeout=60).read().decode()

            state = json.loads(http("state"))
            for c in state["files"][0]["columns"]:
                c["access"] = {"shop": "public", "price": "aggregate"}[c["name"]]
            http("save", json.dumps({"min_group_size": 5, "datasets": state["files"], "version": state.get("version")}).encode())
            await offers("java", "spark")(call, data)

        await use("only_spark", ["spark"], on_spark)
        await use("new_user", None, new_user)
        await use("My files", ["java", "spark"], offers("java"))  # Spark cannot open this path, so it is left out
        print("extension with Spark: all checks passed")


asyncio.run(main(sys.argv[1]))
