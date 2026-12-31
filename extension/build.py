"""Pack the desktop extension: python extension/build.py [--spark] (build the engine first).

Without --spark, only the libraries in jars.txt go in: the ones the engine loads when it runs on Java Streams. If a new
feature needs another library, add it to that list. With --spark, everything except Flink goes in, so that Wayang can
choose between Java Streams and Spark. That makes the download about 370 MB instead of 30 MB.
"""
import json
import re
import sys
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
LIB = ROOT / "engine/target/lib"

jars = list((ROOT / "engine/target").glob("wayang-mcp-engine-*.jar"))
assert len(jars) == 1, "Build the engine first: ./mvnw -f engine/pom.xml clean package"
SPARK = "--spark" in sys.argv[1:]
if SPARK:
    jars += sorted(j for j in LIB.glob("*.jar") if "flink" not in j.name)
for name in [] if SPARK else (HERE / "jars.txt").read_text().split():
    match = [j for j in LIB.glob("*.jar") if re.fullmatch(re.escape(name) + r"-\d[\d.]*\.jar", j.name)]
    assert len(match) == 1, f"{name}: expected one library, found {match}"
    jars += match

manifest = json.loads((HERE / "manifest.json").read_text(encoding="utf-8"))
if SPARK:
    manifest["display_name"] = "Ask Your Data + Spark (unofficial, uses Apache Wayang)"
    manifest["server"]["mcp_config"]["env"]["WAYANG_MCP_PLATFORMS"] = "java,spark"
target = ROOT / "dist" / f"wayang-data-{'spark-' if SPARK else ''}{manifest['version']}.mcpb"
target.parent.mkdir(exist_ok=True)
with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as z:
    z.writestr("manifest.json", json.dumps(manifest, indent=2, ensure_ascii=False))
    for name in ("icon.png", "pyproject.toml", "uv.lock"):
        z.write(HERE / name, name)
    for name in ("server.py", "settings_page.py", "settings_page.html"):
        z.write(ROOT / "server" / name, f"server/{name}")
    z.write(ROOT / "LICENSE", "LICENSE")
    z.writestr("THIRD_PARTY.txt", "Libraries in lib/, each under its own licence (see META-INF in each file):\n"
               + "".join(f"- {j.name}\n" for j in sorted(jars[1:])))
    for jar in jars:
        z.write(jar, f"lib/{jar.name}")
print(target, f"{target.stat().st_size / 1e6:.0f} MB")
