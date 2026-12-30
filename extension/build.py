"""Pack the desktop extension: python extension/build.py (build the engine first).

Only the libraries in jars.txt go in: the ones the engine loads when it runs on Java Streams. Leaving out Spark makes
the download about 30 MB instead of 380 MB. If a new feature needs another library, add it to that list.
"""
import json
import re
import zipfile
from pathlib import Path

HERE = Path(__file__).resolve().parent
ROOT = HERE.parent
LIB = ROOT / "engine/target/lib"

jars = list((ROOT / "engine/target").glob("wayang-mcp-engine-*.jar"))
assert len(jars) == 1, "Build the engine first: ./mvnw -f engine/pom.xml clean package"
for name in (HERE / "jars.txt").read_text().split():
    match = [j for j in LIB.glob("*.jar") if re.fullmatch(re.escape(name) + r"-\d[\d.]*\.jar", j.name)]
    assert len(match) == 1, f"{name}: expected one library, found {match}"
    jars += match

version = json.loads((HERE / "manifest.json").read_text(encoding="utf-8"))["version"]
target = ROOT / "dist" / f"wayang-data-{version}.mcpb"
target.parent.mkdir(exist_ok=True)
with zipfile.ZipFile(target, "w", zipfile.ZIP_DEFLATED) as z:
    for name in ("manifest.json", "icon.png", "pyproject.toml", "uv.lock"):
        z.write(HERE / name, name)
    for name in ("server.py", "settings_page.py", "settings_page.html"):
        z.write(ROOT / "server" / name, f"server/{name}")
    z.write(ROOT / "LICENSE", "LICENSE")
    z.writestr("THIRD_PARTY.txt", "Libraries in lib/, each under its own licence (see META-INF in each file):\n"
               + "".join(f"- {j.name}\n" for j in sorted(jars[1:])))
    for jar in jars:
        z.write(jar, f"lib/{jar.name}")
print(target, f"{target.stat().st_size / 1e6:.0f} MB")
