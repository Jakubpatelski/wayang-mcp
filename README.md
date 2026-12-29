# MCP server for Apache Wayang (prototype)

> **Unofficial prototype. Do not use it with sensitive data.** The privacy rules are basic (see [Limits](#limits)).
> This is an independent project, not affiliated with or endorsed by the Apache Software Foundation.

Lets an AI app ask questions about local CSV files. Wayang runs the query on your machine and only
aggregates (counts, sums, averages) go back to the model.

```
AI app  <-- MCP -->  server/server.py  <-- JSON lines -->  engine (Java, Wayang)  -->  your files
```

## Set up

You need Java 17, Python 3.10+ and Git. These commands are for macOS and Linux.
Start in the folder that contains `wayang-mcp`, so that `wayang` ends up next to it.

1. Build Wayang from source (first time only; it downloads a lot):

   ```bash
   git clone https://github.com/apache/wayang
   cd wayang
   git checkout f468407c548c4fd33888e4c13017c224b58dab75
   ./mvnw clean install -DskipTests
   cd ..
   ```

   This is the Wayang version the project was tested with. Newer ones may work too.

2. Build the engine. If the version in Wayang's `pom.xml` is not `1.2.1-SNAPSHOT`, change
   `wayang.version` in `engine/pom.xml` first.

   ```bash
   cd wayang
   ./mvnw -f ../wayang-mcp/engine/pom.xml clean package
   cd ../wayang-mcp
   ```

   Run `mvnw` from inside `wayang`: it looks for its own files starting from the folder you are in.

3. Install the Python part and make the demo data:

   ```bash
   python3 -m venv .venv
   .venv/bin/pip install -r server/requirements.txt
   .venv/bin/python demo/make_data.py
   ```

4. Run the tests:

   ```bash
   export WAYANG_MCP_CLASSPATH="$PWD/engine/target/classes:$PWD/engine/target/lib/*"
   .venv/bin/python tests/test_server.py
   ```

   Lines such as `Tool 'run_query' failed: ... Policy` are expected: the tests check that forbidden queries are refused.

## Connect an AI app

**Claude Code:** run this in the `wayang-mcp` folder, then restart Claude Code and check the connection with `/mcp`:

```bash
claude mcp add wayang --scope local \
  --env WAYANG_MCP_CLASSPATH="$PWD/engine/target/classes:$PWD/engine/target/lib/*" \
  --env WAYANG_MCP_CATALOG="$PWD/demo/catalog.json" \
  -- "$PWD/.venv/bin/python" "$PWD/server/server.py"
```

**Other apps:**

Apps that read an `mcpServers` JSON file, such as Claude Desktop, need this (replace `/FULL/PATH`):

```json
{
  "mcpServers": {
    "wayang": {
      "command": "/FULL/PATH/wayang-mcp/.venv/bin/python",
      "args": ["/FULL/PATH/wayang-mcp/server/server.py"],
      "env": {
        "WAYANG_MCP_CLASSPATH": "/FULL/PATH/wayang-mcp/engine/target/classes:/FULL/PATH/wayang-mcp/engine/target/lib/*",
        "WAYANG_MCP_CATALOG": "/FULL/PATH/wayang-mcp/demo/catalog.json"
      }
    }
  }
}
```

If the app cannot find Java 17, add `"JAVA_HOME"` to `env`. Then ask: *"What is the average salary per department?"*

On Windows, use `;` instead of `:` in the classpath, and `.venv\Scripts\python.exe`.

## Use your own data

Edit `demo/catalog.json`. Each column has an `access` level; a column with none is hidden.

| Access | The model may |
|---|---|
| `public` | filter, group and aggregate |
| `aggregate` | only count, sum or average it |
| `key` | only join on it |
| `hidden` | not use it or learn that it exists |

Set `subject` to the column that identifies a person. Groups with fewer than `min_group_size` different people are
left out. Without `subject`, every row counts as a different person, which is unsafe if people appear in several rows.

## Where things are

| File | Job |
|---|---|
| `server/server.py` | The four MCP tools |
| `engine/.../Query.java` | Checks a request against the privacy rules |
| `engine/.../Planner.java` | Builds the Wayang plan |
| `engine/.../Engine.java` | Runs plans, drops small groups, formats results |
| `engine/.../Catalog.java` | Loads the catalog |

## Limits

- **Privacy is basic.** Someone can still learn about one person by comparing several allowed queries. The usual fix
  is a query budget or differential privacy; neither is implemented.
- The rules only cover this server. An AI app that can read files itself, such as Claude Code, can open the CSV files
  directly, so keep private data where the app cannot reach it.
- Results do go to the model, so do not mark a column `public` if its values are secret.
- CSV files only, one join per query, no line breaks inside cells, and no database sources yet.
- One query runs at a time.
- Catalog errors stop the server at start-up; look in the AI app's MCP log.

## License

[Apache License 2.0](LICENSE). Apache Wayang is a project of the Apache Software Foundation.
