# MCP server for Apache Wayang (prototype)

> **Unofficial prototype. Do not use it with sensitive data.** The privacy rules are basic (see [Limits](#limits)).
> This is an independent project, not affiliated with or endorsed by the Apache Software Foundation.

Lets an AI app ask questions about local CSV and Parquet files and PostgreSQL tables. Wayang runs the query on your machine and only
aggregates (counts, sums, averages) go back to the model.

```
AI app  <-- MCP -->  server/server.py  <-- JSON lines -->  engine (Java, Wayang)  -->  your files
```

## Install in Claude Desktop

1. Download one of these from the [releases page](https://github.com/Jakubpatelski/wayang-mcp/releases):
   - `wayang-data-….mcpb` (about 30 MB) runs queries on Java Streams. This is enough for most data on a laptop.
   - `wayang-data-spark-….mcpb` (about 370 MB) also contains Spark, and Wayang chooses between the two for every query.
2. Open it with Claude Desktop, click **Install** and choose a folder for your CSV files.
3. Ask Claude: *"Open the Ask Your Data settings."* A page opens in your browser. Tick the files you want to use and choose what
   the AI may do with each column. Everything starts hidden.
4. Ask a question about your data.

You do not need Java, Python or a terminal. The first start downloads them (about 60 MB).

The two files replace each other and use the same settings. After changing from the small one to the one with Spark, open
the settings page and save once; that switches Spark on. Spark is left out if the path of a data file contains a space or
a letter such as `å`, because Wayang 1.2.0 cannot open such files with Spark.

## Set up from source

You need Java 17, Python 3.11+ and Git. These commands are for macOS and Linux.

1. Get the code:

   ```bash
   git clone https://github.com/Jakubpatelski/wayang-mcp
   cd wayang-mcp
   ```

2. Build the engine. This downloads Wayang 1.2.0 and its libraries (about 400 MB, first time only):

   ```bash
   ./mvnw -f engine/pom.xml clean package
   ```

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
   .venv/bin/python tests/test_analysis.py
   .venv/bin/python tests/test_privacy.py    # takes a few minutes
   ```

   Lines such as `Tool 'run_query' failed: ... Policy` are expected: the tests check that forbidden queries are refused.

5. Optional: pack the desktop extension, and test it (needs [uv](https://docs.astral.sh/uv/)):

   ```bash
   .venv/bin/python extension/build.py           # small, Java Streams only
   .venv/bin/python extension/build.py --spark   # with Spark
   .venv/bin/python tests/test_extension.py dist/wayang-data-0.3.1.mcpb
   .venv/bin/python tests/test_spark_extension.py dist/wayang-data-spark-0.3.1.mcpb
   ```

## Connect an AI app to the source version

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

With the settings page: set `WAYANG_MCP_DATA_DIR` to a folder of CSV files instead of setting `WAYANG_MCP_CATALOG`.
The desktop extension works this way.

By hand: write a `catalog.json` like `demo/catalog.json`, in a folder outside this project so that your data never ends
up on GitHub, and point `WAYANG_MCP_CATALOG` to it. Each column has an `access` level; a column with none is hidden.

| Access | The model may |
|---|---|
| `public` | filter, group and aggregate |
| `aggregate` | only count, sum or average it |
| `key` | only join on it |
| `hidden` | not use it or learn that it exists |

Set `subject` to the column that identifies a person. Groups with fewer than `min_group_size` different people are
left out. Without `subject`, every row counts as a different person, which is unsafe if people appear in several rows.
If a joined dataset has a `subject` too, a group needs that many different people from each of them.

### Parquet and PostgreSQL

These need the project set up from source; the desktop extension leaves them out to stay small. One question can join CSV
files, Parquet files and PostgreSQL tables.

- **Parquet:** add `"type": "parquet"` and a `path` to the dataset.
- **PostgreSQL:** make a database user that can read only the columns you want to use:

  ```sql
  CREATE ROLE wayang_reader LOGIN PASSWORD '...';
  GRANT USAGE ON SCHEMA public TO wayang_reader;
  GRANT SELECT (id, city, age) ON customers TO wayang_reader;
  ```

  Then add the connection and the dataset to `catalog.json`:

  ```json
  "connections": {
    "shop": { "url": "jdbc:postgresql://localhost:5432/shop", "user": "wayang_reader", "password_env": "SHOP_PG_PASSWORD" }
  },
  "datasets": [
    { "name": "customers", "type": "postgres", "connection": "shop", "table": "customers", "subject": "id", "columns": [
      { "name": "id", "access": "key", "unique": true },
      { "name": "city", "access": "public" },
      { "name": "age", "type": "number", "access": "public" } ] }
  ]
  ```

  Put the password in the environment variable `SHOP_PG_PASSWORD` (in `env` in the AI app's settings), never in the
  catalog. For another schema, write `"table": "sales.customers"`. If the database cannot be reached when the server
  starts, the server stops.

Dates are shown as `2024-01-31`, and timestamps with a time zone in UTC. `unique` is checked only when the server starts.

## What the model can ask

- **Joins:** up to three lookup datasets in one query (`joins`), also as a chain such as employees → departments →
  regions. The lookup key must be unique, so no person's row is ever repeated.
- **Buckets:** group a date by `date:year`, `date:quarter` or `date:month`, and a number by a width, such as `age:10`.
  Dates must be text like `2024-03-31`; a time after it is ignored. The column must be `public`.
- **Trends:** `trend: true` adds the first and last value, the slope and the average change per bucket. They are
  calculated only from the rows in the same answer.
- **Clusters (off by default):** the `find_groups` tool finds groups of similar people with k-means. Switch it on with
  `"features": ["clustering"]` at the top level of `catalog.json` and restart the server. It accepts only `public`
  number columns, and returns only rounded group sizes and averages. A person with several rows counts once, at their
  average. The loop runs on Java Streams and Spark; Wayang's own `KMeansOperator` runs only on Spark.

With `"privacy": "noise"` (below), several joins, buckets, trends and clusters are refused.

## Platforms

`"platforms"` in the catalog can contain `"java"`, `"spark"` and `"flink"`; Wayang chooses between them. All three work in
one process. We advise `["java", "spark"]`: in our measurements, adding Flink made Wayang choose slower plans. Flink cannot
read Parquet by itself, and reads PostgreSQL through Java.

See [benchmark/README.md](benchmark/README.md) for speed, privacy attacks and questions to Claude.

## Privacy modes

`"privacy"` in the `policy` part of the catalog (or the first question on the settings page) chooses the mode:

- **`"threshold"`** (default): answers are exact and small groups are left out. Someone can still compare answers: the
  total salary of everybody minus the total of each department shown is the exact total of a hidden department. Exact
  counts work the same way: everybody minus everybody outside Nuuk tells whether one person lives in Nuuk.
- **`"noise"`**: every answer about people gets random noise, and there is a limit on how much can be asked. This is
  *differential privacy*: adding or removing one person changes the chance of any answer only a little.
  Try it with `demo/catalog-noise.json`.

```json
"policy": { "min_group_size": 5, "max_rows": 100, "privacy": "noise", "epsilon_per_query": 0.5, "epsilon_budget": 10 }
```

*Epsilon* says how much an answer may reveal about one person: lower means more noise. These defaults allow 20 questions
per dataset. Averages over hundreds of people stay useful. Groups of fewer than about 30 to 90 people are usually left out;
more aggregates in one question mean more noise and a higher limit. A total epsilon of 10 is a weak promise on paper; use 1 to 5 if the
data matters.

**What noise mode needs.** The server does not start if something is missing.

| Setting | Meaning |
|---|---|
| `"subject": "id"` on a dataset | The column that identifies a person. Rows without a person are left out |
| or `"one_row_per_person": true` | There is no such column, but nobody has two rows. This is your promise; it is not checked |
| or `"about_people": false` | Not about people: answers stay exact, the usual rules apply, and there is no budget |
| `"lower"`, `"upper"` on a column | Lowest and highest plausible value. Required for `aggregate` number columns; a `public` number column without them cannot be summed or averaged. Use general knowledge, not the data: bounds taken from the data leak it |
| `"max_rows_per_person"` (default 1) | One person counts for at most this many rows in a group. Someone with more rows is scaled down, so with 1, `count` counts people |
| `"max_groups_per_person"` (default 1) | One person counts in at most this many groups, chosen at random |

**How it works.** For each person, Wayang moves values inside the bounds and applies the two limits. Then the engine adds
noise that is large enough to hide the largest possible person. A group is shown only if its *noisy* number of people is
large enough, so small groups are usually left out. Rows, margins and averages are calculated from noisy numbers only.

**Joining two datasets about people** is possible on the person only. Before the join, each person keeps at most
`max_rows_per_person` (the setting of the lookup dataset) of its rows that pass the filters, chosen at random for every
question. So with the default 1, somebody with five hospital visits is joined with one of them. Visits that look the same
in the columns used count as one choice, so rare visits are picked too often and such answers can be skewed. The guarantee stays the same: the choice
depends on this person's rows only, and the two limits above are applied after the join. Without this step, someone with
6,000 rows in both datasets would give 36 million joined rows, and the waiting time would show it. A dataset about people
cannot be joined with itself.

**What `public` means here.** The model may filter and group by the column, and sees a value once enough people share it.
Counts and sums of public columns are noisy too, and `min` and `max` are refused, because they are one person's value.

**The guarantee.** With the default settings, one question on a dataset is (0.5, 0.000001)-differentially private for
adding or removing one person with all their rows, and twenty questions together are (10, 0.00002), apart from running
time, failures and the settings themselves. It holds while the file keeps its columns, if `subject` really identifies
people, and if the bounds and the promises above do not come from the data. It is per dataset: somebody who is in two
datasets can lose the budget of both. With other settings, at most 100 questions per dataset are allowed.

In every mode, the server compares the columns with those at start-up, before and after each question, and refuses to
answer if they changed. Check the settings and restart it after changing columns.

**What it does not cover.**

- **Time.** How long an answer takes, and whether it fails or runs out of time, depends on the data and is outside the
  guarantee. In principle it can answer a yes/no question about one person. The known ways to do that are closed:
  long filters are refused, every filter is tested on every row, noisy replies wait for a whole number of half seconds,
  and failing gives the same message as being too slow. That makes it harder, not impossible: rows that pass the filters still
  cost a little more than rows that do not. This matters if **one person has very many rows**. On the test laptop the
  difference was about 35 ms for one person with 100,000 rows and 100 ms with 300,000, in a join with many columns.
  Someone who adds filters until the answer takes almost half a second can then see an extra step. Without a join it
  was about 20 ms with 100,000 rows, 75 ms with 300,000 and 250 ms with 1,000,000. Slower computers, and a high `max_rows_per_person`, show it with fewer rows. Do not use
  noise mode if one person can have tens of thousands of rows.
- An AI app that can read or write files can read the data and the budget file itself. Keep both out of its reach.
- A copy of a data file has its own budget, and so does the same file in a catalog in another folder. Changing the data
  does not give a new budget.
- A number of people just above the limit for showing a group is probably too high, by more than the margin says.
- PostgreSQL data about people cannot be used in noise mode; CSV and Parquet files can.
- Switching back to `"threshold"` gives exact answers again, without a budget.
- The noise uses exact whole-number arithmetic and a secure random source, because the simple method with decimal numbers
  is known to leak. The code has not been checked by an expert.

### Reset the budget

`privacy-budget.json`, next to the catalog, says how much of each dataset's budget is used. It survives restarts, and no
MCP tool can change it. To see or reset it, run this yourself in a terminal, with the path of your catalog:

```bash
java -cp "$WAYANG_MCP_CLASSPATH" io.github.jakubpatelski.wayangmcp.Budget demo/catalog-noise.json
```

If you use the desktop extension, close Claude and delete `privacy-budget.json` in your data folder; that resets all
datasets. Every reset weakens the guarantee: old and new answers together reveal more than either does alone.

## Where things are

| File | Job |
|---|---|
| `server/server.py` | The MCP tools; starts the engine, and restarts it if it stops or takes over 120 seconds |
| `server/settings_page.py`, `.html` | The local page where the user chooses what the AI may use |
| `extension/` | Packs everything into one file for Claude Desktop |
| `engine/.../Query.java` | Checks a request against the privacy rules |
| `engine/.../Planner.java` | Builds the Wayang plan |
| `engine/.../Engine.java` | Runs plans, drops small groups, formats results |
| `engine/.../Catalog.java` | Loads the catalog |
| `engine/.../Sources.java`, `Postgres.java`, `ParquetFiles.java` | Read the three kinds of data |
| `engine/.../FlinkSupport.java` | Works around problems of Wayang 1.2.0 with Flink |
| `engine/.../Bucket.java`, `Trend.java` | Date and number buckets, and the trend over them |
| `engine/.../Clustering.java` | k-means as a Wayang loop |
| `engine/.../Privacy.java` | Noise mode: settings, and the gate that refuses every analysis it does not know |
| `engine/.../PersonPlanner.java` | Noise mode: the Wayang plan that limits what one person can add |
| `engine/.../Draw.java`, `Work.java` | Noise mode: keeps a few random rows or groups per person; counts work for the tests |
| `engine/.../NoisyQuery.java`, `Noise.java` | Noise mode: adds the noise, leaves out groups, writes the reply |
| `engine/.../Budget.java` | Noise mode: how much has been asked |
| `benchmark/` | Measures speed, privacy attacks and the answers of Claude |

## Limits

- **Privacy is never perfect.** By default someone can still learn about one person by comparing several allowed
  queries. Noise mode makes that much harder; see [Privacy modes](#privacy-modes) for what it does not cover.
- The rules only cover this server. An AI app that can read files itself, such as Claude Code, can open the CSV files
  directly, so keep private data where the app cannot reach it.
- Results do go to the model, so do not mark a column `public` if its values are secret.
- At most three joins per query, and only one PostgreSQL database per query.
- CSV files must be UTF-8, separated by commas, without line breaks inside cells. Lines with more or fewer cells than the
  first line are left out; the log says how many. Spark cannot open a CSV file if its path contains a space or a letter
  such as `å`; if Java Streams is allowed too, Spark is then left out.
- Parquet column names may only have letters, digits and `_`. Nanosecond timestamps and time-of-day columns are refused;
  in pandas, use `coerce_timestamps="us"`.
- PostgreSQL arrays, JSON, `time` and domain types can only be hidden. On Java Streams, the columns a query needs are
  loaded into memory. Tested with PostgreSQL 16 only, and without SSL.
- Numbers used as text or keys lose zeros at the end in PostgreSQL and Parquet, so 5.00 there matches `5` in a CSV file.
- `find_groups` never says that a small group was left out, but getting fewer groups than asked for can be a hint.
- One query runs at a time.
- Catalog errors stop the server at start-up; look in the AI app's MCP log.

## License

[Apache License 2.0](LICENSE). Apache Wayang is a project of the Apache Software Foundation.
