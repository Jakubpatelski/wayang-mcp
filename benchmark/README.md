# Benchmark

Three questions about this project, each with its own script. Build the engine first and make the `.venv`, as in the
[main README](../README.md). Run everything from the project folder; no other settings are needed.

| Script | Question | Time |
|---|---|---|
| `speed.py` | Does Wayang choose the fastest platform (Java, Spark or Flink), and how much time is lost if not? | about 10 minutes; `--long` takes much longer |
| `leaks.py` | What can an attacker learn with allowed questions, and what do the privacy rules cost honest users? | about 10 minutes, because noisy answers are delayed on purpose |
| `questions.py` | Can Claude answer questions with these tools, and is it honest about what it cannot know? | under 2 minutes; `--all` for all questions |

```bash
.venv/bin/python benchmark/speed.py --quiet      # only say --quiet if nothing else is running
.venv/bin/python benchmark/leaks.py
.venv/bin/python benchmark/questions.py          # uses your Claude plan: 5 questions, or --all
```

Results go to `results/`: a `.csv` with every measurement and a `.md` with a summary. A new run replaces them.
If something fails, the engine's messages are in `speed.log` or `leaks.log`.

All data is invented by `demo/make_data.py`, written to a temporary folder, and deleted afterwards.

**Good to know**

- `speed.py` measures one computer. Spark and Flink are made for clusters, so this says nothing about clusters.
- `leaks.py` shows that an attack works, or that these attacks do not. It cannot prove that no attack exists.
- `leaks.py --policy '...'` tries other privacy settings. Say it several times to compare settings.
- `questions.py --answers --all` prints the right answers without starting Claude. The scoring rules are at the top of the file.
