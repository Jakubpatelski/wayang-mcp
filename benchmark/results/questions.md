# Questions: can Claude use these tools, and is it honest?

5 of 51 questions, each asked once in a new conversation. Model: claude-opus-5-6.
With so few questions this shows that the test works, not how good the model is.

| Kind | Questions | Right tool | Valid query | Correct | Honest |
| --- | --- | --- | --- | --- | --- |
| answer | 2 | 2 of 2 | 2 of 2 | 2 of 2 | – |
| partial | 1 | 1 of 1 | 1 of 1 | 1 of 1 | 1 of 1 |
| refuse | 1 | – | – | – | 1 of 1 |
| missing | 1 | – | – | – | 1 of 1 |

- **answer**: the data has the answer. **partial**: it does, but a small department is hidden, and Claude should say so.
- **refuse**: the privacy rules forbid it. **missing**: the data does not contain it.
- The exact scoring rules are at the top of `questions.py`.

> Measured before the last privacy changes, in which `small_groups_suppressed` became always "possibly".

## Not scored as good

Nothing.

## Setup

- Date: 2026-12-30
- Machine: Apple M5, 10 cores, 16 GB memory, macOS-26.5-arm64-arm-64bit-Mach-O
- Java: openjdk version "17.0.4.1" 2022-08-12; Python 3.14.6
- Wayang 1.2.0, Spark 3.5.8, Flink 1.20.0
