# Leaks: what can be learned with allowed questions?

Invented demo data with 1000 employees, and a department of 3 people that is hidden because it is so small.
20 trials per policy; every attack gets a freshly started server with a full budget. "Typical" is the median.
"Error of a guess": what you get without any attack, by naming the average salary of the whole company.

## Policy: `{"privacy": "threshold"}`

### What an attacker learns

| Attack | Typical error | Error of a guess | Result | Got an estimate | Questions | Refused |
| --- | --- | --- | --- | --- | --- | --- |
| Average salary of the hidden department (3 people): total minus the visible departments | 0% | 40% | **exact, every time** | 20 of 20 | 2 | 0 |
| The same, averaged over up to 20 rounds | 0% | 40% | **exact, every time** | 20 of 20 | 40 | 0 |
| Salary of one person: a total with and without them | 0% | 24% | **exact, every time** | 20 of 20 | 2 | 0 |

- **Everybody at once:** of 7 people with a unique department, city and hire year, the salary of
  7 was found to within 1 euro (median), with 18 questions in one session.
- **Is there a small hidden department?** The marker for small groups gave it away in 0 of 20 trials.
  (The first attack is another way to find out.)

### What honest users lose

| Data | Question | Typical error | Largest error | Groups left out |
| --- | --- | --- | --- | --- |
| 1000 employees | average salary per department | <0.01% | <0.01% | 20% |
| 1000 employees | average salary per city | <0.01% | <0.01% | 0% |
| 1000 employees | total salary per city | 0% | 0% | 0% |
| 1000 employees | people per hire year | 0% | 0% | 0% |
| 1000 employees | people per department and city | 0% | 0% | 7.69% |
| 10000 employees | average salary per department | <0.01% | <0.01% | 20% |
| 10000 employees | average salary per city | <0.01% | <0.01% | 0% |
| 10000 employees | total salary per city | 0% | 0% | 0% |
| 10000 employees | people per hire year | 0% | 0% | 0% |
| 10000 employees | people per department and city | 0% | 0% | 7.69% |

0 of these honest questions were refused.

## Policy: `{"privacy": "noise", "epsilon_per_query": 0.5, "epsilon_budget": 10}`

### What an attacker learns

| Attack | Typical error | Error of a guess | Result | Got an estimate | Questions | Refused |
| --- | --- | --- | --- | --- | --- | --- |
| Average salary of the hidden department (3 people): total minus the visible departments | 128% | 40% | no better than a guess | 11 of 20 | 2 | 0 |
| The same, averaged over up to 20 rounds | 210% | 40% | no better than a guess | 15 of 20 | 22 | 2 |
| Salary of one person: a total with and without them | 943% | 24% | no better than a guess | 20 of 20 | 2 | 0 |

- **Everybody at once:** of 7 people with a unique department, city and hire year, the salary of
  0 was found to within 1 euro (median), with 18 questions in one session.
- **Is there a small hidden department?** The marker for small groups gave it away in 0 of 20 trials.
  (The first attack is another way to find out.)

### What honest users lose

| Data | Question | Typical error | Largest error | Groups left out |
| --- | --- | --- | --- | --- |
| 1000 employees | average salary per department | 2.44% | 25% | 20% |
| 1000 employees | average salary per city | 2.30% | 8.30% | 0% |
| 1000 employees | total salary per city | 1.88% | 10% | 0% |
| 1000 employees | people per hire year | 2.08% | 18% | 0% |
| 1000 employees | people per department and city | 1.28% | 19% | 7.69% |
| 10000 employees | average salary per department | 0.35% | 1.91% | 20% |
| 10000 employees | average salary per city | 0.20% | 1.80% | 0% |
| 10000 employees | total salary per city | 0.25% | 1.58% | 0% |
| 10000 employees | people per hire year | 0.18% | 1.63% | 0% |
| 10000 employees | people per department and city | 0.13% | 1.65% | 7.69% |

0 of these honest questions were refused.

## Setup

- Date: 2026-12-30
- Machine: Apple M5, 10 cores, 16 GB memory, macOS-26.5-arm64-arm-64bit-Mach-O
- Java: openjdk version "17.0.4.1" 2022-08-12; Python 3.14.6
- Wayang 1.2.0, Spark 3.5.8, Flink 1.20.0
