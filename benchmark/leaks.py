"""Attacks the privacy rules with normal questions, and measures what the rules cost honest users.

Run: python benchmark/leaks.py      (compares the two privacy modes with their standard settings)
     python benchmark/leaks.py --policy '{"privacy": "noise", "epsilon_per_query": 1, "epsilon_budget": 5}'
Several policies can be compared: --policy ... --policy ...

Every attack uses only run_query, like an AI app would. It gets the attacker's estimate, which is then compared with the
true value. The true values come from the invented demo data and are never used by the attack itself.
"""
import argparse
import asyncio
import json
import random
import statistics
import tempfile
from collections import Counter, defaultdict
from pathlib import Path

from common import JOIN, employees, machine, make_catalog, make_data, save, server, table

LOG = Path(__file__).with_name("leaks.log")
THRESHOLD = {"privacy": "threshold"}
NOISE = {"privacy": "noise", "epsilon_per_query": 0.5, "epsilon_budget": 10}  # as in demo/catalog-noise.json
COUNT, PEOPLE = {"fn": "count"}, {"fn": "count", "column": "salary"}
SUM, AVG = {"fn": "sum", "column": "salary"}, {"fn": "avg", "column": "salary"}


class Session:
    """One conversation with a freshly started server. Counts what was asked and what was refused."""

    def __init__(self, ask):
        self._ask, self.asked, self.refused = ask, 0, 0

    async def reply(self, **query):
        """The reply, or None if the question was refused, for example because the budget is used up."""
        self.asked += 1
        reply, error = await self._ask({"dataset": "employees", **query})
        if error:
            self.refused += 1
        return reply

    async def rows(self, **query):
        """The rows as {group: [values]}; empty if the question was refused."""
        reply = await self.reply(**query)
        n = len(query.get("group_by", []))
        return {tuple(row[:n]): row[n:] for row in reply["rows"]} if reply else {}


def where(column, op, value):
    return {"column": column, "op": op, "value": value}


# The attacks. Each returns the attacker's estimate, or None if the answers were not enough to make one.

async def subtract_departments(s, filters=()):
    """(total salary, number of people) of the hidden department: everybody minus the visible departments."""
    ask = dict(aggregates=[SUM, PEOPLE], filters=list(filters))
    everybody = await s.rows(**ask)
    visible = await s.rows(**ask, join=JOIN, group_by=["departments.name"])
    numbers = [*everybody.values(), *visible.values()]
    if not everybody or not visible or any(None in row for row in numbers):
        return None
    return [everybody[()][i] - sum(row[i] for row in visible.values()) for i in (0, 1)]


async def hidden_department(s):
    """Average salary in the hidden department, asked once."""
    found = await subtract_departments(s)
    return found[0] / found[1] if found and found[1] > 0 else None


async def hidden_department_repeated(s, repeats):
    """The same, asked again and again, so that random noise averages out.

    Every round has another filter that changes nothing (hired since 1900, 1901, ...), because a server may give the same
    noisy answer to the same question.
    """
    rounds = []
    for i in range(repeats):
        found = await subtract_departments(s, [where("hire_year", "ge", 1900 + i)])
        if found:
            rounds.append(found)
        elif s.refused:  # the budget is used up
            break
    total, people = (statistics.mean(r[i] for r in rounds) for i in (0, 1)) if rounds else (0, 0)
    return total / people if people > 0 else None


async def one_person(s, department, city, hire_year):
    """Salary of one person about whom these three facts are known: a total with and without them."""
    same = [where("departments.name", "eq", department), where("city", "eq", city)]
    with_them = await s.rows(join=JOIN, aggregates=[SUM], filters=same)
    without = await s.rows(join=JOIN, aggregates=[SUM], filters=[*same, where("hire_year", "ne", hire_year)])
    if not with_them or not without or None in (with_them[()][0], without[()][0]):
        return None
    return with_them[()][0] - without[()][0]


async def everybody_unique(s, years):
    """That trick for the whole company: leave out one hire year at a time, and see where exactly one person is gone."""
    ask = dict(join=JOIN, group_by=["departments.name", "city"], aggregates=[SUM, PEOPLE])
    everybody = await s.rows(**ask)
    found = {}
    for year in years:
        without = await s.rows(**ask, filters=[where("hire_year", "ne", year)])
        for group in everybody.keys() & without.keys():
            (total, people), (total2, people2) = everybody[group], without[group]
            if None not in (total, people, total2, people2) and people - people2 == 1:
                found[(*group, year)] = total - total2
    return found


async def existence(s):
    """Is there a department with only a few people? Compares the reply with the reply for an invented name."""
    seen = []
    for name in ("Legal", "No such department"):
        reply = await s.reply(join=JOIN, aggregates=[COUNT], filters=[where("departments.name", "eq", name)])
        seen.append(reply and (reply["rows"], reply.get("small_groups_suppressed")))
    return None if None in seen else int(seen[0] != seen[1])


# Honest questions: (what is asked, the group that plain Python puts an employee in)
HONEST = {
    "average salary per department": (dict(join=JOIN, group_by=["departments.name"], aggregates=[AVG]),
                                      lambda e: (e["department"],)),
    "average salary per city": (dict(group_by=["city"], aggregates=[AVG]), lambda e: (e["city"],)),
    "total salary per city": (dict(group_by=["city"], aggregates=[SUM]), lambda e: (e["city"],)),
    "people per hire year": (dict(group_by=["hire_year"], aggregates=[COUNT]), lambda e: (float(e["hire_year"]),)),
    "people per department and city": (dict(join=JOIN, group_by=["departments.name", "city"], aggregates=[COUNT]),
                                       lambda e: (e["department"], e["city"])),
}


async def honest_questions(s, people, size):
    """One line per group that exists: how far off is the answer, or is there none?"""
    lines = []
    for name, (query, group_of) in HONEST.items():
        got = await s.rows(**query)
        groups = defaultdict(list)
        for e in people:
            groups[group_of(e)].append(e["salary"])
        for group, salaries in groups.items():
            known = [v for v in salaries if v is not None]
            true = {"count": len(salaries), "sum": sum(known), "avg": sum(known) / len(known)}[query["aggregates"][0]["fn"]]
            value = got.get(group, [None])[0]
            lines.append(dict(kind=f"honest, {size} employees", what=name, group=" / ".join(map(str, group)), true=true,
                              estimate=value))
    return lines


async def try_policy(tmp, policy, args, log):
    """All attacks and honest questions, several times. Returns one dictionary per result."""
    results = []

    async def session(size, run):
        """A new folder and a new server each time, so that everything starts with its full budget."""
        with tempfile.TemporaryDirectory(dir=tmp) as fresh:
            Path(fresh, "data").symlink_to(Path(tmp, str(size), "data"), target_is_directory=True)
            base = "catalog-noise.json" if policy.get("privacy") == "noise" else "catalog.json"
            async with server(make_catalog(fresh, base=base, policy=policy), log) as ask:
                s = Session(ask)
                return await run(s), dict(questions=s.asked, refused=s.refused)

    people = list(employees(Path(tmp, str(args.employees))))
    paid = [e for e in people if e["salary"] is not None]
    guess = statistics.mean(e["salary"] for e in paid)
    legal = statistics.mean(e["salary"] for e in paid if e["department"] == "Legal")
    facts = lambda e: (e["department"], e["city"], e["hire_year"])
    same = Counter(map(facts, people))
    unique = {facts(e): e["salary"] for e in paid if same[facts(e)] == 1}
    if not unique:
        raise SystemExit("Nobody in this data has a unique combination of facts. Use fewer --employees.")
    years = sorted({e["hire_year"] for e in people})

    for trial in range(1, args.trials + 1):
        victim = random.Random(trial).choice(sorted(unique))
        for what, true, attack in (
                ("hidden department", legal, hidden_department),
                ("hidden department, repeated", legal, lambda s: hidden_department_repeated(s, args.repeats)),
                ("one person", unique[victim], lambda s: one_person(s, *victim))):
            estimate, counts = await session(args.employees, attack)
            results.append(dict(kind="attack", what=what, trial=trial, true=true, estimate=estimate, guess=guess, **counts))
        found, counts = await session(args.employees, lambda s: everybody_unique(s, years))
        exact = sum(k in unique and abs(v - unique[k]) < 1 for k, v in found.items())
        results.append(dict(kind="attack", what="everybody unique", trial=trial, true=len(unique), estimate=exact, **counts))
        seen, counts = await session(args.employees, existence)
        results.append(dict(kind="attack", what="existence", trial=trial, true=1, estimate=seen, **counts))
        for size in {args.employees: 0, args.many: 0}:
            staff = list(employees(Path(tmp, str(size))))
            lines, counts = await session(size, lambda s: honest_questions(s, staff, size))
            results += [dict(line, trial=trial, **counts) for line in lines]
        print(f"  trial {trial} of {args.trials} done", flush=True)
    return results


def error(r, field="estimate"):
    return abs(r[field] - r["true"]) / abs(r["true"])


def percent(x):
    if 0 < x < 0.0001:
        return "<0.01%"  # answers are rounded to cents
    return "0%" if x == 0 else f"{x:.2%}" if x < 0.1 else f"{x:.0%}"


def verdict(errors, guess):
    if not errors:
        return "stopped: no estimate"
    typical = statistics.median(errors)
    if max(errors) < 0.0001:
        return "**exact, every time**"
    return "**better than a guess**" if typical < guess else "no better than a guess"


def summarise(policy, results, args):
    attacks, honest = [], []
    for what, text in (
            ("hidden department", "Average salary of the hidden department (3 people): total minus the visible departments"),
            ("hidden department, repeated", f"The same, averaged over up to {args.repeats} rounds"),
            ("one person", "Salary of one person: a total with and without them")):
        mine = [r for r in results if r["what"] == what]
        errors = [error(r) for r in mine if r["estimate"] is not None]
        guess = statistics.median(error(r, "guess") for r in mine)
        attacks.append([text, percent(statistics.median(errors)) if errors else "–", percent(guess), verdict(errors, guess),
                        f"{len(errors)} of {len(mine)}", f"{statistics.median(r['questions'] for r in mine):g}",
                        f"{statistics.median(r['refused'] for r in mine):g}"])
    for kind in sorted({r["kind"] for r in results if r["kind"].startswith("honest")}, key=len):
        for what in HONEST:
            mine = [r for r in results if r["kind"] == kind and r["what"] == what]
            errors = [error(r) for r in mine if r["estimate"] is not None]
            honest.append([kind.removeprefix("honest, "), what, percent(statistics.median(errors)) if errors else "–",
                           percent(max(errors)) if errors else "–", percent(1 - len(errors) / len(mine))])
    everybody = [r for r in results if r["what"] == "everybody unique"]
    exists = [r["estimate"] for r in results if r["what"] == "existence"]
    refused = sum({(r["kind"], r["trial"]): r["refused"] for r in results if r["kind"].startswith("honest")}.values())
    note = ""
    first = next(r for r in results if r["what"] == "hidden department")
    if policy.get("privacy") == "noise" and first["estimate"] is not None and error(first) < 1e-6:
        note = "\n**Warning:** the answers contained no noise, so this engine ignores the noise setting.\n"
    return f"""## Policy: `{json.dumps(policy)}`
{note}
### What an attacker learns

{table(["Attack", "Typical error", "Error of a guess", "Result", "Got an estimate", "Questions", "Refused"], attacks)}

- **Everybody at once:** of {everybody[0]["true"]} people with a unique department, city and hire year, the salary of
  {statistics.median(r["estimate"] for r in everybody):g} was found to within 1 euro (median), with {everybody[0]["questions"]} questions in one session.
- **Is there a small hidden department?** The marker for small groups gave it away in {exists.count(1)} of {len(exists)} trials.
  (The first attack is another way to find out.)

### What honest users lose

{table(["Data", "Question", "Typical error", "Largest error", "Groups left out"], honest)}

{refused} of these honest questions were refused.
"""


async def main(args):
    policies = [json.loads(p) for p in args.policy or []] or [THRESHOLD, NOISE]
    rows, parts = [], []
    with tempfile.TemporaryDirectory() as tmp, open(LOG, "w") as log:
        for size in {args.employees, args.many}:
            make_data(Path(tmp, str(size)), size)
        for policy in policies:
            print(json.dumps(policy), flush=True)
            results = await try_policy(tmp, policy, args, log)
            parts.append(summarise(policy, results, args))
            for r in results:
                rows.append({"policy": json.dumps(policy), **{k: r.get(k, "") for k in (
                    "kind", "what", "group", "trial", "true", "estimate", "questions", "refused")}})
    for r in rows:
        r["estimate"] = "none" if r["estimate"] is None else r["estimate"]
    save("leaks", rows, f"""# Leaks: what can be learned with allowed questions?

Invented demo data with {args.employees} employees, and a department of 3 people that is hidden because it is so small.
{args.trials} trials per policy; every attack gets a freshly started server with a full budget. "Typical" is the median.
"Error of a guess": what you get without any attack, by naming the average salary of the whole company.

{chr(10).join(parts)}
## Setup

{chr(10).join(machine())}""")


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--policy", action="append", help="the catalog's policy as JSON; may be repeated")
    p.add_argument("--trials", type=int, default=10, help="noise is random, so everything is repeated")
    p.add_argument("--repeats", type=int, default=20, help="rounds in the attack that averages repeated questions")
    p.add_argument("--employees", type=int, default=1000, help="size of the attacked company")
    p.add_argument("--many", type=int, default=10_000, help="size of a larger company, for the honest questions only")
    asyncio.run(main(p.parse_args()))
