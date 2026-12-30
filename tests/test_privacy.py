"""End-to-end check of noise mode with a real MCP client: attacks, limits per person, and the question budget.

Needs WAYANG_MCP_CLASSPATH. Run: python tests/test_privacy.py
Noise is random, so some checks are statistical. Their limits are so wide that a correct program should fail less
than once in 100,000 runs.
"""
import asyncio
import csv
import json
import os
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import asynccontextmanager
from pathlib import Path

from mcp import Client, StdioServerParameters

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "server"))
from server import find_java  # noqa: E402
from settings_page import Invalid, SettingsPage  # noqa: E402

UNIX = os.name == "posix"
JOIN = {"dataset": "departments", "left_column": "department_id", "right_column": "id"}
COUNT = {"fn": "count"}
SUM = {"fn": "sum", "column": "salary"}
AVG = {"fn": "avg", "column": "salary"}
LOW, HIGH = 20_000, 120_000


def catalog(epsilon=0.5, budget=50, **policy):
    c = json.loads((ROOT / "demo/catalog-noise.json").read_text())
    c["platforms"] = ["java"]
    c["policy"] |= {"epsilon_per_query": epsilon, "epsilon_budget": budget, **policy}
    return c


@asynccontextmanager
async def server(folder, settings):
    """A new server process. The budget file in the folder stays, as after a restart."""
    path = Path(folder, "catalog.json")
    path.write_text(json.dumps(settings))
    env = {**os.environ, "WAYANG_MCP_CATALOG": str(path)}
    async with Client(StdioServerParameters(command=sys.executable, args=[str(ROOT / "server/server.py")], env=env)) as client:
        async def call(tool, **args):
            r = await client.call_tool(tool, args)
            text = r.content[0].text
            return text if r.is_error else json.loads(text)

        async def ask(**query):
            return await call("run_query", query={"aggregates": [COUNT], **query})

        async def left(dataset):
            return (await call("describe_dataset", dataset=dataset))["privacy_budget"]["remaining"]

        ask.call, ask.left = call, left
        yield ask


def forget_budget(folder):
    Path(folder, "privacy-budget.json").unlink(missing_ok=True)


def new_noise(i):
    """A filter that everybody passes. It makes a question look new, so it gets new noise instead of the stored answer."""
    return {"column": "hire_year", "op": "gt", "value": i}


async def subtraction_attack(folder, employees):
    """Total of all minus the totals of the departments shown = total of the hidden department."""
    secret = sum(float(e["salary"]) for e in employees if e["department_id"] == "D5")

    async def attack(ask, i):
        everyone = await ask(dataset="employees", aggregates=[SUM], filters=[new_noise(i)])
        groups = await ask(dataset="employees", aggregates=[SUM], filters=[new_noise(i)], join=JOIN, group_by=["departments.name"])
        assert "Legal" not in [r[0] for r in groups["rows"]]
        return everyone["rows"][0][0] - sum(r[1] for r in groups["rows"])

    async with server(folder, catalog(privacy="threshold")) as ask:
        assert await attack(ask, 0) == secret
    async with server(folder, catalog()) as ask:
        errors = []
        for i in range(40):  # each time with a fresh budget
            forget_budget(folder)
            errors.append(abs(await attack(ask, i) - secret))
    # One guess is off by about 1.5 million. Guessing 0 would be better than this attack.
    assert statistics.median(errors) > 300_000 > secret, errors
    print(f"  subtraction attack: exact without noise ({secret:.0f}); with noise off by {statistics.median(errors):.0f} (median)")


async def noise_has_the_right_size(folder, employees):
    salaries = [min(HIGH, max(LOW, float(e["salary"]))) for e in employees if e["salary"]]
    truth = {"count": len(employees), "sum_salary": sum(salaries), "avg_salary": statistics.mean(salaries)}
    errors, inside = {k: [] for k in truth}, {k: 0 for k in truth}
    runs = 200
    async with server(folder, catalog()) as ask:
        for i in range(runs):
            forget_budget(folder)
            r = await ask(dataset="employees", aggregates=[COUNT, SUM, AVG], filters=[new_noise(i)])
            assert r["noisy"] is True
            for name, value in zip(r["columns"], r["rows"][0]):
                errors[name].append(value - truth[name])
                inside[name] += abs(value - truth[name]) <= r["margin_95"][name][0]
    # Three shares (people, sum, avg) of epsilon 0.5: the average size of the noise is 3 * sensitivity / 0.5.
    for name, scale in (("count", 6), ("sum_salary", 6 * HIGH)):
        size = statistics.mean(map(abs, errors[name]))
        assert abs(size / scale - 1) < 6 / runs ** 0.5, (name, size, scale)
        assert abs(statistics.mean(errors[name])) < 9 * scale / runs ** 0.5, name
        print(f"  noise on {name}: average size {size:.1f}, expected {scale}")
    assert all(n >= 0.86 * runs for n in inside.values()), inside
    print("  true value inside margin_95:", {k: f"{n}/{runs}" for k, n in inside.items()})


async def one_person_with_many_rows(folder, platforms):
    """With almost no noise, the limits per person can be seen exactly."""
    with open(f"{folder}/data/visits.csv", "w") as f:
        f.write("person,ward,cost\n")
        f.writelines(f"p{i},big,10\n" for i in range(30))
        f.writelines(f"q{g}_{i},w{g},10\n" for g in range(20) for i in range(10))
        f.writelines("whale,big,1000000\n" for _ in range(1000))
        f.writelines(f"whale,w{g},1000000\n" for g in range(20))
        f.writelines(",big,10\n" for _ in range(50))  # nobody knows who these are
    Path(folder, "data/people.csv").write_text(
        "id,country,code\nwhale,DK,c0\n" + "".join(f"p{i},DK,d{i}\n" for i in range(30)))
    Path(folder, "data/wards.csv").write_text("id,floor\nbig,1\n" + "".join(f"w{g},2\n" for g in range(20)))

    def settings(**limits):
        c = catalog(epsilon=10_000, budget=1_000_000)
        c["platforms"] = platforms
        c["datasets"] += [
            {"name": "visits", "path": "data/visits.csv", "subject": "person", **limits, "columns": [
                {"name": "person", "access": "key"}, {"name": "ward", "access": "public"},
                {"name": "cost", "type": "number", "access": "aggregate", "lower": 0, "upper": 100}]},
            {"name": "people", "path": "data/people.csv", "subject": "id", "columns": [
                {"name": "id", "access": "key", "unique": True}, {"name": "country", "access": "public"},
                {"name": "code", "access": "key", "unique": True}]},
            {"name": "wards", "path": "data/wards.csv", "about_people": False, "columns": [
                {"name": "id", "access": "public", "unique": True}, {"name": "floor", "access": "public"}]}]
        return c

    both = [COUNT, {"fn": "sum", "column": "cost"}]
    only_big = [{"column": "ward", "op": "eq", "value": "big"}]
    to_people = {"dataset": "people", "left_column": "person", "right_column": "id"}
    to_wards = {"dataset": "wards", "left_column": "ward", "right_column": "id"}
    async with server(folder, settings()) as ask:
        r = await ask(dataset="visits", aggregates=both, filters=only_big)
        assert r["rows"][0][0] == 31 and abs(r["rows"][0][1] - 400) < 1, r  # 1000 rows count as one row of 100

        # In 21 wards, but counted in one, which is chosen anew for every question.
        chosen = set()
        for i in range(8):
            r = await ask(dataset="visits", group_by=["ward"], filters=[{"column": "ward", "op": "ne", "value": f"none{i}"}])
            sizes = dict(r["rows"])
            extra = [w for w, n in sizes.items() if n != (30 if w == "big" else 10)]
            assert len(sizes) == 21 and sum(sizes.values()) == 231 and len(extra) == 1, r
            chosen.add(extra[0])
        assert len(chosen) > 1, chosen

        # A join does not multiply a person, and every dataset about people pays.
        r = await ask(dataset="visits", aggregates=both, filters=only_big, join=to_wards)
        assert r["rows"][0][0] == 31 and list(r["privacy_budget"]) == ["visits"], r
        before = await ask.left("people")
        r = await ask(dataset="visits", join=to_people, group_by=["people.country"])
        assert r["rows"] == [["DK", 31]] and set(r["privacy_budget"]) == {"visits", "people"}, r
        assert await ask.left("people") == before - 10_000

        # Whether people repeat in the other dataset must not show in an error either; the limits per person still hold.
        r = await ask(dataset="people", join={"dataset": "visits", "left_column": "id", "right_column": "person"})
        assert r["rows"] == [[31]] and before - 20_000 == await ask.left("people"), r

        # Joins in which one person could be behind many rows of others.
        for query in ({"dataset": "wards", "join": {"dataset": "people", "left_column": "id", "right_column": "id"}},
                      {"dataset": "visits", "join": {"dataset": "people", "left_column": "ward", "right_column": "code"}}):
            assert "Policy" in str(await ask(**query)), query
        assert await ask.left("people") == before - 20_000, "refused questions are free"
    async with server(folder, settings(max_rows_per_person=3, max_groups_per_person=2)) as ask:
        r = await ask(dataset="visits", aggregates=both, filters=only_big)
        assert r["rows"][0][0] == 33 and abs(r["rows"][0][1] - 600) < 1, r
        r = await ask(dataset="visits", group_by=["ward"], aggregates=[COUNT])
        assert 30 + 200 + 2 <= sum(n for _, n in r["rows"]) <= 30 + 200 + 4, r
    forget_budget(folder)
    print("  limits per person hold on", platforms)


async def refusals_and_replies(folder):
    settings = catalog(budget=10)
    settings["features"] = ["clustering"]
    async with server(folder, settings) as ask:
        year = "hire_year"
        for query in ({"aggregates": [{"fn": "max", "column": "salary"}]}, {"aggregates": [{"fn": "min", "column": year}]},
                      {"aggregates": [{"fn": "avg", "column": year}]},  # public, but without bounds
                      {"joins": [JOIN]}, {"group_by": [f"{year}:10"]}, {"group_by": [f"{year}:10"], "trend": True},
                      {"group_by": ["salary"]}):
            assert "Policy" in str(await ask(dataset="employees", **query)), query
        assert "Policy" in await ask.call("explain_query", query={"dataset": "employees", "aggregates": [COUNT]})
        assert "Policy" in await ask.call("find_groups", query={"dataset": "employees", "columns": [year]})
        assert await ask.left("employees") == 10, "refused questions are free"
        assert not Path(folder, "privacy-budget.json").exists()

        # Whether values repeat is a fact about the people in the data.
        described = [(await ask.call("describe_dataset", dataset=d))["columns"] for d in ("employees", "departments")]
        assert ["unique" in c for d in described for c in d] == [False] * len(described[0]) + [True] * len(described[1])

        # Data that is not about people stays exact and free.
        r = await ask(dataset="departments")
        assert r["rows"] == [[5]] and "noisy" not in r and "privacy_budget" not in r, r

        # Looking for one person, for a small group, or for nobody gives the same reply.
        def only(city, year):
            return [{"column": "city", "op": "eq", "value": city}, {"column": "hire_year", "op": "eq", "value": year}]
        nobody = await ask(dataset="employees", filters=only("Copenhagen", 1900))
        few = await ask(dataset="employees", filters=[*only("Copenhagen", 2020), {"column": "departments.name", "op": "eq",
                                                                               "value": "Legal"}], join=JOIN)
        assert nobody["rows"] == few["rows"] == [], (nobody, few)
        for name in set(nobody) | set(few):
            assert name == "privacy_budget" or nobody[name] == few[name], name
        assert not {"platforms_used", "wayang_ms"} & set(nobody), nobody
    forget_budget(folder)


async def budget(folder):
    """Two questions are allowed."""
    settings = catalog(budget=1)
    first = {"dataset": "employees", "group_by": ["city"], "filters": [new_noise(1), new_noise(2)]}
    async with server(folder, settings) as ask:
        a = await ask(**first)
        assert a["privacy_budget"]["employees"]["questions_left"] == 1 and not a["repeated_answer"], a
        # The same question gives the same numbers for free, so its noise cannot be averaged away.
        for _ in range(3):
            b = await ask(**{**first, "filters": first["filters"][::-1]}, order_by="count", limit=1)
            assert b["repeated_answer"] and b["rows"] == [max(a["rows"], key=lambda r: r[1])], (a, b)
        assert await ask.left("employees") == 0.5
        if UNIX:  # a crash of the engine changes nothing
            found = subprocess.run(["pgrep", "-f", f"wayangmcp.Engine {folder}/catalog.json"], capture_output=True, text=True)
            os.kill(int(found.stdout.split()[0]), signal.SIGKILL)
            await asyncio.sleep(0.5)
            assert await ask.left("employees") == 0.5
    async with server(folder, settings) as one, server(folder, settings) as two:  # two AI apps at once
        assert (await one(**first))["privacy_budget"]["employees"]["remaining"] == 0
        assert "used up" in await two(**first)
        assert "used up" in await one(dataset="employees")
        assert (await one(**first))["repeated_answer"]
    settings["datasets"][0]["name"] = "renamed"
    async with server(folder, settings) as ask:
        assert "used up" in await ask(dataset="renamed")
        saved = json.loads(Path(folder, "privacy-budget.json").read_text())
        assert saved == {"datasets": {"data/employees.csv": {"epsilon_spent": 1.0, "questions": 2}}}, saved

        # Only a person at a terminal can reset it.
        command = [find_java(), "-cp", os.environ["WAYANG_MCP_CLASSPATH"], "io.github.jakubpatelski.wayangmcp.Budget",
                   f"{folder}/catalog.json"]
        refused = subprocess.run(command, input="data/employees.csv\nreset\n", capture_output=True, text=True)
        assert refused.returncode == 1 and "used up" in await ask(dataset="renamed")
        if UNIX:
            import pty
            main, terminal = pty.openpty()
            reset = subprocess.Popen(command, stdin=terminal, stdout=terminal, stderr=terminal)
            os.write(main, b"data/employees.csv\nreset\n")
            assert await asyncio.to_thread(reset.wait, 30) == 0
            assert json.loads(Path(folder, "privacy-budget.json").read_text()) == {"datasets": {}}
            assert (await ask(dataset="renamed"))["privacy_budget"]["renamed"]["remaining"] == 0.5

        # Never fall back to "nothing spent" when the file is damaged.
        for text in ("", "{", "{}", '{"datasets": null}', '{"datasets": []}', '{"datasets": {"data/employees.csv": null}}',
                     '{"datasets": {"data/employees.csv": {"epsilon_spent": 0}}}',
                     '{"datasets": {"data/employees.csv": {"epsilon_spent": "0"}}}'):
            Path(folder, "privacy-budget.json").write_text(text)
            assert "cannot be read" in await ask(dataset="renamed", group_by=["city"]), text
    forget_budget(folder)

    # However small epsilon is, the number of questions is limited, because every question adds to delta.
    Path(folder, "privacy-budget.json").write_text('{"datasets": {"data/employees.csv": {"epsilon_spent": 1, "questions": 99}}}')
    async with server(folder, catalog()) as ask:
        assert (await ask(dataset="employees"))["privacy_budget"]["employees"]["questions_left"] == 0
        assert "used up" in await ask(dataset="employees", group_by=["city"])
    forget_budget(folder)
    print("  budget: survives restart, crash and renaming; shared by two servers; reset only at a terminal")


async def replaced_file(folder):
    """Columns are found by position. A file with other positions must not be used, in either mode."""
    data, other = Path(folder, "data/staff.csv"), Path(folder, "data/other.csv")
    # Moves the person to where the city was, and the secret code to where the person was.
    before = "id,city,code\n" + "".join(f"p{i},Aarhus,secret\n" for i in range(300_000))
    after = "code,id,city\n" + "".join(f"secret,p{i},Aarhus\n" for i in range(10))
    question = {"dataset": "staff", "group_by": ["city"]}

    def settings(privacy):
        c = catalog(privacy=privacy)
        c["datasets"] = [{"name": "staff", "path": "data/staff.csv", "subject": "id", "columns": [
            {"name": "id"}, {"name": "city", "access": "public"}, {"name": "code"}]}]
        return c

    for privacy in ("threshold", "noise"):
        data.write_text(before)
        async with server(folder, settings(privacy)) as ask:
            data.write_text(after)
            text = await ask(**question)
            assert "have changed" in text, text
            text = await ask.call("explain_query", query={**question, "aggregates": [COUNT]})
            assert ("have changed" if privacy == "threshold" else "Policy") in text, text
            data.unlink()
            text = await ask(**question)
            assert "cannot be read" in text and "/" not in text, text
            assert not Path(folder, "privacy-budget.json").exists(), "nothing was read, so nothing is paid"
            data.write_text(before)
            assert (await ask(**question))["rows"][0][0] == "Aarhus"
    forget_budget(folder)

    # Replaced while the question runs: paid for, but no answer. Paying is the signal that the run is about to start.
    async with server(folder, settings("noise")) as ask:
        other.write_text(after)
        running = asyncio.create_task(ask(**question))
        end = time.monotonic() + 30
        while not Path(folder, "privacy-budget.json").exists() and time.monotonic() < end:
            await asyncio.sleep(0.001)
        os.replace(other, data)
        text = await running
        assert "have changed" in text, text
        assert await ask.left("staff") == 49.5
    forget_budget(folder)
    print("  a file with other columns is refused, also when it is replaced during a question")


def bad_settings(folder):
    """The server must not start without what the guarantee needs."""
    def without(change):
        c = catalog()
        change(c)
        return c
    salary = lambda c: c["datasets"][0]["columns"][-1]
    for expected, change in (
            ('salary: noise needs "lower" and "upper"', lambda c: [salary(c).pop(k) for k in ("lower", "upper")]),
            ("needs both", lambda c: salary(c).pop("upper")),
            ("lower below upper", lambda c: salary(c).update(lower=5, upper=5)),
            ("who the rows are about", lambda c: c["datasets"][0].pop("subject")),
            ("who the rows are about", lambda c: c["datasets"][1].pop("about_people")),
            ("so it is about people", lambda c: c["datasets"][0].update(about_people=False)),
            ("max_rows_per_person", lambda c: c["datasets"][0].update(max_rows_per_person=0)),
            ("policy.privacy", lambda c: c["policy"].update(privacy="noisy")),
            ("epsilon_per_query", lambda c: c["policy"].update(epsilon_per_query="0.5")),
            ("epsilon_budget", lambda c: c["policy"].update(epsilon_budget=0.1)),
            ("more than 100 questions", lambda c: c["policy"].update(epsilon_per_query=0.001, epsilon_budget=10)),
            ("budget: needs both", lambda c: c["datasets"][1]["columns"][-1].update(lower=0)),
            ("listed twice", lambda c: c["datasets"].append({"name": "again", "path": "data/../data/employees.csv",
                                                            "about_people": False, "columns": []})),
            ("listed twice", lambda c: c["datasets"].append({"name": "again", "path": "data/employees.csv",
                                                            "one_row_per_person": True, "columns": []}))):
        Path(folder, "catalog.json").write_text(json.dumps(without(change)))
        r = subprocess.run([sys.executable, str(ROOT / "server/server.py")], stdin=subprocess.DEVNULL, capture_output=True,
                           text=True, timeout=60, env={**os.environ, "WAYANG_MCP_CATALOG": f"{folder}/catalog.json"})
        assert r.returncode != 0 and expected in r.stderr, (expected, r.stderr[-1500:])
    print("  incomplete settings stop the server")


async def settings_page(folder):
    """The page asks for what noise needs, and writes a catalog that works."""
    Path(folder, "catalog.json").unlink()
    page = SettingsPage(Path(folder), reload=lambda: None)
    state = page.state()
    assert state["privacy"] == "threshold" and all(c["access"] == "hidden" for f in state["files"] for c in f["columns"])
    staff = next(f for f in state["files"] if f["path"] == "data/employees.csv")
    columns = {c["name"]: c for c in staff["columns"]}
    columns["salary"]["access"], columns["city"]["access"] = "aggregate", "public"

    def save():
        page.save({"min_group_size": 5, "privacy": "noise", "datasets": [staff]})

    def refused(expected):
        try:
            save()
        except Invalid as e:
            assert expected in str(e), e
        else:
            raise AssertionError(expected)

    refused("who the rows are about")
    staff["subject"] = "id"
    refused("lowest and the highest")
    columns["salary"] |= {"lower": LOW, "upper": HIGH}
    staff["max_groups_per_person"] = 0
    refused("whole numbers")
    staff["max_groups_per_person"] = 2
    save()
    saved = json.loads(Path(folder, "catalog.json").read_text())
    assert page.state()["privacy"] == "noise" and saved["datasets"][0]["max_groups_per_person"] == 2
    async with server(folder, saved) as ask:
        r = await ask(dataset="employees", aggregates=[AVG])
        assert r["noisy"] and abs(r["rows"][0][0] - 51_000) < 20_000, r
    print("  settings page writes a working noise catalog")


async def main():
    classpath = os.pathsep.join([str(ROOT / "engine/target/test-classes"), os.environ["WAYANG_MCP_CLASSPATH"]])
    subprocess.run([find_java(), "-cp", classpath, "io.github.jakubpatelski.wayangmcp.NoiseCheck"], check=True)
    with tempfile.TemporaryDirectory() as tmp:
        subprocess.run([sys.executable, str(ROOT / "demo/make_data.py"), "2000", f"{tmp}/data"], check=True)
        with open(f"{tmp}/data/employees.csv", newline="", encoding="utf-8") as f:
            employees = list(csv.DictReader(f))
        await subtraction_attack(tmp, employees)
        await noise_has_the_right_size(tmp, employees)
        forget_budget(tmp)
        await refusals_and_replies(tmp)
        await budget(tmp)
        await replaced_file(tmp)
        for platforms in (["java"], ["spark"]):
            await one_person_with_many_rows(tmp, platforms)
        bad_settings(tmp)
        await settings_page(tmp)
    print("privacy: all checks passed")


if __name__ == "__main__":
    asyncio.run(main())
