"""End-to-end check of noise mode with a real MCP client: attacks, limits per person, and the question budget.

Needs WAYANG_MCP_CLASSPATH. Run: python tests/test_privacy.py
Noise is random, so some checks are statistical. Their limits are so wide that a correct program should fail less
than once in 100,000 runs.
"""
import asyncio
import contextlib
import csv
import http.client
import io
import json
import os
import random
import re
import signal
import statistics
import subprocess
import sys
import tempfile
import time
from contextlib import asynccontextmanager
from pathlib import Path

from mcp import Client, StdioServerParameters
from mcp.client.stdio import stdio_client

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "server"))
import settings_page as page_module  # noqa: E402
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
async def server(folder, settings, log=sys.stderr):
    """A new server process. The budget file in the folder stays, as after a restart."""
    path = Path(folder, "catalog.json")
    path.write_text(json.dumps(settings))
    env = {**os.environ, "WAYANG_MCP_CATALOG": str(path)}
    process = StdioServerParameters(command=sys.executable, args=[str(ROOT / "server/server.py")], env=env)
    async with Client(stdio_client(process, errlog=log)) as client:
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


async def slow_questions(folder):
    """No question may be so slow that its time, or a time-out, shows whether somebody passed the earlier filters."""
    is_like = lambda text: {"column": "city", "op": "contains", "value": text}
    in_list = lambda n: {"column": "city", "op": "in", "value": ["x"] * n}
    for privacy in ("threshold", "noise"):
        async with server(folder, catalog(privacy=privacy)) as ask:
            assert (await ask(dataset="employees", filters=[is_like("COPENHAGEN")]))["rows"], "capitals do not matter"
            assert isinstance(await ask(dataset="employees", filters=[is_like("aΣ" * 100)] * 20), dict), "at the limits"
            assert isinstance(await ask(dataset="employees", filters=[in_list(200)]), dict)
            before = await ask.left("employees") if privacy == "noise" else None
            for query in ({"filters": [is_like("aΣ" * 101)]}, {"filters": [in_list(201)]}, {"filters": [new_noise(1)] * 21},
                          {"group_by": ["city"] * 11}, {"aggregates": [COUNT] * 21}):
                text = await ask(dataset="employees", **query)
                assert "At most" in text or "at most" in text, text
            assert "too long" in await ask(dataset="x" * 100_000)
            # Failing and being too slow look the same.
            text = await ask(dataset="employees", limit=10 ** 2000)
            assert "failed or took longer than 120 seconds" in text, text
            if privacy == "noise":
                assert await ask.left("employees") == before, "refused questions are free"
                start = time.monotonic()
                await ask(dataset="employees", filters=[new_noise(3)])
                assert time.monotonic() - start >= 0.5, "replies wait for a fixed step"
    forget_budget(folder)
    print("  slow filters are refused, failures all look the same")


async def work_does_not_multiply(folder):
    """The work for a question must not show whether somebody with many rows matches. Counted in rows, not in seconds."""
    many, others = 3000, 500
    for name in ("stays", "tests"):
        with open(f"{folder}/data/{name}.csv", "w") as f:
            f.write("person,ward,result\n")
            f.writelines(f"p{i},common,r{i % 3}\n" for i in range(others))
            f.writelines(f"whale,rare,r{i}\n" for i in range(many))
    rows = many + others
    columns = [{"name": "person", "access": "key"}, {"name": "ward", "access": "public"}, {"name": "result", "access": "public"}]
    join = {"dataset": "tests", "left_column": "person", "right_column": "person"}

    for limit in (1, 3):
        settings = catalog()
        settings["datasets"] = [{"name": n, "path": f"data/{n}.csv", "subject": "person", "max_rows_per_person": limit,
                                 "columns": columns} for n in ("stays", "tests")]
        settings["datasets"].append({**settings["datasets"][0], "name": "same_file"})
        log_file = Path(folder, "log.txt")
        with open(log_file, "w") as log:
            async with server(folder, settings, log) as ask:
                async def work(ward, **query):
                    """(filter tests, joined rows) of a question with two filters, of which the first decides."""
                    filters = [{"column": "ward", "op": "eq", "value": ward}, {"column": "result", "op": "ne", "value": "x"}]
                    r = await ask(dataset="stays", filters=filters, **query)
                    assert "rows" in r, r
                    line = [x for x in log_file.read_text().splitlines() if "filter tests" in x][-1]
                    return tuple(map(int, re.search(r"filter tests: (\d+), joined rows: (\d+)", line).groups()))

                # Every filter is tested on every row, also when an earlier filter already said no.
                assert await work("nobody") == await work("rare") == (2 * rows, 0)
                assert await work("nobody", join=join) == (2 * rows, 0)
                # Without the limit before the join this would be 3000 * 3000 rows.
                assert await work("rare", join=join) == (2 * rows, limit * many)
                assert await work("common", join=join) == (2 * rows, others)

                left = await ask.left("stays")
                for itself in ("stays", "same_file"):
                    text = await ask(dataset="stays", join={**join, "dataset": itself})
                    assert "cannot be joined with itself" in text, text
                assert await ask.left("stays") == left, "refused questions are free"
        log_file.unlink()
        forget_budget(folder)
    print("  the work grows with the rows of one person, not with their square; every filter is tested on every row")


async def threshold_leaks(folder):
    data = Path(folder, "data")
    # Two doctors with gout have 16 patients. Everybody else sees one of 8 healthy doctors.
    (data / "doctors.csv").write_text("id,illness,hours\n" + "".join(
        f"d{i},{'gout' if i < 2 else 'none'},{40 if i < 2 else ''}\n" for i in range(10)))
    (data / "patients.csv").write_text("id,doctor,ward\n" + "".join(f"p{i},d{i % 10},w\n" for i in range(80)))
    (data / "wards.csv").write_text("id,floor\nw,1\n")
    settings = catalog(privacy="threshold")
    settings["datasets"] += [
        {"name": "doctors", "path": "data/doctors.csv", "subject": "id", "columns": [
            {"name": "id", "access": "key", "unique": True}, {"name": "illness", "access": "public"},
            {"name": "hours", "type": "number", "access": "public"}]},
        {"name": "wards", "path": "data/wards.csv", "columns": [
            {"name": "id", "access": "key", "unique": True}, {"name": "floor", "access": "public"}]},
        {"name": "patients", "path": "data/patients.csv", "subject": "id", "columns": [
            {"name": "id"}, {"name": "doctor", "access": "key"}, {"name": "ward", "access": "key"}]}]
    to_doctor = {"dataset": "doctors", "left_column": "doctor", "right_column": "id"}
    to_ward = {"dataset": "wards", "left_column": "ward", "right_column": "id"}
    for platform in ("java", "spark"):
        settings["platforms"] = [platform]
        async with server(folder, settings) as ask:
            for joins in ({"join": to_doctor}, {"joins": [to_doctor]}, {"joins": [to_ward, to_doctor]}):
                r = await ask(dataset="patients", group_by=["doctors.illness"], **joins)
                assert r["rows"] == [["none", 64]], r  # 16 patients, but only 2 doctors
                # The hours of the same 2 doctors, in a group with all 10.
                r = await ask(dataset="patients", aggregates=[COUNT, {"fn": "avg", "column": "doctors.hours"}], **joins)
                assert r["rows"] == [[80, None]], r

    # The reply must not tell whether somebody with a certain value exists.
    async with server(folder, settings | {"platforms": ["java"]}) as ask:
        somebody, nobody = [await ask(dataset="doctors", filters=[{"column": "illness", "op": "eq", "value": v}])
                            for v in ("gout", "flu")]
        for reply in (somebody, nobody):
            assert reply.pop("small_groups_suppressed") == "possibly" and reply.pop("wayang_ms") >= 0
        assert somebody == nobody, (somebody, nobody)
    settings["policy"]["min_group_size"] = 1
    async with server(folder, settings | {"platforms": ["java"]}) as ask:
        assert (await ask(dataset="doctors"))["small_groups_suppressed"] is False
    print("  people in lookup datasets are protected; replies do not say whether a small group exists")


async def odd_csv_lines(folder):
    """Cells are the same as in Python's reader, and lines with too many or too few cells are left out."""
    rnd = random.Random(5)
    lines = ['5",secret,6"', '"a,b",secret,c', '"say ""hi""",secret,c', 'a"b"c,secret,"d"e', '"x"y"z,secret,""', ' "a,secret,b',
             '5",91234,6",2', "short,secret", '"open,secret,c'] + ["".join(rnd.choice('ab," ') for _ in range(12)) for _ in range(400)]
    Path(folder, "data/odd.csv").write_text("size,hidden,screen\n" + "\n".join(lines) + "\n")
    want = {}
    for line in lines:
        cells = next(csv.reader(io.StringIO(line)))
        if len(cells) == 3:
            key = tuple(c.strip() or None for c in (cells[0], cells[2]))
            want[key] = want.get(key, 0) + 1
    settings = catalog(privacy="threshold", min_group_size=1, max_rows=1000)
    settings["datasets"] = [{"name": "odd", "path": "data/odd.csv", "columns": [
        {"name": "size", "access": "public"}, {"name": "hidden"}, {"name": "screen", "access": "public"}]}]
    async with server(folder, settings) as ask:
        r = await ask(dataset="odd", group_by=["size", "screen"])
        got = {(a, b): n for a, b, n in r["rows"]}
        assert got == want and ('5"', '6"') in got, {k: (got.get(k), want.get(k)) for k in set(got) ^ set(want)}
        assert "91234" not in str(r) and "Left out" not in str(r)
    print("  odd CSV lines do not move hidden values")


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


def safe_saving(folder):
    """Nothing on the settings page may silently lose settings or weaken the protection."""
    path = Path(folder, "catalog.json")
    settings = catalog(future=1) | {"features": ["clustering"], "note": "by hand", "connections": {"db": {"user": "me"}}}
    settings["datasets"][0] |= {"future": 1}
    settings["datasets"][0]["columns"][3]["future"] = 1
    table = {"name": "table", "type": "postgres", "connection": "db", "table": "t", "columns": []}
    settings["datasets"].append(table)
    path.write_text(json.dumps(settings))
    page = SettingsPage(Path(folder), reload=lambda: None)
    address, secret = page.start().split("/#")

    def http_request(method, where, body=b"", **headers):
        connection = http.client.HTTPConnection(address.removeprefix("http://"), timeout=20)
        connection.request(method, where, body, {"X-Secret": secret, **headers})
        r = connection.getresponse()
        return r.status, json.loads(r.read()), r.headers.get("X-Version")

    def form(state, **changes):
        return {k: state[k] for k in ("min_group_size", "privacy", "version")} | {
            "datasets": [f for f in state["files"] if f["enabled"]]} | changes

    def refused(wanted, expected):
        before = path.read_bytes()
        status, reply, _ = http_request("POST", "/save", json.dumps(wanted).encode())
        assert status == 400 and expected in reply["error"] and path.read_bytes() == before, reply

    # Saving without changes keeps what the page does not know.
    old_tab = http_request("GET", "/state")[1]
    status, _, version = http_request("POST", "/save", json.dumps(form(old_tab, min_group_size=6)).encode())
    saved = json.loads(path.read_text())
    assert status == 200 and saved["note"] == "by hand" and saved["features"] == ["clustering"] and table in saved["datasets"]
    staff = next(d for d in saved["datasets"] if d["name"] == "employees")
    assert staff["future"] == saved["policy"]["future"] == staff["columns"][3]["future"] == 1, saved

    # An old tab cannot overwrite newer settings; the tab that saved can go on.
    refused(form(old_tab, min_group_size=7), "somewhere else")
    assert http_request("POST", "/save", json.dumps(form(old_tab, version=version)).encode())[0] == 200
    now = http_request("GET", "/state")[1]
    refused(form(now, privacy="threshold"), "turn off the noise")
    for length in ("-1", "x", "6000000"):
        assert http_request("POST", "/save", **{"Content-Length": length})[0] == 400, length
    assert http_request("POST", "/save", json.dumps(form(now, privacy="threshold", turn_off_noise=True)).encode())[0] == 200

    # A damaged file is reported, not replaced by the defaults.
    path.write_text(path.read_text()[:-20])
    status, reply, _ = http_request("GET", "/state")
    assert status == 400 and "damaged" in reply["error"], reply
    refused(form(now), "somewhere else")
    refused({k: v for k, v in form(now).items() if k != "version"}, "damaged")

    # Many requests open one tab, and the secret does not get into the log.
    class Browser:
        def __init__(self, works):
            self.works, self.tabs, self.real = works, 0, page_module.subprocess.run

        def __call__(self, *args, **kwargs):
            self.tabs += 1
            if not self.works:
                raise OSError("no browser")

    if sys.platform != "win32":
        for works in (True, False):
            page = SettingsPage(Path(folder), reload=lambda: None)
            browser, log = Browser(works), io.StringIO()
            page_module.subprocess.run = browser
            try:
                with contextlib.redirect_stderr(log):
                    assert [page.open() for _ in range(5)] == [works] * 5
            finally:
                page_module.subprocess.run = browser.real
            assert browser.tabs == (1 if works else 5) and page.secret not in log.getvalue()
        file = Path(log.getvalue().split(": ")[-1].strip())
        assert page.secret in file.read_text() and file.stat().st_mode & 0o077 == 0
        for line in log.getvalue().splitlines():
            Path(line.split(": ")[-1]).unlink()
    print("  settings page: no lost settings, no silent change to exact answers")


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
        await slow_questions(tmp)
        await work_does_not_multiply(tmp)
        await threshold_leaks(tmp)
        await odd_csv_lines(tmp)
        for platforms in (["java"], ["spark"]):
            await one_person_with_many_rows(tmp, platforms)
        bad_settings(tmp)
        await settings_page(tmp)
        safe_saving(tmp)
    print("privacy: all checks passed")


if __name__ == "__main__":
    asyncio.run(main())
