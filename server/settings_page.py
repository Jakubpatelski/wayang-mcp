"""A local web page where the user, not the model, decides what each column may be used for.

It writes catalog.json in the data folder. Only this computer can reach it, and every request needs a secret that is
handed to the user's browser and never to the model.
"""

import csv
import hashlib
import json
import math
import os
import re
import secrets
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Callable

ACCESS = ("hidden", "aggregate", "key", "public")
EMPTY = {"policy": {"min_group_size": 5, "max_rows": 100}, "platforms": ["java"], "datasets": []}
MAX_FILES = 300
SAMPLE_ROWS = 1000
PRIVACY = ("threshold", "noise")
MAX_REQUEST = 5_000_000
OPEN_EVERY = 10  # seconds
# What the page decides. Anything else in catalog.json was set by hand and is kept.
PAGE_COLUMN = {"name", "type", "access", "description", "unique", "lower", "upper"}
PERSON_LIMITS = ("max_rows_per_person", "max_groups_per_person")
PAGE_DATASET = {"name", "description", "path", "columns", "subject", "about_people", "one_row_per_person", *PERSON_LIMITS}


class Invalid(Exception):
    """A problem to show to the user on the page."""


def inspect(path: Path) -> list[dict[str, str]]:
    """Column names and guessed types of a CSV file."""
    try:
        with open(path, newline="", encoding="utf-8-sig") as f:
            reader = csv.reader(f)
            header = next(reader, None)
            sample = [row for _, row in zip(range(SAMPLE_ROWS), reader)]
    except UnicodeDecodeError:
        raise Invalid("Not saved as UTF-8. Save it again as 'CSV UTF-8'.") from None
    except (OSError, csv.Error):
        raise Invalid("The file cannot be read as CSV.") from None
    if not header:
        raise Invalid("The file is empty.")
    if len(header) == 1 and (";" in header[0] or "\t" in header[0]):
        raise Invalid("The columns are not separated by commas. Export the file again with commas.")
    if len(set(header)) != len(header) or not all(name.strip() for name in header):
        raise Invalid("Every column needs its own name in the first line.")
    if any("\n" in cell for row in [header, *sample] for cell in row):
        raise Invalid("Some cells contain line breaks, which are not supported.")

    def is_number(i: int) -> bool:
        cells = [row[i].strip() for row in sample if i < len(row) and row[i].strip() not in ("", "NA")]
        try:
            return bool(cells) and all(float(c) is not None for c in cells)
        except ValueError:
            return False

    return [{"name": name, "type": "number" if is_number(i) else "string"} for i, name in enumerate(header)]


def is_unique(path: Path, index: int) -> bool:
    """Whether a column can be the lookup side of a join."""
    seen = set()
    with open(path, newline="", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        next(reader, None)
        for row in reader:
            if index < len(row):
                key = row[index].strip()  # the engine ignores spaces around a key too
                if key in seen:
                    return False
                seen.add(key)
    return True


def bounds(column: str, chosen: dict[str, Any], required: bool) -> dict[str, float]:
    """The lowest and highest plausible value. Never suggested from the file: that would tell the AI about real values."""
    low, high = chosen.get("lower"), chosen.get("upper")
    if low is None and high is None and not required:
        return {}
    if not all(type(v) in (int, float) and math.isfinite(v) and abs(v) <= 1e15 for v in (low, high)) or low >= high:
        raise Invalid(f"'{column}': fill in the lowest and the highest value that is plausible.")
    return {"lower": low, "upper": high}


class SettingsPage:
    def __init__(self, data_dir: Path, reload: Callable[[], None]):
        self.data_dir = data_dir.resolve()
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.catalog = self.data_dir / "catalog.json"
        if not self.catalog.exists():
            self._write(json.dumps(EMPTY, indent=2))
        self._reload = reload
        self._save_lock = threading.Lock()
        self._opened = float("-inf")
        self.secret = secrets.token_urlsafe(24)
        self._server: ThreadingHTTPServer | None = None

    def start(self) -> str:
        """Start the page if needed and return its address, which contains the secret."""
        if self._server is None:
            self._server = ThreadingHTTPServer(("127.0.0.1", 0), self._handler())
            threading.Thread(target=self._server.serve_forever, daemon=True).start()
        return f"http://127.0.0.1:{self._server.server_port}/#{self.secret}"

    def open(self) -> bool:
        url = self.start()
        if time.monotonic() - self._opened < OPEN_EVERY:
            return True  # it was opened just now; an AI app that keeps asking must not fill the browser with tabs
        try:
            if sys.platform == "win32":
                os.startfile(url)
                self._opened = time.monotonic()
                return True
            # Not Python's webbrowser module: what it prints could end up in the MCP messages on stdout.
            command = "open" if sys.platform == "darwin" else "xdg-open"
            subprocess.run([command, url], check=True, timeout=10,
                           stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            self._opened = time.monotonic()
            return True
        except (OSError, subprocess.SubprocessError):
            # The address contains the secret and logs get shared, so it goes into a file that only this user can read.
            handle, name = tempfile.mkstemp(prefix="ask-your-data-", suffix=".txt")
            with os.fdopen(handle, "w", encoding="utf-8") as f:
                f.write(url + "\n")
            print("Open the address in this file in a browser to change the data settings:", name, file=sys.stderr)
            return False

    # What the page shows and saves

    def _files(self) -> dict[str, Path]:
        """CSV files inside the data folder, by relative path. Links that lead outside it are ignored."""
        found = {}
        for path in sorted(self.data_dir.rglob("*")):
            relative = path.relative_to(self.data_dir)
            if (path.suffix.lower() == ".csv" and path.is_file() and path.resolve().is_relative_to(self.data_dir)
                    and not any(part.startswith(".") for part in relative.parts)):
                found[relative.as_posix()] = path
                if len(found) == MAX_FILES:
                    break
        return found

    def _load(self) -> dict[str, Any]:
        """The saved settings. Never guess: showing defaults for a damaged file would lose the real ones on Save."""
        try:
            catalog = json.loads(self.catalog.read_text(encoding="utf-8"))
        except FileNotFoundError:
            return dict(EMPTY)
        except (OSError, ValueError):
            catalog = None
        if not isinstance(catalog, dict):
            raise Invalid("The settings file catalog.json is damaged. Repair it, or delete it to start again.")
        return catalog

    def _version(self) -> str:
        """Changes whenever catalog.json changes, so an old page cannot overwrite newer settings."""
        return hashlib.sha256(self.catalog.read_bytes()).hexdigest() if self.catalog.exists() else ""

    def state(self) -> dict[str, Any]:
        version = self._version()  # before reading, so that a change in between is noticed on Save
        catalog = self._load()
        policy = catalog.get("policy", {})
        saved = {Path(d.get("path", "")).as_posix(): d for d in catalog.get("datasets", [])}
        files = []
        for relative, path in self._files().items():
            d = saved.get(relative, {})
            entry = {"path": relative, "enabled": bool(d), "description": d.get("description", ""),
                     "name": d.get("name") or re.sub(r"\W+", "_", path.stem).strip("_").lower() or "data",
                     "subject": d.get("subject"), "about_people": d.get("about_people", True),
                     "one_row_per_person": d.get("one_row_per_person", False),
                     **{limit: d.get(limit, 1) for limit in PERSON_LIMITS}, "columns": [], "problem": None}
            try:
                old = {c["name"]: c for c in d.get("columns", [])}
                for column in inspect(path):
                    # New columns start hidden, so nothing is shared by accident.
                    before = old.get(column["name"], {})
                    entry["columns"].append({
                        "name": column["name"], "type": before.get("type", "string") if before else column["type"],
                        "access": before.get("access", "hidden"), "description": before.get("description", ""),
                        "lower": before.get("lower"), "upper": before.get("upper")})
            except Invalid as e:
                entry["problem"], entry["enabled"] = str(e), False
            files.append(entry)
        return {"folder": str(self.data_dir), "files": files, "version": version,
                "min_group_size": policy.get("min_group_size", 5), "privacy": policy.get("privacy", "threshold"),
                "questions": int(policy.get("epsilon_budget", 10) / policy.get("epsilon_per_query", 0.5) + 1e-9)}

    def save(self, wanted: dict[str, Any]) -> str:
        """Returns the version of the new settings."""
        with self._save_lock:
            if "version" in wanted and wanted["version"] != self._version():
                raise Invalid("The settings were changed somewhere else. Reload this page and make your changes again.")
            new = self._validated(wanted)
            old = self.catalog.read_text(encoding="utf-8") if self.catalog.exists() else json.dumps(EMPTY)
            self._write(json.dumps(new, indent=2, ensure_ascii=False))
            try:
                self._reload()
            except Exception as e:
                print("New data settings were rejected:", e, file=sys.stderr)
                self._write(old)
                try:
                    self._reload()
                except Exception as again:
                    print(again, file=sys.stderr)
                raise Invalid("The engine could not load these settings, so the old ones were kept. "
                              "Details are in the server log.") from None
            return self._version()

    def _validated(self, wanted: dict[str, Any]) -> dict[str, Any]:
        files = self._files()
        size = wanted.get("min_group_size")
        if type(size) is not int or not 1 <= size <= 1000:
            raise Invalid("The smallest group must be a whole number from 1 to 1000.")
        old = self._load()
        privacy = wanted.get("privacy") or old.get("policy", {}).get("privacy", "threshold")
        if privacy not in PRIVACY:
            raise Invalid("Choose how answers about people are protected.")
        if (old.get("policy", {}).get("privacy") == "noise" and privacy != "noise"
                and wanted.get("turn_off_noise") is not True):
            raise Invalid("This would turn off the noise. Reload the page and confirm it.")
        # Datasets that the page cannot show, such as database tables, stay as they are.
        datasets = [d for d in old.get("datasets", []) if d.get("type", "csv") != "csv"]
        names = {d.get("name") for d in datasets}
        before = {Path(d.get("path", "")).as_posix(): d for d in old.get("datasets", []) if d not in datasets}
        for d in wanted.get("datasets", []):
            path = files.get(d.get("path"))
            if path is None:
                raise Invalid("A file is no longer in the folder. Reload the page.")
            name = str(d.get("name", ""))
            if not re.fullmatch(r"\w{1,60}", name) or name in names:
                raise Invalid(f"'{name}': each dataset needs its own name, made of letters, digits and _.")
            names.add(name)
            subject, nobody = d.get("subject"), d.get("about_people") is False
            one_row = d.get("one_row_per_person") is True
            noisy = privacy == "noise" and not nobody
            if noisy and not subject and not one_row:
                raise Invalid(f"'{name}': choose who the rows are about.")
            known = before.get(d["path"], {})
            old_columns = {c.get("name"): c for c in known.get("columns", [])}
            real = [c["name"] for c in inspect(path)]
            chosen = {c.get("name"): c for c in d.get("columns", [])}
            if set(chosen) != set(real):
                raise Invalid(f"The columns of '{name}' have changed. Reload the page.")
            columns = []
            for index, column in enumerate(real):
                access, kind = chosen[column].get("access"), chosen[column].get("type")
                if access not in ACCESS or kind not in ("string", "number"):
                    raise Invalid(f"Unknown setting for '{column}'.")
                entry = {"name": column, "type": kind, "access": access}
                if chosen[column].get("description"):
                    entry["description"] = str(chosen[column]["description"])
                # Whether values repeat can depend on one person, and noise mode does not need to know it.
                if access in ("key", "public") and not noisy and is_unique(path, index):
                    entry["unique"] = True
                if kind == "number" and access in ("aggregate", "public"):
                    entry |= bounds(column, chosen[column], required=noisy and access == "aggregate")
                by_hand = {k: v for k, v in old_columns.get(column, {}).items() if k not in PAGE_COLUMN}
                columns.append({**by_hand, **entry})
            dataset = {"name": name, "description": str(d.get("description") or ""), "path": d["path"]}
            if subject:
                if subject not in real:
                    raise Invalid(f"'{name}' has no column '{subject}'.")
                dataset["subject"] = subject
                for limit in PERSON_LIMITS:
                    value = d.get(limit, 1)
                    if type(value) is not int or not 1 <= value <= 1000:
                        raise Invalid(f"'{name}': the limits for one person must be whole numbers from 1 to 1000.")
                    if value != 1:
                        dataset[limit] = value
            elif nobody:
                dataset["about_people"] = False
            elif one_row:
                dataset["one_row_per_person"] = True
            by_hand = {k: v for k, v in known.items() if k not in PAGE_DATASET}
            datasets.append({**by_hand, **dataset, "columns": columns})
        policy = {**EMPTY["policy"], **old.get("policy", {}), "min_group_size": size}
        if privacy != policy.get("privacy", "threshold"):
            policy["privacy"] = privacy
        platforms = old.get("platforms") or EMPTY["platforms"]
        if platforms == EMPTY["platforms"]:  # the extension with Spark offers more than this default
            platforms = os.environ.get("WAYANG_MCP_PLATFORMS", "java").split(",")
        return {**old, "policy": policy, "platforms": platforms, "datasets": datasets}

    def _write(self, text: str) -> None:
        temporary = self.catalog.with_suffix(".tmp")
        temporary.write_text(text, encoding="utf-8")
        os.replace(temporary, self.catalog)

    # HTTP

    def _handler(page) -> type[BaseHTTPRequestHandler]:
        html = Path(__file__).with_name("settings_page.html").read_bytes()

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args: Any) -> None:
                pass

            def reply(self, status: int, body: bytes, kind: str = "application/json", version: str = "") -> None:
                self.send_response(status)
                if version:
                    self.send_header("X-Version", version)
                self.send_header("Content-Type", f"{kind}; charset=utf-8")
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("Referrer-Policy", "no-referrer")
                self.send_header("X-Frame-Options", "DENY")
                self.end_headers()
                self.wfile.write(body)

            def allowed(self) -> bool:
                """Other websites and programs do not know the secret; the Host check stops DNS tricks."""
                return (self.headers.get("Host") == f"127.0.0.1:{self.server.server_port}"
                        and secrets.compare_digest(self.headers.get("X-Secret", "").encode(), page.secret.encode()))

            def do_GET(self) -> None:
                if self.path == "/":  # the page itself holds no data
                    self.reply(200, html, "text/html")
                elif self.path == "/state" and self.allowed():
                    try:
                        self.reply(200, json.dumps(page.state()).encode())
                    except Invalid as e:
                        self.reply(400, json.dumps({"error": str(e)}).encode())
                else:
                    self.reply(403, b"{}")

            def do_POST(self) -> None:
                if self.path != "/save" or not self.allowed():
                    self.reply(403, b"{}")
                    return
                try:
                    length = self.headers.get("Content-Length", "")
                    if not re.fullmatch(r"[0-9]{1,9}", length) or int(length) > MAX_REQUEST:
                        self.close_connection = True
                        raise Invalid("The request is too large or has no size.")
                    version = page.save(json.loads(self.rfile.read(int(length))))
                    self.reply(200, b'{"ok":true}', version=version)
                except Invalid as e:
                    self.reply(400, json.dumps({"error": str(e)}).encode())
                except Exception as e:
                    print("Saving failed:", repr(e), file=sys.stderr)
                    self.reply(500, b'{"error":"Saving failed. Details are in the server log."}')

        return Handler
