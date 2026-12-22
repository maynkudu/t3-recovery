"""What T3 Recovery shows in the terminal. The service itself never loads this file."""
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime
from hashlib import sha256
from pathlib import Path
import json
import os
import re
import select
import subprocess
import sys
import termios
import threading
import time
import tty

try:
    from rich.console import Console, Group
    from rich.live import Live
    from rich.padding import Padding
    from rich.table import Table
    from rich.text import Text
except ImportError:
    sys.exit("t3-recovery needs python-rich. Install it with: sudo pacman -S python-rich")

import recovery
from engine import capacity_hold, dispatch_hold, migrate
from observe import stamp

UNIT = "t3-recovery.service"
KINDS = {"context": "Context full", "tools": "Lost its tools", "upstream": "Provider error",
         "throttled": "Rate limited", "runtime": "Agent stopped", "network": "Offline",
         "task_delivery": "Task text missing",
         "blocked": "Account or policy", "partial": "Reply cut off", "unknown": "Not recognized"}
STEPS = {"compact": "compact", "resume": "continue", "probe": "check tools", "interrupt": "stop the stuck turn"}


def palette():
    """Caelestia's current colors, or the terminal's own when they are unavailable."""
    try:
        c = json.loads((Path.home() / ".local/state/caelestia/scheme.json").read_text())["colours"]
        return {"accent": f'#{c["primary"]}', "text": f'#{c["onSurface"]}', "dim": f'#{c["onSurfaceVariant"]}',
                "faint": f'#{c["outline"]}', "bad": f'#{c["error"]}'}
    except (OSError, ValueError, KeyError):
        return {"accent": "magenta", "text": "default", "dim": "bright_black", "faint": "bright_black", "bad": "red"}


C = palette()
console = Console(highlight=False)


def plural(count, word):
    return f'{count} {word}{"" if count == 1 else "s"}'


def span(seconds):
    seconds = max(0, int(seconds))
    for size, unit in ((86400, "d"), (3600, "h"), (60, "m")):
        if seconds >= size:
            return f"{seconds // size}{unit}"
    return f"{seconds}s"


def size(count):
    return f"{count / 1e6:.1f} MB" if count >= 1e6 else f"{count / 1e3:.0f} KB"


# --- Reading ------------------------------------------------------------------

@dataclass
class Provider:
    name: str
    active: int
    ready: int
    pressure: bool
    cooldown: float


@dataclass
class View:
    """Everything on the screen, read at one moment."""
    now: float
    running: bool
    tested: bool
    version: str
    online: bool
    last_scan: float | None = None
    providers: list[Provider] = field(default_factory=list)
    jobs: list[tuple[str, str, str]] = field(default_factory=list)     # chat, problem, what happens next
    history: list[tuple[float, str, str, str]] = field(default_factory=list)  # time, chat, problem, result
    uploads: list[str] = field(default_factory=list)
    untracked: bool = False


def service_running():
    return subprocess.run(["systemctl", "--user", "is-active", "--quiet", UNIT], timeout=5).returncode == 0


def quietly(check):
    try:
        return check()
    except recovery.RPC_ERRORS:
        return False


def chat_titles(db, state):
    """Map the ledger's thread ids and hashed run keys back to chat titles."""
    since = min([e[0] for e in state["events"]] + [j["first"] for j in state["jobs"].values()], default=None)
    if since is None:
        return {}
    titles = {}
    for run, thread, title in db.query(
            """SELECT r.run_id,r.thread_id,t.title FROM @runs r JOIN @threads t USING(thread_id)
               WHERE r.requested_at>=? OR r.completed_at>=? OR r.completed_at IS NULL""",
            stamp(since - 86400), stamp(since - 86400)):
        titles[thread] = titles[sha256(run.encode()).hexdigest()[:12]] = title
    return titles


def read_uploads(now):
    lines = []
    for path in sorted((recovery.ROOT / "transport").glob(stamp(now)[:10] + "*.json")):
        try:
            data = json.loads(path.read_text())
            lines.append(f'{data["provider"]}: {plural(data["requests"], "request")} today, '
                         f'{size(data["bodyBytes"])} sent instead of {size(data["originalBytes"])}')
        except (OSError, ValueError, KeyError, TypeError):
            continue  # The proxy may be replacing this file.
    return lines


def next_step(state, job, now, hold):
    step = STEPS.get(job["action"], job["action"])
    if job["phase"] == "sent":
        return f"Sent: {step}. Waiting for it to finish"
    if job["phase"] == "stopping":
        return "Stopping the stuck turn"
    if job["due"] > now:
        return f'Will {step} in {span(job["due"] - now)}'
    return f"Will {step}" + (f". Held: {hold}" if hold else " next")


def read():
    now = time.time()
    state = migrate(json.loads(recovery.STATE.read_text()), now) if recovery.STATE.exists() else None
    view = View(now, service_running(), quietly(recovery.compatible),
                quietly(recovery.server_version) or "Unknown", quietly(recovery.online),
                state and state["cursor"], uploads=read_uploads(now))
    with recovery.snapshot() as db:
        jobs = list(state["jobs"].values()) if state else []
        view.untracked = db.recovering({j["rid"] for j in jobs if j["phase"] == "sent"})
        holds = {}
        for name in db.provider_instances():
            ready = db.query("SELECT count(*) FROM @provider_sessions WHERE provider_instance_id=? AND status='ready'",
                             name).fetchone()[0]
            ledger = state["providers"].get(name) if state else None
            active, pressure = db.active(now, name), db.pressure(now, name)
            view.providers.append(Provider(name, active, ready, pressure, (ledger or {}).get("hold_until", 0) - now))
            for job in jobs:
                if job["provider"] == name and job["phase"] == "waiting":
                    holds[job["key"]] = "another recovery is running" if view.untracked else dispatch_hold(state, job, now) \
                        or (capacity_hold(ledger, now, active, db.ready(job), pressure) if ledger else "")
        if state:
            titles = chat_titles(db, state)
            view.jobs = [(titles.get(j["thread"]) or "Unknown chat", KINDS.get(j["kind"], j["kind"]),
                          next_step(state, j, now, holds.get(j["key"], ""))) for j in jobs]
            view.history = [(when, titles.get(key) or "Older chat", KINDS.get(kind, kind), result[:1].upper() + result[1:])
                            for when, key, kind, result in reversed(state["events"])]
    return view


# --- Drawing ------------------------------------------------------------------

def headline(view):
    if not view.running:
        return "Recovery is off", "bad"
    if not view.tested:
        return "Watching, but not sending", "bad"
    if not view.online:
        return "Waiting for the internet", "bad"
    if view.jobs:
        return f'Recovering {plural(len(view.jobs), "chat")}', "accent"
    return "Watching your chats", "accent"


def grid(*widths):
    table = Table.grid(padding=(0, 2))
    for width in widths:
        table.add_column(no_wrap=True, overflow="ellipsis", max_width=width)
    return table


def body(view, room=1000):
    """Status, chats in recovery, providers, then as much history as fits in `room` lines."""
    checks = grid(1, 12, None)
    scan = f"Last looked {span(view.now - view.last_scan)} ago" if view.last_scan else "Has never run on this PC"
    for good, name, text in (
            (view.running, "Service", scan if not view.running or not view.last_scan else f"Running. {scan}"),
            (view.tested, "T3 version", f"{view.version}, tested" if view.tested else f"{view.version} is not tested yet, so nothing is sent"),
            (view.online, "Internet", "Online" if view.online else "Offline")):
        checks.add_row(Text("✓" if good else "!", C["accent"] if good else C["bad"]), Text(name, C["text"]),
                       Text(text, C["dim"] if good else C["bad"]))
    parts, used = [checks], 3

    def block(title, table, lines):
        nonlocal used
        if used + lines + 2 <= room:
            parts.extend([Text(), Text(title, f'bold {C["text"]}'), table])
            used += lines + 2

    if view.jobs or view.untracked:
        jobs = grid(34, 18, None)
        for chat, problem, step in view.jobs:
            jobs.add_row(Text(chat, C["text"]), Text(problem, C["dim"]), Text(step, C["accent"]))
        if view.untracked:
            jobs.add_row(Text("An earlier recovery message is still running", C["dim"]))
        block("In recovery", jobs, len(view.jobs) + view.untracked)

    providers = grid(24, None)
    shown = [p for p in view.providers if p.active or p.ready or p.pressure or p.cooldown > 0]
    for p in shown:
        words = [plural(p.active, "active turn")] if p.active else ["Ready"] if p.ready else ["Idle"]
        words += ["retrying after an error"] if p.pressure else []
        words += [f"on hold for {span(p.cooldown)}"] if p.cooldown > 0 else []
        providers.add_row(Text(p.name, C["text"]),
                          Text(", ".join(words), C["bad"] if p.pressure or p.cooldown > 0 else C["accent"] if p.active else C["dim"]))
    idle = len(view.providers) - len(shown)
    if idle:
        providers.add_row(Text(f"{idle} more, not in use", C["faint"]))
    block("Providers", providers, len(shown) + bool(idle))

    fits = min(len(view.history), max(0, room - used - 2 - (len(view.uploads) + 2 if view.uploads else 0)), 10)
    if fits:
        history = grid(12, 30, 18, None)
        history.columns[0].min_width = 5
        for when, chat, problem, result in view.history[:fits]:
            at = datetime.fromtimestamp(when)
            day = at.strftime("%H:%M" if view.now - when < 86400 else "%d %b")
            history.add_row(Text(day, C["faint"]), Text(chat, C["text"]), Text(problem, C["dim"]), Text(result, C["dim"]))
        block("Recent", history, fits)
    if view.uploads:
        block("Compressed uploads", Group(*(Text(u, C["dim"], no_wrap=True, overflow="ellipsis") for u in view.uploads)),
              len(view.uploads))
    return Group(*parts)


def status():
    view = read()
    title, color = headline(view)
    console.print(Padding(Group(Text(title, f"bold {C[color]}"), Text(), body(view)), (1, 3)))


def replay(until):
    totals = {}
    with recovery.snapshot() as db:
        ids = db.query("""SELECT run_id FROM @runs WHERE provider_instance_id IS NOT NULL
                          AND status='failed' AND completed_at<?""", until).fetchall()
    with console.status(Text(f'Reading {plural(len(ids), "failed turn")}', C["dim"]), spinner_style=C["accent"]):
        for start in range(0, len(ids), 20):
            with recovery.snapshot() as db:
                for row in ids[start:start + 20]:
                    if r := db.result(row[0]):
                        totals.setdefault(r.provider, Counter())[KINDS.get(r.kind or "unknown", r.kind)] += 1
    table = grid(24, 20, None)
    for provider, kinds in sorted(totals.items()):
        for i, (kind, count) in enumerate(kinds.most_common()):
            table.add_row(Text("" if i else provider, C["text"]), Text(kind, C["dim"]), Text(str(count), C["accent"]))
    console.print(Padding(Group(Text(f'{plural(len(ids), "failed turn")} in your history', f'bold {C["accent"]}'),
                                Text("Nothing was sent.", C["faint"]), Text(), table), (1, 3)))


# --- The live screen ----------------------------------------------------------

class Screen:
    def __init__(self):
        self.view, self.error, self.message = None, "", ""
        self.asking = None  # The question and what to do on yes.
        self.wake = threading.Event()

    def refresh(self):
        """Read in the background, so slow checks never block a key."""
        while True:
            self.wake.clear()
            try:
                self.view, self.error = read(), ""
            except Exception as error:  # The database or ledger can be briefly unreadable.
                self.error = f"Could not read T3 ({type(error).__name__}). Trying again."
            self.wake.wait(2)

    def footer(self):
        if self.asking:
            return Text(self.asking[0], C["bad"]) + Text("  y  yes    n  no", C["faint"])
        if self.message or self.error:
            return Text(self.message or self.error, C["bad"] if self.error else C["accent"])
        power = f'o  turn {"off" if self.view and self.view.running else "on"}'
        if self.view and not self.view.tested:
            return Text.assemble(("t  test this T3 version", C["accent"]), (f"    {power}    l  log    q  quit", C["faint"]))
        return Text.assemble((power, C["accent"]), ("    l  log    q  quit", C["faint"]))

    def render(self):
        view = self.view
        title, color = headline(view) if view else ("Reading T3", "accent")
        main = [body(view, console.height - 6), Text()] if view else []
        return Padding(Group(Text(title, f"bold {C[color]}"), Text(), *main, self.footer()), (1, 3, 0, 3))

    def switch(self):
        # enable --now links the unit from this folder, so it also starts at login.
        unit = Path(__file__).resolve().with_name(UNIT)
        turn_off = self.view.running
        command = ["disable", "--now", UNIT] if turn_off else ["enable", "--now", str(unit)]
        result = subprocess.run(["systemctl", "--user", *command], capture_output=True, text=True)
        lines = result.stderr.strip().splitlines()
        self.message = (lines[-1] if lines else "systemctl failed.") if result.returncode else \
            "Recovery is off." if turn_off else "Recovery is on. It also starts when you log in."
        self.wake.set()

    def press(self, key):
        """Apply one key. Returns 'quit', 'log' or 'test' when the screen should close."""
        self.message = ""
        if key == "\x03":
            return "quit"
        if self.asking:
            if key in ("y", "Y"):
                (_, then), self.asking = self.asking, None
                return then()
            if key in ("n", "N", "\x1b"):
                self.asking = None
        elif key in ("q", "\x1b"):
            return "quit"
        elif key == "l":
            return "log"
        elif key == "o" and self.view:
            self.asking = ("Turn recovery off?" if self.view.running else
                           "Turn recovery on? It can send messages in chats that fail." if self.view.tested else
                           "Turn recovery on? It will only watch until this T3 version is tested.", self.switch)
        elif key == "t" and self.view and not self.view.tested:
            self.asking = ("Test in a throwaway chat? It uses four short prompts.", lambda: "test")
        return None

    def show(self, fd):
        with Live(self.render(), console=console, screen=True, auto_refresh=False) as live:
            while True:
                live.update(self.render(), refresh=True)
                if not select.select([fd], [], [], 0.2)[0]:
                    continue
                data = os.read(fd, 1024).decode(errors="ignore")
                for key in re.findall(r"\x1b(?:\[[0-9;]*[A-Za-z~]|O[A-Z])|.", data, re.S):
                    if action := self.press(key):
                        return action

    def run(self):
        threading.Thread(target=self.refresh, daemon=True).start()
        fd, old = sys.stdin.fileno(), termios.tcgetattr(sys.stdin)
        try:
            while True:
                tty.setcbreak(fd)
                action = self.show(fd)
                termios.tcsetattr(fd, termios.TCSADRAIN, old)
                if action == "quit":
                    return
                if action == "test":
                    import selftest
                    selftest.main()
                    input("\nPress enter to go back. ")
                    self.wake.set()
                    continue
                subprocess.run(["journalctl", "--user", "-u", UNIT, "-n", "500", "-e"],
                               env={**os.environ, "SYSTEMD_LESS": "RSMK"})
        except KeyboardInterrupt:
            pass
        finally:
            termios.tcsetattr(fd, termios.TCSADRAIN, old)


def main():
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        return status()
    Screen().run()
