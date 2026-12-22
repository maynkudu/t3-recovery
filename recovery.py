#!/usr/bin/python3
"""Local T3 Recovery service. screen.py draws the terminal screens."""
from pathlib import Path
import argparse
import fcntl
import json
import os
import subprocess
import time
from uuid import uuid4

from engine import (armed_since, choose, finish, ingest, initial, migrate,
                    new_job, receipt, record, reserve, start_compact)
from observe import epoch, snapshot, stamp
from policy import MAX_AGE, TRANSIENT, supports_compaction

ROOT = Path.home() / ".local/state/t3-recovery"
STATE = ROOT / "state.json"
CLI = Path.home() / ".local/bin/t3"
INTERRUPT = Path(__file__).resolve().with_name("interrupt.mjs")
RPC_ERRORS = (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError, AttributeError)
RUNTIME = Path.home() / ".t3/userdata/server-runtime.json"


def server_version():
    return json.loads(RUNTIME.read_text())["serverVersion"]


def compatible():
    """Only send with the T3 version that last passed `t3-recovery test`."""
    try:
        return json.loads((ROOT / "tested.json").read_text())["version"] == server_version()
    except (OSError, ValueError, KeyError, TypeError):
        return False


def run(args, message=None, timeout=15):
    return subprocess.run(args, input=message, capture_output=True, check=True, timeout=timeout,
                          text=True, env={**os.environ, "LC_ALL": "C"}).stdout


def show(thread):
    # After an update the command is newer than the running server until T3 restarts.
    if run([CLI, "--version"]).split()[-1].removeprefix("v") != server_version():
        raise ValueError("Restart T3 to finish its update")
    return json.loads(run([CLI, "thread", "show", thread, "--messages", "0", "--json", "--log-level", "none"]))["thread"]


def send(thread, message):
    return json.loads(run([CLI, "thread", "send", thread, "-", "--json", "--log-level", "none"], message, 30))


def interrupt(job):
    payload = dict(threadId=job["thread"], runId=job["rid"], marker=job["marker"])
    receipt = json.loads(run(["/usr/bin/node", INTERRUPT], json.dumps(payload), 20))
    if not isinstance(receipt.get("sequence"), int):
        raise ValueError("Unconfirmed interrupt")


def online():
    return run(["/usr/bin/nmcli", "-t", "-f", "STATE,CONNECTIVITY", "general"], timeout=6).strip() == "connected:full"


def disconnected(start, end):
    changes = run(["/usr/bin/journalctl", "-u", "NetworkManager", "--no-pager", "--quiet", "-o", "cat",
                   "--since", "@" + str(int(start) - 10), "--until", "@" + str(int(end) + 1)], timeout=8)
    return any("state is now" in s and "CONNECTED_GLOBAL" not in s for s in changes.splitlines())


def save(state):
    tmp = STATE.with_suffix(".tmp")
    with tmp.open("w") as stream:
        json.dump(state, stream, separators=(",", ":"), allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    tmp.replace(STATE)
    directory = os.open(ROOT, os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def unchanged(job, remote, running=False):
    statuses = ("running",) if running else ("completed", "failed")
    if job.get("interrupted") == job["rid"]:
        statuses = ("interrupted",)
    return (remote.get("threadId") == job["thread"] and remote.get("latestRunId") == job["rid"]
            and remote.get("providerInstanceId") == job["provider"] and remote.get("model") == job["model"]
            and remote.get("interactionMode") == "default" and remote.get("status") in statuses
            and remote["activeRunId"] == (job["rid"] if running else None) and remote["pendingRequestCount"] == 0
            and not remote["archived"] and not remote["settled"] and not remote["snoozed"]
            and not remote["relationshipToParent"] and not remote.get("pendingBackgroundTasks"))


def validate(db, job):
    if db.latest(job["thread"]) != job["rid"] or db.busy(job["thread"]):
        return False
    marker = job["marker"] if job.get("interrupted") == job["rid"] else None
    check = db.result(job["rid"], marker=marker)
    if (job["action"] == "compact" and not marker and job["kind"] in ("context", "tools")
            and check and not check.user_compact and check.kind != job["kind"]):
        return False
    return bool(check and not check.unsafe and check.provider == job["provider"]
                and check.signature == job["signature"] and check.driver == job["driver"]
                and (job["action"] != "compact" or supports_compaction(check.driver)))


def live_target(state, db, rid, signal):
    r = db.result(rid, running=True)
    if (not r or r.unsafe or r.signal != signal or r.user_compact or not supports_compaction(r.driver)
            or db.latest(r.thread) != rid or db.busy(r.thread, rid)):
        return None
    prior = state["jobs"].get(r.thread)
    if prior:
        if (prior["phase"] != "sent" or prior["action"] != "resume" or prior["compacts"]
                or prior["rid"] != rid or prior["signature"] != r.signature or r.source != "agent"):
            return None
        job = dict(prior, kind=r.kind, needs_t3=r.needs_t3)
    elif r.source == "user":
        job = new_job(r)
    else:
        return None
    return job if db.ready(job, running=True) else None


def scan_live(state, now, db):
    # Require the same uncorrected failure on two scans, with no subsequent progress.
    previous = state.get("signals", {})
    pending = state["signals"] = {}
    deferred = state["live_defer"] = {rid: due for rid, due in state.get("live_defer", {}).items() if due > now}
    target = None
    for rid, signal in db.live_failures(max(state["live_since"], now - MAX_AGE)):
        if rid in state["seen"]:
            continue
        pending[rid] = list(signal)
        if target or rid in deferred or previous.get(rid) != list(signal) or now - signal[2] < 10:
            continue
        job = live_target(state, db, rid, signal)
        if job:
            target = job, signal
    return target


def stop_live(state, now, job, signal):
    state["live_defer"][job["rid"]] = now + 30
    if not compatible() or not online():
        return
    try:
        if not unchanged(job, show(job["thread"]), running=True):
            return
    except RPC_ERRORS:
        return
    with snapshot() as db:
        if live_target(state, db, job["rid"], signal) != job:
            return
    # If the response is lost, only a matching T3 stop record can advance this job.
    job.update(phase="stopping", action="interrupt", marker=uuid4().hex, due=now + 120,
               failure_ordinal=signal[1])
    state["jobs"][job["thread"]] = job
    record(state, now, job, "interrupt requested")
    save(state)
    try:
        interrupt(job)
    except RPC_ERRORS:
        record(state, now, job, "checking uncertain interrupt")
    save(state)
    return True


def verify_stop(state, now, db, job):
    row = db.query("SELECT status FROM @runs WHERE run_id=?", job["rid"]).fetchone()
    if row and row[0] == "running" and now < job["due"]:
        return
    r = db.result(job["rid"], marker=job["marker"])
    if (not r or r.unsafe or r.signature != job["signature"] or r.provider != job["provider"]
            or not r.signal or r.signal[:2] != (job["kind"], job["failure_ordinal"])):
        state["seen"][job["rid"]] = now
        return finish(state, now, job, "interrupt unverified")
    job["interrupted"] = job["rid"]
    r.kind, r.needs_t3 = job["kind"], job["needs_t3"]
    start_compact(state, job, r, now)


def collect(state, now, db):
    # Overlap the cursor for projection lag. An incident can never predate arming.
    since = max(state["since"], state["cursor"] - 120, now - MAX_AGE)
    results = []
    for row in db.fresh(since):
        if (row["run_id"] not in state["seen"]
                and epoch(row["completed_at"]) >= armed_since(state, row["provider_instance_id"])):
            r = db.result(row["run_id"])
            if r:
                results.append(r)
    return results


def prune(state, now, db):
    for job in list(state["jobs"].values()):
        if job["phase"] == "dispatching":
            finish(state, now, job, "delivery uncertain")
        elif db.latest(job["thread"]) != job["rid"]:
            finish(state, now, job, "newer activity")
        elif job["phase"] == "stopping":
            verify_stop(state, now, db, job)
        elif job["phase"] == "waiting" and not validate(db, job):
            finish(state, now, job, "guard stopped recovery")
        elif job["phase"] == "sent":
            row = db.query("SELECT status FROM @runs WHERE run_id=?", job["rid"]).fetchone()
            if not row or row[0] in ("interrupted", "cancelled", "rolled_back", "waiting"):
                finish(state, now, job, "stopped or waiting for user")


def candidate(state, now, db, connected):
    def capacity(job):
        provider = job["provider"]
        return db.active(now, provider), connected and db.ready(job), db.pressure(now, provider)
    chosen = choose(state, now, capacity)
    tracked = {j["rid"] for j in state["jobs"].values() if j["phase"] == "sent"}
    return chosen if chosen and not db.recovering(tracked) else None


def tick(state, now):
    state.setdefault("live_since", now)
    with snapshot() as db:
        results = collect(state, now, db)
    connected = online() if results or state["jobs"] else False
    for r in results:
        if r.kind in TRANSIENT and (not connected or disconnected(r.network_start or r.end, r.end)):
            r.kind = "network"
            r.pressure = False
            r.retry_until = 0
        if not connected and (r.kind or r.thread in state["jobs"]):
            r.unsafe = True
        ingest(state, r, now)
    state["cursor"] = now
    with snapshot() as db:
        prune(state, now, db)
        live = scan_live(state, now, db)
        job = candidate(state, now, db, connected)
    if live and stop_live(state, now, *live):
        return
    if not job:
        return
    if not compatible():
        return finish(state, now, job, "T3 version not tested")
    with snapshot() as db:
        if not validate(db, job):
            return finish(state, now, job, "guard stopped recovery")
    try:
        remote = show(job["thread"])
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, TypeError):
        job["due"] = time.time() + 60
        return record(state, now, job, "T3 read unavailable")
    if not unchanged(job, remote):
        return finish(state, now, job, "T3 changed")
    if not online():
        return
    with snapshot() as db:
        if not validate(db, job):
            return finish(state, now, job, "changed before delivery")
        check_time = time.time()
        if candidate(state, check_time, db, True) is not job:
            return
        if any(r.provider == job["provider"] for r in collect(state, check_time, db)):
            return
    message = reserve(state, job, check_time)
    # Persist before the CLI call. If the process dies, never guess whether T3 accepted it.
    save(state)
    try:
        sent = send(job["thread"], message)
        receipt(state, job, sent, time.time())
    except (OSError, subprocess.SubprocessError, ValueError, KeyError, AttributeError):
        finish(state, time.time(), job, "delivery uncertain")
    save(state)


def daemon():
    os.umask(0o077)
    ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
    lock = (ROOT / "lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    now = time.time()
    save(migrate(json.loads(STATE.read_text()), now) if STATE.exists() else initial(now))
    print("Watching active turns and new outcomes across local T3 providers", flush=True)
    while True:
        try:
            state = json.loads(STATE.read_text())
            if state["version"] != 2:
                raise ValueError("unknown state version")
            prior = state["events"][-1:] or [None]
            tick(state, time.time())
            save(state)
            if state["events"] and state["events"][-1] != prior[-1]:
                event = state["events"][-1]
                print(*event[1:], flush=True)
                if event[3] in ("delivery uncertain", "tools unavailable or unverified",
                                "T3 version not tested", "sent as an answer to a question",
                                "attempt limit", "recovery stopped", "interrupt unverified", "compaction unverified"):
                    subprocess.run(["/usr/bin/notify-send", "T3 Recovery", event[2] + " • " + event[3]],
                                   timeout=5, capture_output=True)
        except Exception as error:
            # A CLI exception may include message text. Journal only the error class.
            print("Recovery paused this cycle", type(error).__name__, flush=True)
        time.sleep(5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(prog="t3-recovery", description="Recover T3 chats that stop because of an error.",
                                     epilog="Run it alone for the live screen.")
    parser.add_argument("command", choices=["status", "replay", "test", "watch"], nargs="?",
                        help="status: print once. replay: count past failures. test: approve this T3 version. watch: run the service")
    parser.add_argument("--until", default=stamp(time.time()), type=lambda t: stamp(epoch(t)),
                        help="replay only failures before this time")
    parser.add_argument("--provider", help="test with this provider instance, with --model")
    parser.add_argument("--model", help="test with this model, with --provider")
    args = parser.parse_args()
    if bool(args.provider) != bool(args.model):
        parser.error("--provider and --model go together")
    if args.command == "watch":
        daemon()
    elif args.command == "test":
        import selftest
        raise SystemExit(selftest.main(args.provider, args.model))
    else:
        import screen  # Kept out of the service, which does not need rich.
        if args.command == "replay":
            screen.replay(args.until)
        elif args.command == "status":
            screen.status()
        else:
            screen.main()
