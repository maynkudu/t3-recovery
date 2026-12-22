"""Check every step recovery relies on, in a throwaway chat, then approve this T3 version."""
from pathlib import Path
from uuid import uuid4
import json
import subprocess
import time

import recovery
from engine import new_job
from observe import ACTIVE
from policy import instruction

PROJECT = Path.home() / ".t3/scratch"  # T3's folder for chats without a project.


class StepFailed(Exception):
    pass


def require(condition, problem):
    if not condition:
        raise StepFailed(problem)


def wait(check, problem, seconds=120):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        with recovery.snapshot() as db:
            if found := check(db):
                return found
        time.sleep(0.5)
    raise StepFailed(problem)


def finished(rid, marker=None):
    def check(db):
        row = db.query("SELECT status,thread_id FROM @runs WHERE run_id=?", rid).fetchone()
        return bool(row) and row[0] not in ACTIVE and not db.busy(row[1]) and db.result(rid, marker=marker)
    return check


def latest_model():
    """The provider and model that most recently completed a turn, so the test uses one that works."""
    with recovery.snapshot() as db:
        row = db.query("""SELECT provider_instance_id,json_extract(payload_json,'$.modelSelection.model') FROM @runs
                          WHERE status='completed' AND provider_instance_id IS NOT NULL
                          ORDER BY completed_at DESC LIMIT 1""").fetchone()
    require(row, "No finished turn to copy a model from. Pass --provider and --model")
    return tuple(row)


def send(thread, message):
    sent = recovery.send(thread, message)
    require(sent.get("delivery") == "started" and sent.get("threadId") == thread and sent.get("runId"),
            f'T3 reported delivery "{sent.get("delivery")}"')
    return sent["runId"]


def passed(text):
    print("✓", text, flush=True)


def steps(thread, first):
    r = wait(finished(first), "The first reply did not finish")
    require(r.status == "completed", "The first reply failed. Try another --provider and --model")
    require(not r.unsafe, "Recovery would not trust an ordinary chat")
    remote = recovery.show(thread)
    require(recovery.unchanged(new_job(r), remote), "T3 describes the chat differently")
    passed("Read the chat")

    r = wait(finished(send(thread, instruction("probe", 1, "selftest"))), "The follow-up did not finish")
    require(r.source == "agent" and not r.unsafe, "The follow-up is not recognized as recovery's own")
    require(r.probe_ok, "The tool check was not recognized")
    passed("Send a follow-up and check tools")

    r = wait(finished(send(thread, "/compact")), "Compacting did not finish")
    require(r.compacted and r.user_compact and not r.compact_failed and not r.unsafe, "Compacting was not confirmed")
    passed("Compact")

    rid = send(thread, "Use the command tool to run exactly: sleep 90. Then reply OK.")
    wait(lambda db: db.query("SELECT 1 FROM @turn_items WHERE run_id=? AND type='command_execution'", rid).fetchone(),
         "The command to stop never started")
    job = dict(thread=thread, rid=rid, marker=uuid4().hex)
    recovery.interrupt(job)
    r = wait(finished(rid, job["marker"]), "The turn did not stop", 30)
    require(not r.unsafe, "The stop was not recognized as recovery's own")
    passed("Stop a stuck turn")


def main(provider=None, model=None):
    thread = None
    try:
        version = recovery.server_version()
        if not provider:
            provider, model = latest_model()
        print(f"Testing T3 {version} with {provider}, {model}", flush=True)
        started = json.loads(recovery.run(
            [recovery.CLI, "thread", "start", PROJECT, "-", "--title", "T3 Recovery test", "--provider", provider,
             "--model", model, "--json", "--log-level", "none"], "Reply with only: OK", 30))
        thread = started["threadId"]
        steps(thread, started["runId"])
        require(recovery.server_version() == version, "T3 was updated during the test. Run it again")
        recovery.ROOT.mkdir(mode=0o700, parents=True, exist_ok=True)
        (recovery.ROOT / "tested.json").write_text(json.dumps(dict(version=version, when=int(time.time()))) + "\n")
        print(f"T3 {version} is approved for recovery.")
        return 0
    except StepFailed as error:
        print(f"! {error}.")
    except subprocess.CalledProcessError as error:
        lines = (error.stderr or "").strip().splitlines()
        print("!", lines[-1] if lines else "A T3 command failed.")
    except recovery.RPC_ERRORS as error:
        print(f"! Could not talk to T3 ({type(error).__name__}).")
    finally:
        if thread:
            try:
                recovery.run(["/usr/bin/node", recovery.INTERRUPT, "--archive"], thread, 20)
            except recovery.RPC_ERRORS:
                print("! Could not archive the chat named T3 Recovery test. Archive it in T3.")
    print("Nothing was approved. Recovery still will not send with this version.")
    return 1
