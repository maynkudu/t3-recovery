"""Bounded, provider-isolated recovery state transitions."""
from hashlib import sha256

from policy import DELAY, MAX_AGE, TRANSIENT, instruction, supports_compaction


def initial(now):
    return dict(version=2, since=now, cursor=now, expanded_at=now, providers={},
                jobs={}, seen={}, events=[], sends=[])


def provider_ledger(state, provider):
    return state["providers"].setdefault(provider, dict(
        pressure=[], successes=[], hold_until=0, last_failure=0, last_success=0))


def migrate(state, now):
    if state["version"] == 2:
        return state
    if state["version"] != 1:
        raise ValueError("unknown state version")
    # Version 1 only observed this instance. Its reservations still count.
    provider = "codex_xhingchi"
    state.update(version=2, expanded_at=now, providers={})
    ledger = provider_ledger(state, provider)
    for key in ledger:
        ledger[key] = state.pop(key, ledger[key])
    ledger["since"] = state["since"]
    for job in state["jobs"].values():
        job.update(provider=provider, driver="codex")
    state["sends"] = [[when, provider, thread] for when, thread in state["sends"]]
    return state


def armed_since(state, provider):
    return state["providers"].get(provider, {}).get("since", state["expanded_at"])


def record(state, now, job, result):
    state.setdefault("events", []).append([int(now), job["key"], job["kind"], result])
    state["events"] = state["events"][-100:]


def finish(state, now, job, result):
    record(state, now, job, result)
    state["jobs"].pop(job["thread"], None)


def schedule(job, action, result, now):
    jitter = int(job["key"][:4], 16) % 31
    delay = DELAY.get(result.kind, 15) * (2 ** job["attempts"])
    job.update(
        action=action,
        rid=result.rid,
        phase="waiting",
        due=max(now + 5, result.end + max(delay, result.retry) + jitter),
    )
    if action == "compact" and result.kind in ("context", "tools"):
        job["due"] = max(now + 5, result.end + result.retry)
        job["first"] = now


def new_job(r):
    return dict(key=sha256(r.rid.encode()).hexdigest()[:12],
                thread=r.thread, rid=r.rid, provider=r.provider, driver=r.driver,
                ordinal=r.ordinal, model=r.model, signature=r.signature, first=r.end,
                kind=r.kind, attempts=0, compacts=0, retries=0, manual=r.user_compact,
                needs_t3=r.needs_t3)


def start_compact(state, job, r, now):
    if not supports_compaction(r.driver):
        return finish(state, now, job, "compaction unsupported by driver")
    job.update(kind=r.kind, needs_t3=r.needs_t3)
    schedule(job, "compact", r, now)
    record(state, now, job, "waiting for compact")


def ingest(state, r, now):
    if r.rid in state["seen"] or r.end < armed_since(state, r.provider) or r.end > now + 5:
        return
    state["seen"][r.rid] = r.end
    ledger = provider_ledger(state, r.provider)
    if r.retry_until:
        ledger["hold_until"] = max(ledger["hold_until"], r.retry_until)
    if r.kind in TRANSIENT:
        ledger["pressure"].append(r.end)
        recent = sum(t >= r.end - 120 for t in ledger["pressure"])
        pause = 300 if recent >= 2 or r.kind == "throttled" else 60
        if recent >= 4:
            pause = 900
        ledger["hold_until"] = max(ledger["hold_until"], r.end + max(pause, r.retry))
        ledger["last_failure"] = max(ledger["last_failure"], r.end)
    if r.status == "completed" and not r.kind and r.retry_until <= r.end:
        ledger["last_success"] = max(ledger["last_success"], r.end)
        ledger["successes"].append(r.end)
        ledger["successes"] = ledger["successes"][-32:]
    job = state["jobs"].get(r.thread)
    if job and job["rid"] == r.rid:
        if job["phase"] == "stopping":
            # T3 finished before the interrupt landed. Only a fresh failure can continue.
            if (r.unsafe or r.kind != job["kind"] or r.signature != job["signature"]
                    or r.provider != job["provider"] or r.driver != job["driver"]
                    or not r.signal or r.signal[:2] != (job["kind"], job["failure_ordinal"])):
                return finish(state, now, job, "turn finished before interrupt")
            return start_compact(state, job, r, now)
        if job["phase"] != "sent":
            return
        if (
            r.unsafe
            or r.signature != job["signature"]
            or r.source != "agent"
            or r.provider != job["provider"]
            or r.driver != job["driver"]
        ):
            return finish(state, now, job, "changed during recovery")
        action = job["action"]
        if action == "resume" and r.kind in ("context", "tools") and not job["compacts"]:
            return start_compact(state, job, r, now)
        if r.status == "completed":
            if action == "compact":
                if not r.compacted or r.compact_failed or r.effects or not r.user_compact or r.kind:
                    return finish(state, now, job, "compaction unverified")
                if job["manual"]:
                    return finish(state, now, job, "compacted")
                action = "probe" if job["kind"] == "tools" else "resume"
            elif action == "probe":
                if not r.probe_ok or r.kind or (job["needs_t3"] and not r.t3_ok):
                    return finish(state, now, job, "tools unavailable or unverified")
                record(state, now, job, "tools verified")
                action = "resume"
            else:
                return finish(state, now, job, "recovery stopped" if r.kind else "follow-up completed")
        elif r.kind in TRANSIENT and not r.effects and job["retries"] == 0:
            job["retries"] += 1
        else:
            return finish(state, now, job, "recovery stopped")
        if job["attempts"] >= 4:
            return finish(state, now, job, "attempt limit")
        if action == "compact" and not supports_compaction(r.driver):
            return finish(state, now, job, "compaction unsupported by driver")
        schedule(job, action, r, now)
        if r.status == "completed":
            job["first"] = now
            job["due"] = now + 5
            record(state, now, job, "waiting for " + action)
        return
    if job:
        finish(state, now, job, "superseded")
    if not r.kind or r.kind == "network" or r.source != "user" or now - r.end > MAX_AGE:
        return
    job = new_job(r)
    if r.kind == "task_delivery":
        return record(state, now, job, "held for complete task payload")
    if r.kind not in DELAY or r.unsafe or (r.kind == "tools" and not r.tool_loss):
        return record(state, now, job, "held for review")
    if r.user_compact and r.kind not in TRANSIENT:
        return record(state, now, job, "manual compaction blocked")
    if r.kind in ("context", "tools") or r.compact_failed or r.user_compact:
        if not supports_compaction(r.driver):
            return record(state, now, job, "compaction unsupported by driver")
        action = "compact"
    else:
        action = "resume"
    schedule(job, action, r, now)
    state["jobs"][r.thread] = job
    record(state, now, job, "waiting for " + action)


def capacity_hold(ledger, now, active, ready, external_pressure):
    if not ready:
        return "session offline"
    if external_pressure:
        return "stream retry in progress"
    if ledger["hold_until"] > now:
        return "provider cooldown"
    if active >= 12:
        return "provider busy"
    if active < 5:
        return ""
    latest_pressure = max(ledger["pressure"] + [ledger["last_failure"]])
    if now - latest_pressure < 300:
        return "waiting for five quiet minutes"
    if sum(t > latest_pressure and t >= now - 900 for t in ledger["successes"]) < 2:
        return "waiting for two successful runs"
    return ""


def capacity_allows(ledger, now, active, ready, external_pressure):
    return not capacity_hold(ledger, now, active, ready, external_pressure)


def dispatch_hold(state, job, now):
    sends = [s for s in state["sends"] if s[0] > now - 3600]
    if len(sends) >= 8:
        return "hourly send limit"
    if sum(t == job["thread"] for _, _, t in sends) >= 3:
        return "thread hourly send limit"
    if sends and sends[-1][0] + 60 > now:
        return "one minute between sends"
    provider = job["provider"]
    if any(j["provider"] == provider and j["phase"] == "sent" and j["action"] != "resume"
           for j in state["jobs"].values()):
        return "provider compaction or tool check in progress"
    ledger = state["providers"].get(provider)
    if (ledger and ledger["pressure"] and ledger["last_success"] <= ledger["last_failure"]
            and any(p == provider and when + 300 > now for when, p, _ in sends)):
        return "provider retry spacing"
    return ""


def choose(state, now, capacity):
    for job in list(state["jobs"].values()):
        if job["phase"] == "dispatching":
            finish(state, now, job, "delivery uncertain")
        elif job["phase"] == "waiting" and now - job["first"] > MAX_AGE:
            finish(state, now, job, "expired")
    state["sends"] = [s for s in state["sends"] if s[0] > now - 3600]
    for ledger in state["providers"].values():
        ledger["pressure"] = [t for t in ledger["pressure"] if t > now - 900]
        ledger["successes"] = [t for t in ledger["successes"] if t > now - 1800]
    state["seen"] = {k: v for k, v in state["seen"].items() if v > now - 7200}
    for job in sorted(state["jobs"].values(), key=lambda j: (not j["compacts"], j["due"])):
        if job["phase"] != "waiting" or job["due"] > now or dispatch_hold(state, job, now):
            continue
        ledger = provider_ledger(state, job["provider"])
        if capacity_allows(ledger, now, *capacity(job)):
            return job
    return None


def reserve(state, job, now):
    job["phase"] = "dispatching"
    job["attempts"] += 1
    job["compacts"] += int(job["action"] == "compact")
    state["sends"].append([now, job["provider"], job["thread"]])
    record(state, now, job, "dispatch " + job["action"])
    return instruction(job["action"], job["ordinal"], job["key"], job["thread"] if job["needs_t3"] else None)


def receipt(state, job, sent, now):
    if sent.get("delivery") == "answered":
        # A question opened in the moment between the last check and the send.
        finish(state, now, job, "sent as an answer to a question")
    elif (
        sent.get("delivery") != "started"
        or sent.get("threadId") != job["thread"]
        or sent.get("providerInstanceId") not in (None, job["provider"])
        or not sent.get("runId")
        or sent["runId"] == job["rid"]
    ):
        finish(state, now, job, "delivery uncertain")
    else:
        job.update(phase="sent", rid=sent["runId"])
        record(state, now, job, "sent " + job["action"])
