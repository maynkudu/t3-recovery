"""Read-only snapshots of T3's projection database."""
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import re
import shlex
import sqlite3

from policy import classify, explicit_tool_error, missing_task_body, report, retry_after

DATABASE = Path.home() / ".t3/userdata/statev2.sqlite"
ACTIVE = "('queued','preparing','starting','running','waiting')"


def stamp(value):
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def epoch(value):
    return datetime.fromisoformat(value).timestamp()


@contextmanager
def snapshot(path=DATABASE):
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2)
    db.row_factory = sqlite3.Row
    try:
        db.execute("PRAGMA query_only=ON")
        db.execute("BEGIN")
        yield Observer(db)
    finally:
        db.close()


@dataclass
class Result:
    rid: str
    thread: str
    ordinal: int
    end: float
    model: str
    status: str
    signature: str
    source: str
    provider: str
    driver: str
    kind: str = ""
    retry: float = 0
    compacted: bool = False
    compact_failed: bool = False
    user_compact: bool = False
    probe_ok: bool = False
    effects: bool = False
    unsafe: bool = False
    tool_claim: bool = False
    tool_loss: bool = False
    needs_t3: bool = False
    t3_ok: bool = False
    network_start: float = 0
    pressure: bool = False
    retry_until: float = 0
    tokens: tuple = (0, 0)
    signal: tuple = ()


def tool_failure(item):
    """T3 stores failed MCP responses as text blocks and native errors as strings."""
    value = item.get("error") or item.get("failure") or item.get("output")
    if isinstance(value, list):
        value = " ".join(str(block.get("text", "")) for block in value if isinstance(block, dict))
    if isinstance(value, dict):
        value = value.get("message") or value.get("code")
    return value if isinstance(value, str) else ""


def failure_signal(typ, status, item):
    """Read diagnostic fields only. User inputs and successful tool output are never instructions."""
    if typ == "assistant_message":
        text = item.get("text") or ""
        kind = report(text)
        if missing_task_body(text):
            return "task_delivery", False, False
        strong = explicit_tool_error(text)
    else:
        if typ == "error":
            failure = item.get("failure") or {}
            text = " ".join(str(field or "") for field in (
                failure.get("message"), failure.get("code"), item.get("message"), item.get("title")))
        elif typ == "system_notice":
            text = str(item.get("message") or "") + " " + str(item.get("title") or "")
        elif typ in ("dynamic_tool", "mcp_tool_call") and status == "failed":
            text = tool_failure(item)
        else:
            return "", False, False
        kind = classify(text)
        strong = True
    needs_t3 = bool(re.search(r"\b(?:t3\b|t3[_-]|thread (?:messaging|tools?))", text + " " + (item.get("toolName") or ""), re.I))
    return kind, strong, needs_t3


def setup_read(item):
    """Allow the user's required local instructions and BLANK searches before pwd."""
    if item.get("exitCode") != 0:
        return False
    try:
        parts = shlex.split(item["input"])
        if len(parts) == 3 and parts[1] in ("-lc", "-c") and Path(parts[0]).name in ("bash", "sh", "zsh"):
            parts = shlex.split(parts[2])
    except (KeyError, TypeError, ValueError, AttributeError):
        return False
    if any(re.search(r"[;&|<>$\x60\n]", v) for v in parts):
        return False
    if len(parts) == 3 and parts[0] == "blank" and parts[1] in ("registry-search", "search"):
        return True
    if not parts:
        return False
    if parts[0] in ("~/dotfiles/skills/bin/dotfiles-rules", str(Path.home() / "dotfiles/skills/bin/dotfiles-rules")):
        return len(parts) == 4 and parts[1] == "--agent" and parts[3] == "--text"
    return len(parts) == 2 and parts[0] == "cat" and parts[1] in (
        f"{base}/{path}/blank-direction/SKILL.md"
        for base in ("~", Path.home()) for path in (".agents/skills", "dotfiles/skills/skills")
    )


def pwd_ok(item, cwd):
    try:
        command = shlex.split(item["input"])
        if len(command) == 3 and command[1] in ("-lc", "-c") and Path(command[0]).name in ("bash", "sh", "zsh"):
            command = shlex.split(command[-1])
        return (
            command == ["pwd"]
            and item["exitCode"] == 0
            and Path(item["output"].strip()).is_absolute()
            and Path(item["output"].strip()).resolve() == Path(cwd).resolve()
        )
    except (KeyError, TypeError, ValueError, OSError, AttributeError):
        return False


class Observer:
    def __init__(self, db):
        self.db = db

    def query(self, sql, *args):
        return self.db.execute(sql.replace("@", "orchestration_v2_projection_"), args)

    def provider_instances(self):
        rows = self.query("""
            SELECT provider_instance_id FROM @provider_sessions
            WHERE provider_instance_id IS NOT NULL
            UNION
            SELECT provider_instance_id FROM @runs
            WHERE provider_instance_id IS NOT NULL
            ORDER BY provider_instance_id
        """).fetchall()
        return [row[0] for row in rows]

    def fresh(self, since):
        return self.query("""
            SELECT run_id,thread_id,provider_instance_id,completed_at FROM @runs
            WHERE provider_instance_id IS NOT NULL
              AND status IN ('failed','completed')
              AND completed_at>=?
            ORDER BY completed_at,ordinal
        """, stamp(since)).fetchall()

    def active(self, now, provider):
        live = self.query(f"""
            SELECT count(*) FROM @runs r JOIN @threads t USING(thread_id)
            WHERE r.provider_instance_id=? AND r.status IN {ACTIVE}
              AND r.status!='waiting' AND t.updated_at>=?
              AND t.deleted_at IS NULL AND t.archived_at IS NULL
        """, provider, stamp(now - 180)).fetchone()[0]
        children = self.query("""
            SELECT count(DISTINCT pt.provider_thread_id)
            FROM @provider_turns pt
            JOIN @provider_threads p USING(provider_thread_id)
            JOIN @threads t ON t.thread_id=pt.thread_id
            WHERE p.provider_instance_id=? AND pt.status='running'
              AND pt.run_attempt_id IS NULL
              AND coalesce(json_extract(pt.payload_json,'$.tokenUsage.updatedAt'), pt.started_at)>=?
              AND t.deleted_at IS NULL AND t.archived_at IS NULL
        """, provider, stamp(now - 180)).fetchone()[0]
        return live + children

    def ready(self, job, running=False):
        return bool(self.query("""
            SELECT 1 FROM @runs r
            JOIN @threads t USING(thread_id)
            JOIN @provider_threads p ON p.provider_thread_id=r.provider_thread_id
                AND p.thread_id=r.thread_id AND p.provider_instance_id=r.provider_instance_id
            JOIN @provider_sessions s ON s.provider_session_id=p.provider_session_id
                AND s.provider_instance_id=p.provider_instance_id AND s.driver=p.driver
            WHERE r.run_id=? AND r.provider_instance_id=? AND p.driver=?
                AND t.active_provider_thread_id=p.provider_thread_id
                AND s.status='ready' AND p.status=?
        """, job["rid"], job["provider"], job["driver"], "active" if running else "idle").fetchone())

    def pressure(self, now, provider):
        active = self.query(f"""
            SELECT run_id FROM @runs
            WHERE provider_instance_id=? AND status IN {ACTIVE}
        """, provider).fetchall()
        for row in active:
            for item in self.query("""
                SELECT payload_json,status,updated_at,ordinal FROM @turn_items
                WHERE run_id=? AND type='error' AND updated_at>=?
            """, row[0], stamp(now - 300)):
                data = json.loads(item[0] or "{}")
                failure = data.get("failure") or {}
                kind = classify((failure.get("message") or "") + " " + (failure.get("code") or ""))
                if kind in ("upstream", "throttled"):
                    retry = retry_after(failure.get("message") or "", data)
                    if item["status"] != "completed":
                        return True
                    if epoch(item["updated_at"]) + max(retry, 60 if kind == "upstream" else 300) > now:
                        return True
                    if not self.query("""
                        SELECT 1 FROM @turn_items WHERE run_id=? AND ordinal>?
                          AND type IN ('assistant_message','command_execution','dynamic_tool','mcp_tool_call')
                          AND status='completed' AND updated_at>=? LIMIT 1
                    """, row[0], item["ordinal"], item["updated_at"]).fetchone():
                        return True
        return False

    def latest(self, thread):
        row = self.query("SELECT run_id FROM @runs WHERE thread_id=? ORDER BY ordinal DESC LIMIT 1", thread).fetchone()
        return row and row[0]

    def recovering(self, tracked=()):
        # A queued turn or an old watcher can remove the ledger entry before T3 finishes.
        return any(row[0] not in tracked for row in self.query(f"""
            SELECT r.run_id FROM @runs r
            JOIN @messages m ON m.message_id=json_extract(r.payload_json,'$.userMessageId')
            WHERE r.status IN {ACTIVE}
              AND json_extract(m.payload_json,'$.createdBy')='agent'
              AND json_extract(m.payload_json,'$.creationSource')='mcp'
              AND json_extract(m.payload_json,'$.text') LIKE '[T3 Recovery %'
        """))

    def busy(self, thread, except_run=""):
        checks = [
            ("runs", "thread_id=? AND run_id!=? AND status IN " + ACTIVE, [thread, except_run]),
            ("runtime_requests", "thread_id=? AND resolved_at IS NULL AND status NOT IN ('resolved','cancelled')", [thread]),
            ("subagents", "(status NOT IN ('completed','failed','interrupted','cancelled') OR completion_delivery_state IN ('pending','queued')) AND thread_id=?", [thread]),
            ("turn_items", "thread_id=? AND type IN ('command_execution','dynamic_tool','subagent') AND status NOT IN ('completed','interrupted','failed','cancelled')", [thread]),
            ("turn_items", "thread_id=? AND type IN ('mcp_tool_call','file_change','compaction','web_search') AND status IN ('pending','running','waiting')", [thread]),
        ]
        return any(
            self.query("SELECT 1 FROM @" + table + " WHERE " + condition + " LIMIT 1", *args).fetchone()
            for table, condition, args in checks
        )

    def latest_signal(self, rid, stopped=False):
        # Ordinals describe conversation order. Never act on an older error after progress.
        rows = self.query("""
            SELECT type,status,ordinal,updated_at,
              CASE WHEN type IN ('assistant_message','system_notice','error')
                   OR (type IN ('dynamic_tool','mcp_tool_call') AND status='failed' AND length(payload_json)<65536)
                   THEN payload_json END
            FROM @turn_items WHERE run_id=? AND type NOT IN
              ('checkpoint','reasoning','todo_list','run_interrupt_request','run_interrupt_result')
            ORDER BY ordinal DESC LIMIT 32
        """, rid)
        for typ, status, ordinal, updated, detail in rows:
            if not detail or status in ("cancelled", "pending", "waiting") or (status == "interrupted" and not stopped):
                break
            item = json.loads(detail)
            if typ == "assistant_message" and not (item.get("text") or "").strip():
                continue
            kind, strong, needs_t3 = failure_signal(typ, status, item)
            if kind in ("context", "tools", "task_delivery"):
                return kind, ordinal, epoch(updated), strong, needs_t3
            break
        return ()

    def live_failures(self, since):
        for row in self.query("SELECT run_id FROM @runs WHERE status='running' AND provider_instance_id IS NOT NULL"):
            signal = self.latest_signal(row[0])
            if signal and signal[0] in ("context", "tools") and signal[2] >= since:
                yield row[0], signal

    def result(self, rid, *, running=False, marker=None):
        row = self.query("""
          SELECT r.*,t.payload_json AS thread_json,t.runtime_mode,t.interaction_mode,
            pt.driver,pt.provider_session_id,t.active_provider_thread_id,
            t.provider_instance_id AS current_provider,t.project_id,t.archived_at,t.deleted_at,
            p.workspace_root,p.archived_at AS project_archive,p.deleted_at AS project_deleted,
            json_extract(m.payload_json,'$.createdBy') AS author,
            json_extract(m.payload_json,'$.creationSource') AS origin,
            json_extract(m.payload_json,'$.text') AS prompt
          FROM @runs r JOIN @threads t USING(thread_id)
          LEFT JOIN @provider_threads pt ON pt.provider_thread_id=r.provider_thread_id
              AND pt.thread_id=r.thread_id AND pt.provider_instance_id=r.provider_instance_id
          LEFT JOIN projection_projects p USING(project_id)
          LEFT JOIN @messages m ON m.message_id=json_extract(r.payload_json,'$.userMessageId')
          WHERE r.run_id=?
        """, rid).fetchone()
        if not row or row["status"] not in ("completed","failed","running","interrupted"):
            return None
        if (row["status"] == "running") != running or (row["status"] == "interrupted") != bool(marker):
            return None
        signal = self.latest_signal(rid, stopped=bool(marker))
        if (running and not signal) or (not running and not row["completed_at"]):
            return None
        run = json.loads(row["payload_json"])
        thread = json.loads(row["thread_json"])
        provider = row["provider_instance_id"]
        selection = run.get("modelSelection") or {}
        cwd = thread.get("worktreePath") or row["workspace_root"]
        signature = hashlib.sha256(json.dumps([
            row["project_id"], cwd, thread.get("branch"), selection,
            row["runtime_mode"], row["interaction_mode"], row["driver"],
            row["provider_thread_id"], row["provider_session_id"],
        ], sort_keys=True).encode()).hexdigest()
        result = Result(
            rid, row["thread_id"], row["ordinal"], signal[2] if running else epoch(row["completed_at"]),
            selection.get("model"), row["status"], signature, row["author"] or "",
            provider, row["driver"], signal=signal,
        )
        prompt = (row["prompt"] or "").strip()
        result.user_compact = prompt == "/compact"
        result.unsafe = bool(
            not provider or not result.driver or not row["provider_session_id"]
            or row["active_provider_thread_id"] != row["provider_thread_id"]
            or (thread.get("createdBy"), thread.get("creationSource")) not in (
                ("user", "web"), ("user", "mobile"), ("agent", "mcp"))
            or not cwd or not result.model or not row["workspace_root"] or row["archived_at"] or row["deleted_at"]
            or row["project_archive"] or row["project_deleted"] or row["current_provider"] != provider
            or selection != thread.get("modelSelection") or selection.get("instanceId") != provider
            or (thread.get("lineage") or {}).get("relationshipToParent") or thread.get("snoozedUntil")
            or thread.get("settledAt") or thread.get("settledOverride") == "settled"
            or row["interaction_mode"] != "default" or run.get("delegatedTaskId") or run.get("outputSchema")
            or run.get("scheduledTaskId") or (run.get("userMessageId") or "").startswith("scheduled-task")
            or not prompt or (prompt.startswith("/") and not result.user_compact)
            or (result.source == "user" and row["origin"] not in ("web", "mobile"))
            or (result.source == "agent" and row["origin"] != "mcp")
            or (result.source == "user" and re.search(
                r"(?i)\b(?:do not|don['’]t|never) (?:retry|resume|continue|use (?:any )?tools)|\b(?:stop|pause|cancel)(?: now| here)?[.!]?$",
                prompt,
            ))
        )
        usage = self.query("""
            SELECT json_extract(payload_json,'$.tokenUsage')
            FROM @provider_turns WHERE run_attempt_id=?
            ORDER BY ordinal DESC LIMIT 1
        """, run.get("activeAttemptId")).fetchone()
        if usage and usage[0]:
            data = json.loads(usage[0])
            result.tokens = (data.get("usedTokens") or 0, data.get("maxTokens") or 0)
        events = self.query("""
          SELECT type,status,updated_at,
            CASE WHEN type IN ('error','system_notice','user_message','assistant_message','run_interrupt_request','run_interrupt_result')
                   OR (type='command_execution' AND length(payload_json)<8192)
                   OR (type IN ('dynamic_tool','mcp_tool_call') AND length(payload_json)<65536)
                 THEN payload_json END AS detail
          FROM @turn_items
          WHERE run_id=? AND type NOT IN ('checkpoint','reasoning','todo_list')
          ORDER BY ordinal
        """, rid)
        own_stop = False
        tool_count = shell_count = read_count = successful_tools = 0
        extra_user_items = []
        first_transient_start = 0
        first_transient_kind = ""
        for typ, status, updated, detail in events:
            item = json.loads(detail) if detail else {}
            if typ == "error":
                failure = item.get("failure") or {}
                message = str(failure.get("message") or "") + " " + str(failure.get("code") or "")
                kind, _, _ = failure_signal(typ, status, item)
                if kind in ("upstream", "throttled"):
                    when = min(result.end, epoch(updated))
                    result.pressure = True
                    delay = max(retry_after(message, item), 300 if kind == "throttled" else 60)
                    result.retry_until = max(result.retry_until, when + delay)
                if status == "failed":
                    if kind in ("task_delivery", "blocked", "network", "partial"):
                        result.unsafe = True
                    if result.kind in ("task_delivery", "blocked", "network", "partial"):
                        continue
                    if kind in ("tools", "context") and not signal and result.status != "failed":
                        continue
                    if kind == "unknown" and result.kind in ("upstream", "throttled", "runtime", "context", "tools"):
                        pass
                    else:
                        result.kind = kind
                    result.network_start = first_transient_start or epoch(item.get("startedAt") or updated)
                    result.retry = max(result.retry, retry_after(message, item))
                    result.compact_failed |= "remote compact" in message.lower()
                elif kind in ("upstream", "throttled", "runtime") and not first_transient_start:
                    first_transient_start = epoch(item.get("startedAt") or updated)
                    first_transient_kind = kind
            elif typ == "compaction":
                result.compacted |= status == "completed"
                result.compact_failed |= status == "failed"
            elif typ == "user_message":
                if item.get("messageId") != run.get("userMessageId"):
                    extra_user_items.append(item)
            elif typ == "system_notice" and re.search("MCP server .*failed to start", str(item.get("message")), re.I):
                result.unsafe = True
                result.kind = "tool_startup"
            elif typ in ("command_execution", "file_change", "dynamic_tool", "web_search", "mcp_tool_call", "subagent"):
                tool_count += 1
                result.effects = True
                if status == "completed":
                    successful_tools += 1
                if (typ == "command_execution" and status == "completed" and cwd
                        and prompt.startswith("[T3 Recovery ")):
                    if not shell_count and setup_read(item):
                        tool_count -= 1
                        continue
                    shell_count += 1
                    result.probe_ok = pwd_ok(item, cwd)
                if typ == "dynamic_tool" and status == "completed" and item.get("toolName") == "t3-code.t3_thread_read":
                    read_count += 1
                    try:
                        data = item["output"]
                        if isinstance(data, str):
                            data = json.loads(data)
                        result.t3_ok = data["thread"]["threadId"] == result.thread
                    except (KeyError, TypeError, ValueError):
                        result.t3_ok = False
                if status != "completed" and typ in ("file_change", "subagent", "dynamic_tool", "mcp_tool_call"):
                    if (status == "failed" and typ in ("dynamic_tool", "mcp_tool_call")
                            and (failure_signal(typ, status, item)[0] == "tools"
                                 or item.get("toolName") == "t3-code.t3_thread_read")):
                        continue
                    result.unsafe = True
            elif typ in ("run_interrupt_request", "run_interrupt_result"):
                if not marker or item.get("message") != "T3 Recovery " + marker:
                    result.unsafe = True
                elif typ == "run_interrupt_request" and status == "completed":
                    own_stop = True
            elif typ in ("secret_request", "user_input_request", "approval_request", "handoff"):
                result.unsafe = True
        result.unsafe |= bool(marker and not own_stop)
        if (running or marker) and any(
            item.get("inputIntent") == "queued_turn" or not item.get("updatedAt")
            or not signal or epoch(item["updatedAt"]) >= signal[2] for item in extra_user_items
        ):
            result.unsafe = True
        result.unsafe |= any(
            item.get("inputIntent") not in ("steer", "queued_turn")
            or item.get("creationSource") not in ("web", "mobile")
            or re.search(r"(?i)\b(?:stop|pause|cancel|do not|don't|never)\b", item.get("text") or "")
            for item in extra_user_items
        )
        result.probe_ok &= shell_count == 1 and read_count <= 1 and shell_count + read_count == tool_count
        result.tool_claim = bool(signal and signal[0] == "tools")
        result.tool_loss = result.tool_claim and (
            signal[3] or successful_tools > 0
            or bool(self.query("""
                SELECT 1 FROM @turn_items i
                JOIN @runs prior ON prior.run_id=i.run_id
                WHERE i.thread_id=? AND prior.provider_instance_id=?
                  AND i.type IN ('command_execution','dynamic_tool','mcp_tool_call')
                  AND i.status='completed' AND i.updated_at<? LIMIT 1
            """, result.thread, provider, stamp(result.end)).fetchone())
        )
        if result.status == "failed" and result.kind == "unknown" and first_transient_kind:
            result.kind = first_transient_kind
        if signal and not result.unsafe:
            result.kind = signal[0]
            result.needs_t3 = result.tool_claim and signal[4]
            result.unsafe = result.kind == "task_delivery" or (result.tool_claim and not result.tool_loss)
        if result.status == "failed" and not result.kind:
            result.kind = "unknown"
        return result
