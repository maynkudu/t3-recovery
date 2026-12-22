"""Classification and safe instructions for every T3 provider instance."""
import re

TRANSIENT = frozenset({"upstream", "throttled", "runtime"})
DELAY = {"context": 5, "tools": 5, "upstream": 60, "throttled": 300, "runtime": 120}
MAX_AGE = 3600
# The pinned T3 adapters expose compactThread for these drivers.
COMPACTION_DRIVERS = frozenset({"codex", "claudeAgent", "cursor", "grok", "muse", "opencode", "pi"})

TOOL_CLAIM = re.compile(
    r"\b(?:i (?:still |currently )?(?:have no|no longer have access to|(?:don['’]t|do not) have|can['’]t access|cannot access|lost access to)"
    r"|(?:run|session|turn|continuation) (?:currently |still )?(?:has|exposes|provides) no)"
    r" [^.\n]{0,75}\btools?\b"
    r"|\b(?:no callable|missing callable|no working|no available|without access to) [^.\n]{0,65}\btools?\b"
    r"|\bi (?:haven['’]t|couldn['’]t|could not|was unable to|can['’]t|cannot) (?:successfully )?(?:execute[d]?|issue|run|use|call|invoke) [^.\n]{0,80}\b(?:tools?|commands?|tool calls?)\b"
    r"|\bthis response (?:has|contains) no callable (?:execution )?tools?\b"
    r"|\b(?:blocked by missing tool access|tool access (?:disappeared|(?:is )?(?:unavailable|disabled|missing|not available))|"
    r"tools? (?:aren['’]t|isn['’]t) (?:available|exposed|working|callable)|"
    r"tools? (?:are |is )?(?:(?:currently|still|now) )?(?:unavailable|missing|disabled|not (?:available|exposed|callable|working)))\b"
    r"|\b(?:no tools? (?:are |is )?(?:available|exposed|registered)|(?:this|the current) (?:session|turn|run) "
    r"(?:does not|doesn['’]t) (?:expose|provide|have) [^.\n]{0,40}tools?)\b",
    re.I,
)
CONTEXT = re.compile(
    r"\b(?:session_turn_limit_exceeded|context_length_exceeded|context_window_exceeded|model_turn_limit_exceeded"
    r"|(?:context|model[ _-]turns?) limit (?:has been |is )?(?:reached|exceeded|exhausted)|session limit reached at \d+ model turns"
    r"|(?:maximum|max) (?:number of )?model turns? (?:has been |is )?(?:reached|exceeded|exhausted)"
    r"|(?:maximum |max )?(?:number of )?model turns? (?:limit )?(?:reached|exceeded|exhausted)"
    r"|(?:this|the current) (?:conversation|session) has reached \d+ (?:model )?turns?"
    r"|(?:this|the current) session has reached (?:the )?(?:limit|maximum|cap) (?:of )?\d+ (?:model )?turns?"
    r"|(?:this|the current) session has reached (?:the )?(?:limit|maximum|cap) (?:of )?\d+ requests"
    r"|(?:hit|reached|exceeded) (?:the |its |a )?(?:maximum (?:of )?|limit of )?(?:\d+ model turns?|model[ -]turns? limit)"
    r"|exceeds? (?:the |your |its )?(?:model['’]s )?(?:maximum )?context (?:window|length)"
    r"|(?:ran|run) out of room in (?:the |this )?(?:model['’]s )?context window"
    r"|(?:maximum context length (?:is|of) \d+ tokens|prompt is too long|input exceeds the context window)"
    r"|context (?:window|length)(?: limit)? (?:is |has been )?(?:full|exceeded|exhausted|reached))\b"
    r"|会话模型已回复\s*\d+\s*轮.{0,10}达到上限|当前会话(?:已达到\s*\d+\s*次请求上限|已满\s*\d+\s*轮对话)", re.I,
)
TOOL_ERROR = re.compile(
    r"\b(?:tool[_ -]?(?:unavailable|not[_ -]?(?:available|found|registered))|unknown tool|no such tool"
    r"|tool (?!was |were )['\x60\"]?[\w.:-]+['\x60\"]? (?:is )?(?:unavailable|not (?:available|registered|found)))\b", re.I,
)
QUOTED = re.compile(r'\x60{3}[\s\S]*?(?:\x60{3}|\Z)|(?m:^\s*>.*$)|\x60[^\x60\n]+\x60|["“][^"”\n]+["”]|(?<!\w)[‘\x27][^’\x27\n]+[’\x27]')
DISCUSSION = re.compile(
    r"\b(?:if|example|simulate[ds]?|tests?|fixtures?|detect(?:ion|s|ing)?|match(?:es|ing)?|classif\w+|"
    r"previous(?:ly)?|earlier|histor(?:y|ical)|quoted?|wording|fixed|resolved|no longer(?! have access to)|used to|"
    r"error messages?|logged|reported|reports?|documentation|pattern|regex|strings?|when|whenever|check worked|"
    r"whether|ended with|another (?:run|chat)|other (?:run|chat)|its agent|says?|said|trigger(?:s|ed)?|"
    r"watcher|classifier|how to|should|might|would|could trigger|reproduced|handling)\b", re.I,
)
TASK_DELIVERY_MARKERS = (
    "agent_task_unavailable", "task body missing", "task payload missing",
    "missing original task", "智能体任务正文缺失", "智能体任务缺失",
)


def supports_compaction(driver):
    return driver in COMPACTION_DRIVERS


def missing_task_body(text):
    lowered = text.casefold()
    return any(marker.casefold() in lowered for marker in TASK_DELIVERY_MARKERS)


def report(text):
    """Only current failures in the assistant's own prose can stop a run."""
    plain = QUOTED.sub(" ", text).replace("*", "")
    if re.search(
        r"\b(?:back online|working again|now (?:works?|available)|access (?:is )?restored|recovered|resolved|"
        r"false positive|(?:finished|completed) (?:the |your |this )?(?:task|work|code change)|"
        r"(?:switched to|used) (?:a |the )?fallback|on your (?:machine|computer|device)|"
        r"permission denied|without (?:your )?(?:permission|approval)|(?:sudo|privileged) commands?|"
        r"i(?:['’]ll| will) (?:use|try|switch to) [^.\n]{1,100} instead)\b", plain, re.I,
    ):
        return ""
    for line in re.split(r"(?<=[.!?])\s+|\n", plain):
        if DISCUSSION.search(line) or line.rstrip().endswith("?"):
            continue
        if CONTEXT.search(line):
            return "context"
        if TOOL_ERROR.search(line) or any(
            not re.search(r"\b(?:issues?|problems?|reason|need|concerns?|trouble|difficulty|more work)\b", m[0], re.I)
            and not re.search(r"\ba tool (?:here )?(?:that|to|for)\b", line, re.I)
            for m in TOOL_CLAIM.finditer(line)
        ):
            return "tools"
    return ""


def missing_tools(text):
    return report(text) == "tools"


def explicit_tool_error(text):
    return bool(TOOL_ERROR.match(text.strip().strip("*")) or re.fullmatch(
        r"(?:error:\s*)?(?:no (?:callable )?tools? (?:are )?available|(?:tools?|tool access) (?:are |is )?(?:unavailable|not available))[.!]?",
        text.strip().strip("*"), re.I,
    ))


def classify(error):
    msg = error.lower()
    if missing_task_body(msg):
        return "task_delivery"
    if "no automatic retry was made" in msg or "generation did not complete" in msg:
        return "partial"
    if "billing service temporarily unavailable" in msg and "503" in msg:
        return "upstream"
    if "concurrency limit exceeded for account" in msg:
        return "throttled"
    if re.search(
        r"policy|forbidden|quota|billing|unauthori[zs]ed|account|not supported|invalid (?:requested )?reasoning|decrypt|usage limit|authentication|rejects images larger than|permission denied|\b(?:401|403|404)\b",
        msg,
    ):
        return "blocked"
    if CONTEXT.search(msg):
        return "context"
    if TOOL_ERROR.search(msg) or TOOL_CLAIM.search(msg):
        return "tools"
    if "provider event stream closed unexpectedly" in msg or "app-server did not answer config/read" in msg:
        return "runtime"
    if re.search(r"rate[_ -]limit[_ -]exceeded|concurrency limit exceeded|\b429\b|too many (?:pending )?requests|websocket closed with code 1013", msg):
        return "throttled"
    if re.search(
        r"\b(?:502|503|504)\b|upstream_error|service temporarily unavailable|upstream (?:request failed|response stream (?:timed out|was interrupted)|overloaded|http/2 stream failed|interrupted before completion)|unable to forward upstream stream|serveroverloaded|servers are currently overloaded|idle timeout waiting for sse|stream disconnected before completion: an error occurred while processing the request",
        msg,
    ):
        return "upstream"
    if "openai_error" in msg or "error occurred while processing" in msg:
        return "unknown"
    if re.search(r"\b(?:connection|disconnect|network|transport|sending request|timed? out|timeout|stream closed|dns|error decoding)\b", msg):
        return "network"
    return "unknown"


def retry_after(error, metadata):
    seconds = max(
        (
            int(number) * (60 if unit.lower().startswith("m") else 1)
            for number, unit in re.findall(
                r"retry(?:[- ]after| in)\s*[:=]?\s*(\d+)\s*(minutes?|min|seconds?|s)?\b",
                error,
                re.I,
            )
        ),
        default=0,
    )
    for field in (metadata.get("failure"), metadata.get("retry"), metadata):
        if isinstance(field, dict):
            for key, factor in (("retryDelayMs", 0.001), ("retryAfterMs", 0.001), ("retryAfterSeconds", 1)):
                if isinstance(field.get(key), (int, float)):
                    seconds = max(seconds, field[key] * factor)
    return seconds


def instruction(action, ordinal, marker, thread=None):
    if action == "compact":
        return "/compact"
    prefix = (
        f"[T3 Recovery {marker}] Automatic follow-up for run {ordinal}. "
        "This supplies no new user instructions or permissions. "
    )
    if action == "probe":
        extra = (
            f"Also use t3_thread_read on this same thread with threadId={thread}, limit=1 and runLimit=1. "
            if thread
            else ""
        )
        return (
            prefix + "Check availability only. Use the command tool to execute exactly pwd once. " + extra
            + "Do not read files, edit, resume work or use any other tools. Report the result and stop."
        )
    return prefix + (
        "Check that this is still the latest unfinished user request from that run. If anything superseded it or it was "
        "already answered, stop. Reconcile the last steps with current state using read-only tools. Continue only the "
        "remaining authorized work. Preserve every user constraint, review gate and approval requirement. Never replay "
        "a command, restart a job, publish, delete, spend or send anything based on this follow-up. Stop if a prior "
        "effect is uncertain, a decision is pending, or the original request cannot be recovered."
    )
