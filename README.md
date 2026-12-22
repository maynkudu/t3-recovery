# T3 Recovery

This user service watches recent outcomes and active error messages from all
provider instances on the local T3 Code installation. It reads the T3 database
in read-only mode. It sends only to the original top-level chat through the
installed T3 CLI. It never snoozes or settles a chat.
The service checks the provider instance, driver, exact session, provider thread,
model and options, workspace and runtime mode before sending. A switch cancels
pending recovery. A new provider joins on its first new outcome.

- A model turn or context limit can trigger /compact on a supported driver.
  Continuing work requires a completed compaction event. A manual /compact ends
  after compaction.
- A clear tool error can trigger recovery. Less specific reports also need
  evidence of prior tool access. For a live run, the watcher checks the same error over multiple scans,
  interrupts only that run with a unique marker, and verifies the interruption
  before compacting. It verifies pwd and, when needed, t3_thread_read after the
  compact, then continues the original unfinished task once.
- Quoted examples, successful tool output, resolved warnings, later progress,
  user stops, pending requests, and untracked recovery work block continuation.
  If one chat cannot be checked, the watcher defers it and can continue with
  another ready chat.
- A transient failure waits for the provider to recover. Each instance has
  its own cooldown and count of active parent runs and native child turns.
  An isolated upstream failure waits 60 to 90 seconds before the next scan.
  Burst and throttle holds take priority. A resolved warning starts its hold
  at the warning time. A running turn needs later progress to clear it early.
  Five or more active turns require two clean completions and five quiet minutes.
  Twelve active turns on that instance block recovery.
- The service holds unavailable task bodies, offline failures, unresolved
  approvals, cancelled work and ambiguous deliveries. It never replays a command.

A provider runs at most one automatic compaction or tool check at a time. A
tracked continuation can run while other chats recover. Sends are at least a
minute apart, limited to eight per hour and three per thread per hour.
The service records a reservation before delivery. A read timeout defers the
check. A send timeout stops that recovery. The CLI cannot check and send
atomically, so a user message can still arrive during delivery. A queued or
ambiguous receipt never triggers another automatic attempt.
Waiting jobs expire after an hour. Live automatic follow-ups remain tracked
until they finish. An untracked automatic follow-up blocks new sends.

The private ledger at ~/.local/state/t3-recovery/state.json stores identifiers,
timing and outcome metadata. It does not store prompts or tool output. Migration
preserves the original instance's history and reservations. Other instances
start at migration time.

Recovery only sends with a T3 version that passed `t3-recovery test`. The test
opens a throwaway chat, sends a follow-up, compacts it, stops a running command
and archives the chat. Run it again after each T3 update, or press `t` on the
screen. Until then recovery watches without sending. After an update that needs
a T3 restart, recovery waits for the restart. If a question opens in the instant
between the last check and a send, T3 takes the message as its answer. Recovery
then ends that attempt and notifies you.

    t3-recovery
    t3-recovery status
    t3-recovery replay
    t3-recovery test
    node interrupt.mjs --check
    python3 -B -m unittest -q
    systemctl --user enable --now ~/Code/Projects/t3-recovery/t3-recovery.service
    systemctl --user disable --now t3-recovery.service

Run `t3-recovery` alone for the live screen. It shows the service, chats in recovery,
providers and recent results, and refreshes every two seconds. `o` turns the service on
or off, and `l` opens its log. screen.py needs python-rich. The service does not.

## Jarvis upload compression

The Jarvis Codex profile connects to the user socket at 127.0.0.1:17657.
Systemd starts transport.mjs on demand. It forwards only model listing,
Responses and compaction to jarvisai.to over HTTPS. It never retries a POST.
It compresses JSON Responses bodies of at least 1 KiB with Zstandard level 3
when smaller, subject to a shared 64 MiB input budget. Other bodies pass
through unchanged. A 415 disables compression until the service restarts.

Daily UTC totals in ~/.local/state/t3-recovery/transport count request
body sizes, including tests and retries. They exclude headers and TLS.
Interrupted sends can transfer fewer bytes. Status shows today's totals.

    /usr/bin/node --test transport.test.mjs
    systemctl --user status t3-jarvis.socket t3-jarvis.service

To revert, restore the Jarvis profile base_url to https://jarvisai.to/v1
first. Let existing clients finish and reload the direct profile before
disabling t3-jarvis.socket and stopping t3-jarvis.service. Other providers
continue to use their own endpoints.

Status shows observed instances, including stopped sessions, and checks one
live thread. Replay classifies past failures without sending messages.
