"""Run recovery against disposable T3 projections and an in-memory CLI."""
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase
from unittest.mock import patch
import json
import sqlite3
import time

import engine
import observe
import recovery
from policy import classify, missing_tools

PROVIDER = "codex_xhingchi"

NOW = int(time.time())
SELECTION = {"instanceId": PROVIDER, "model": "astra", "options": [{"id": "effort", "value": "high"}]}


class Scenario(TestCase):
    def setUp(self):
        tmp = TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.path = root / "fixture.sqlite"
        self.db = sqlite3.connect(self.path)
        self.addCleanup(self.db.close)
        self.now = NOW
        self.log = []
        self.stops = []
        self.state = engine.initial(NOW)
        for attr, value in dict(
            ROOT=root, STATE=root / "ledger.json", snapshot=lambda: observe.snapshot(self.path),
            show=self.show, send=self.send, interrupt=lambda j: self.stops.append(dict(j)),
            online=lambda: True, compatible=lambda: True,
            disconnected=lambda start, end: False
        ).items():
            self.enterContext(patch.object(recovery, attr, value))
        self.enterContext(patch.object(time, "time", lambda: self.now))
        self.db.executescript("""
          CREATE TABLE projection_projects(project_id,workspace_root,archived_at,deleted_at);
          INSERT INTO projection_projects VALUES('p','/tmp',null,null);
          CREATE TABLE @threads(thread_id,project_id,provider_instance_id,runtime_mode,interaction_mode,
            archived_at,deleted_at,updated_at,payload_json,active_provider_thread_id);
          CREATE TABLE @runs(run_id,thread_id,provider_instance_id,ordinal,status,completed_at,payload_json,provider_thread_id);
          CREATE TABLE @messages(message_id,payload_json);
          CREATE TABLE @turn_items(thread_id,run_id,type,status,ordinal,updated_at,payload_json);
          CREATE TABLE @provider_turns(provider_thread_id,thread_id,run_attempt_id,ordinal,status,started_at,payload_json);
          CREATE TABLE @provider_threads(provider_thread_id,thread_id,owner_node_id,provider_instance_id,status,driver,provider_session_id);
          CREATE TABLE @runtime_requests(thread_id,resolved_at,status);
          CREATE TABLE @subagents(thread_id,status,completion_delivery_state);
          CREATE TABLE @provider_sessions(provider_instance_id,status,updated_at,driver,provider_session_id);
        """.replace("@", "orchestration_v2_projection_"))
        self.thread("a")

    def sql(self, sql, *args):
        return self.db.execute(sql.replace("@", "orchestration_v2_projection_"), args)

    def thread(self, thread, provider=PROVIDER, driver="codex"):
        selection = dict(SELECTION, instanceId=provider)
        self.sql("INSERT INTO @threads VALUES(?,'p',?,'full-access','default',null,null,?,?,?)",
                 thread, provider, observe.stamp(self.now), json.dumps({
                     "modelSelection": selection, "createdBy": "user", "creationSource": "web"}), thread)
        self.sql("INSERT INTO @provider_sessions VALUES(?,'ready',0,?,?)", provider, driver, thread)
        self.sql("INSERT INTO @provider_threads VALUES(?,?,'node',?,'idle',?,?)",
                 thread, thread, provider, driver, thread)

    def event(self, rid, typ, status="completed", **data):
        self.sql("INSERT INTO @turn_items VALUES(?,?,?,?,?,?,?)", rid[0], rid, typ, status,
                 self.db.total_changes, observe.stamp(self.now), json.dumps(data))

    def outcome(self, rid, error="", prompt="finish the task", author="user", provider=PROVIDER):
        self.sql("INSERT INTO @runs VALUES(?,?,?,?,?,?,?,?)", rid, rid[0], provider, int(rid[1:]),
                 "failed" if error else "completed", observe.stamp(self.now),
                 json.dumps({"modelSelection": dict(SELECTION, instanceId=provider), "userMessageId": rid}), rid[0])
        self.sql("INSERT INTO @messages VALUES(?,?)", rid, json.dumps({
            "createdBy": author, "creationSource": "web" if author == "user" else "mcp", "text": prompt}))
        self.event(rid, "user_message", messageId=rid)
        if error:
            self.event(rid, "error", "failed", failure={"message": error})

    def advance(self, seconds=0):
        self.now += seconds
        self.db.commit()
        recovery.tick(self.state, self.now)
        recovery.save(self.state)
        self.state = json.loads(recovery.STATE.read_text())

    def show(self, thread):
        with recovery.snapshot() as db:
            rid = db.latest(thread)
            status, provider = db.query("SELECT status,provider_instance_id FROM @runs WHERE run_id=?", rid).fetchone()
        return dict(threadId=thread, latestRunId=rid, status=status, providerInstanceId=provider, model="astra",
                    interactionMode="default", activeRunId=rid if status=="running" else None, pendingRequestCount=0, archived=False,
                    settled=False, snoozed=False, relationshipToParent=None)

    def send(self, thread, text):
        with recovery.snapshot() as db:
            rid = thread + str(int(db.latest(thread)[1:]) + 1)
        self.log.append((rid, text))
        return dict(threadId=thread, runId=rid, delivery="started")

    def test_compaction_then_one_continuation_after_restart(self):
        self.outcome("a1", "session_turn_limit_exceeded")
        self.event("a1", "file_change")
        self.advance()
        self.advance(80)
        self.assertEqual(self.log, [("a2", "/compact")])
        self.outcome("a2", prompt="/compact", author="agent")
        self.event("a2", "compaction")
        self.advance(15)
        self.advance(85)
        self.assertIn("remaining authorized work", self.log[-1][1])
        self.outcome("a3", prompt=self.log[-1][1], author="agent")
        self.advance(15)
        self.advance(120)
        self.assertEqual(len(self.log), 2)
        self.assertFalse(self.state["jobs"])

    def test_fake_compaction_does_not_resume(self):
        self.outcome("a1", "session_turn_limit_exceeded")
        self.advance()
        self.advance(80)
        self.outcome("a2", prompt="/compact", author="agent")
        self.advance(15)
        self.advance(200)
        self.assertEqual(len(self.log), 1)

    def running(self, rid="a1", author="user", prompt="finish the task"):
        self.outcome(rid, author=author, prompt=prompt)
        self.sql("UPDATE @runs SET status='running',completed_at=null WHERE run_id=?", rid)
        self.sql("UPDATE @provider_threads SET status='active' WHERE thread_id=?", rid[0])

    def stopped(self, rid="a1", reason=None):
        self.event(rid, "run_interrupt_request", message=reason or "T3 Recovery " + self.stops[0]["marker"])
        self.sql("UPDATE @runs SET status='interrupted',completed_at=? WHERE run_id=?", observe.stamp(self.now), rid)
        self.sql("UPDATE @provider_threads SET status='idle' WHERE thread_id=?", rid[0])
        self.advance(5)
        self.advance(10)

    def test_live_tool_interruption_through_verified_resume(self):
        self.running()
        self.event("a1", "assistant_message", phase="commentary", text="Tool unavailable")
        self.event("a1", "assistant_message", text=" ")
        self.advance()
        self.advance(5)
        self.assertFalse(self.stops)
        self.advance(5)
        self.advance(10)
        self.assertEqual([j["rid"] for j in self.stops], ["a1"])
        self.assertFalse(self.log)
        self.stopped()
        self.assertEqual(self.log, [("a2", "/compact")])
        self.outcome("a2", prompt="/compact", author="agent")
        self.event("a2", "compaction")
        self.advance(5)
        self.advance(80)
        self.assertIn("pwd", self.log[-1][1])
        self.outcome("a3", prompt=self.log[-1][1], author="agent")
        self.event("a3", "command_execution", input="pwd", output="/tmp", exitCode=0)
        self.advance(5)
        self.advance(100)
        self.assertEqual(len(self.log), 3)
        self.assertIn("follow-up for run 1.", self.log[-1][1])
        self.assertNotIn("Tool unavailable", recovery.STATE.read_text())

    def test_live_context_then_resume_and_stop_at_repeat(self):
        self.running()
        self.event("a1", "error", "running", failure={"message":"This conversation has reached 105 model turns."})
        self.advance()
        self.advance(10)
        self.stopped()
        self.assertEqual(self.log, [("a2", "/compact")])
        self.outcome("a2", prompt="/compact", author="agent")
        self.event("a2", "compaction")
        self.advance(2)
        self.advance(85)
        self.assertIn("follow-up for run 1.", self.log[-1][1])
        self.outcome("a3", "session_turn_limit_exceeded", self.log[-1][1], "agent")
        self.advance(10)
        self.advance(300)
        self.assertFalse(self.state["jobs"])
        self.assertEqual(len(self.log), 2)

    def test_uncertain_interrupt_waits_for_proof_and_never_repeats(self):
        self.running()
        self.event("a1", "system_notice", message="Model turn limit exceeded")
        self.advance()
        with patch.object(recovery, "interrupt", side_effect=TimeoutError) as request:
            self.advance(12)
            self.advance(15)
            self.advance(120)
            self.advance(15)
            request.assert_called_once()
        self.assertFalse(self.log)
        self.assertFalse(self.stops)
        self.assertFalse(self.state["jobs"])

    def test_manual_stop_wins(self):
        self.running()
        self.event("a1", "error", "running", failure={"code":"session_turn_limit_exceeded"})
        self.advance()
        self.advance(10)
        self.assertEqual(len(self.stops), 1)
        self.stopped(reason="Stopped by user")
        self.advance(300)
        self.assertFalse(self.log)

    def test_live_race_and_recovered_error(self):
        self.running()
        self.event("a1", "system_notice", message="Tool unavailable")
        self.advance()
        self.event("a1", "command_execution", output="Tool unavailable")
        self.advance(15)
        self.event("a1", "assistant_message", text="Tool unavailable")
        self.advance(5)
        def progress(thread):
            before = self.show(thread)
            self.event("a1", "assistant_message", text="Access restored.")
            self.db.commit()
            return before
        with patch.object(recovery, "show", side_effect=progress):
            self.advance(15)
        self.assertFalse(self.stops)

    def test_live_holds(self):
        for thread, event in zip("abcde", ["approval_request", "command_execution", "subagent", "user_message", "compaction"]):
            if thread != "a":
                self.thread(thread)
            rid = thread + "1"
            self.running(rid)
            self.event(rid, event, "running", text="Stop now")
            self.event(rid, "assistant_message", text="Tool unavailable")
        self.advance()
        self.advance(20)
        self.assertFalse(self.stops)

    def test_completed_diagnostics_and_structured_tool_error(self):
        self.outcome("a1")
        self.event("a1", "dynamic_tool", "failed", toolName="t3-code.t3_thread_read",
                   output=[{"type":"text","text":"Tool unavailable"}])
        self.advance()
        self.advance(10)
        self.assertEqual(self.log, [("a2", "/compact")])
        self.assertTrue(self.state["jobs"]["a"]["needs_t3"])

    def test_discussion_and_success_do_not_trigger(self):
        for text in ('I found "Tool unavailable".', '> Tool unavailable', 'Testing \x60Tool unavailable\x60.',
                     'If tools are unavailable, check the server.', 'I fixed the tool unavailable check.',
                     'This conversation has reached 100 model turns. Access restored.',
                     'The previous run reached 105 model turns.', 'This checks whether tools are unavailable.'):
            self.assertFalse(observe.report(text), text)
        self.outcome("a1", prompt="Tool unavailable")
        self.event("a1", "assistant_message", phase="commentary", text="Tool unavailable")
        self.event("a1", "command_execution", output="Tools are unavailable")
        self.advance()
        self.advance(300)
        self.assertFalse(self.log)

    def test_common_live_diagnostics_are_detected(self):
        for text in ("Tool access unavailable", "Tools aren't available",
                     "No tools are available", "I no longer have access to any tools."):
            self.assertEqual(observe.report(text), "tools", text)
        for text in ("I cannot use sudo commands.", "Tool unavailable. I'll use a local script instead."):
            self.assertFalse(observe.report(text), text)

    def test_recovered_tool_report_does_not_trigger(self):
        self.running()
        self.event("a1", "assistant_message",
                   text="Tool unavailable. I'll use a local script instead.")
        self.event("a1", "command_execution", input="pwd", output="/tmp", exitCode=0)
        self.advance()
        self.advance(20)
        self.assertFalse(self.stops)

    def test_live_finish_before_stop_compacts_only_matching_failure(self):
        self.running()
        self.event("a1", "assistant_message", text="Tool unavailable")
        self.advance()
        self.advance(10)
        self.sql("UPDATE @runs SET status='completed',completed_at=? WHERE run_id='a1'",
                 observe.stamp(self.now))
        self.sql("UPDATE @provider_threads SET status='idle' WHERE thread_id='a'")
        self.advance()
        self.advance(5)
        self.assertEqual(self.log, [("a2", "/compact")])

    def test_resolved_failure_before_stop_does_not_compact(self):
        self.running()
        self.event("a1", "error", "failed", failure={"code": "session_turn_limit_exceeded"})
        self.advance()
        self.advance(10)
        self.event("a1", "assistant_message", text="The task is complete and the limit cleared.")
        self.sql("UPDATE @runs SET status='failed',completed_at=? WHERE run_id='a1'", observe.stamp(self.now))
        self.sql("UPDATE @provider_threads SET status='idle' WHERE thread_id='a'")
        self.advance()
        self.assertFalse(self.log)

    def test_progress_during_interrupt_prevents_continuation(self):
        self.running()
        self.event("a1", "error", "failed", failure={"code": "session_turn_limit_exceeded"})
        self.advance()
        self.advance(10)
        self.event("a1", "command_execution", input="pwd", output="/tmp", exitCode=0)
        self.stopped()
        self.assertFalse(self.log)
        self.assertFalse(self.state["jobs"])

    def test_inaccessible_chat_does_not_starve_other_live_chat(self):
        self.thread("b")
        for rid in ("a1", "b1"):
            self.running(rid)
            self.event(rid, "assistant_message", text="Tool unavailable")
        self.advance()
        with patch.object(recovery, "show", side_effect=lambda thread: dict(self.show(thread), snoozed=thread=="a")):
            self.advance(10)
            self.advance(5)
        self.assertEqual([job["rid"] for job in self.stops], ["b1"])

    def test_delayed_correction_cancels_pending_compaction(self):
        self.outcome("a1")
        self.event("a1", "assistant_message", text="Tools are unavailable")
        self.advance()
        self.assertIn("a", self.state["jobs"])
        self.event("a1", "assistant_message", text="Access restored.")
        self.advance(10)
        self.assertFalse(self.log)
        self.assertFalse(self.state["jobs"])

    def test_failed_manual_compact_never_resumes_unasked(self):
        self.outcome("a1", "Error running remote compact task: upstream_error", "/compact")
        self.advance()
        self.advance(160)
        self.outcome("a2", prompt="/compact", author="agent")
        self.event("a2", "compaction")
        self.advance(30)
        self.advance(400)
        self.assertEqual(self.log, [("a2", "/compact")])

    def probe(self, directory, read_thread):
        self.now -= 10
        self.outcome("a1")
        self.event("a1", "command_execution")
        self.now += 10
        self.outcome("a2")
        self.event("a2", "assistant_message", text="I haven't successfully executed a filesystem or T3 tool call in this turn.")
        self.advance()
        self.advance(90)
        self.assertEqual(self.log, [("a3", "/compact")])
        self.outcome("a3", prompt="/compact", author="agent")
        self.event("a3", "compaction")
        self.advance(15)
        self.advance(80)
        self.assertIn("t3_thread_read", self.log[-1][1])
        self.outcome("a4", prompt=self.log[-1][1], author="agent")
        self.event("a4", "command_execution", input="~/dotfiles/skills/bin/dotfiles-rules --agent codex --text", exitCode=0)
        self.event("a4", "command_execution", input="/usr/bin/bash -lc pwd", output=directory + "\n", exitCode=0)
        self.event("a4", "dynamic_tool", toolName="t3-code.t3_thread_read",
                   output={"thread": {"threadId": read_thread}})
        self.advance(30)
        self.advance(90)

    def test_tools_verified_by_observed_results(self):
        self.probe("/tmp", "a")
        self.assertEqual(len(self.log), 3)
        self.assertIn("follow-up for run 2.", self.log[-1][1])

    def test_wrong_cwd_stops(self):
        self.probe("/var", "a")
        self.assertEqual(len(self.log), 2)

    def test_wrong_t3_thread_stops(self):
        self.probe("/tmp", "b")
        self.assertEqual(len(self.log), 2)

    def test_shared_backoff_and_one_probe(self):
        self.thread("b")
        self.outcome("a1", "503 service unavailable")
        self.outcome("b1", "upstream_error")
        self.advance()
        self.advance(260)
        self.assertFalse(self.log)
        self.advance(61)
        self.assertEqual(len(self.log), 1)
        self.assertIsNone(engine.choose(self.state, self.now + 120, lambda job: (0, True, False)))

    def test_crash_after_reservation_never_resends(self):
        self.outcome("a1", "upstream_error")
        self.advance()
        with patch.object(recovery, "send", side_effect=KeyboardInterrupt):
            with self.assertRaises(KeyboardInterrupt):
                self.advance(160)
        self.state = json.loads(recovery.STATE.read_text())
        self.advance(500)
        self.assertFalse(self.log)
        self.assertFalse(self.state["jobs"])

    def test_cli_race(self):
        self.outcome("a1", "upstream_error")
        self.advance()

        def race(thread):
            before = self.show(thread)
            self.outcome("a2", prompt="stop")
            self.db.commit()
            return before

        with patch.object(recovery, "show", side_effect=race):
            self.advance(180)
        self.assertFalse(self.log)

    def test_pending_request(self):
        self.outcome("a1", "upstream_error")
        self.sql("INSERT INTO @runtime_requests VALUES('a',null,'pending')")
        self.advance()
        self.advance(200)
        self.assertFalse(self.log)

    def test_boundaries(self):
        self.now -= 20
        self.outcome("a1", "upstream_error")
        self.now += 20
        self.outcome("a2", "upstream_error", provider="codex_xingchi_astra")
        self.advance()
        self.advance(200)
        self.assertFalse(self.log)
        self.outcome("a3", "upstream_error")
        with patch.object(recovery, "disconnected", return_value=True):
            self.advance()
        self.advance(400)
        self.assertFalse(self.log)
        self.assertFalse(self.state["providers"][PROVIDER]["pressure"])

    def test_resolved_warning_and_unsupported_inputs(self):
        self.outcome("a1")
        self.event("a1", "error", failure={"message": "upstream_error"})
        self.advance()
        self.advance(400)
        self.assertFalse(self.log)
        for message in ("quota exceeded", "upstream access forbidden", "request blocked by policy",
                        "stream disconnected before completion", "Connection failed: error sending request",
                        "Generation did not complete: the upstream response was interrupted"):
            self.assertNotIn(classify(message), engine.DELAY)
        self.assertFalse(missing_tools("The audit counted responses claiming missing tools."))
        self.assertFalse(missing_tools("I have no issues with the tools."))
        self.assertFalse(missing_tools("I don’t have a reason to use tools."))
        self.assertTrue(missing_tools("I can't execute additional workspace commands in this response. Those improvements remain unapplied."))

    def test_native_children_are_counted(self):
        self.sql("INSERT INTO @provider_threads VALUES('child','a','node',?,'active','codex','a')", PROVIDER)
        self.sql("INSERT INTO @provider_turns VALUES('child','a',null,1,'running',?,?)",
                 observe.stamp(self.now), json.dumps({"tokenUsage": {"updatedAt": observe.stamp(self.now)}}))
        self.db.commit()
        with observe.snapshot(self.path) as db:
            self.assertEqual(db.active(self.now, PROVIDER), 1)

    def test_busy_load_needs_quiet_successes(self):
        state = engine.provider_ledger(engine.initial(self.now), PROVIDER)
        state["last_failure"] = self.now - 600
        state["successes"] = [self.now - 500, self.now - 400]
        self.assertTrue(engine.capacity_allows(state, self.now, 5, True, False))
        state["pressure"] = [self.now - 30]
        self.assertFalse(engine.capacity_allows(state, self.now, 5, True, False))

    def test_retry_budget(self):
        self.outcome("a1", "upstream_error, retry after 8 minutes")
        self.advance()
        self.advance(350)
        self.assertFalse(self.log)
        self.advance(160)
        for n in (2, 3):
            self.outcome(f"a{n}", "upstream_error", self.log[-1][1], author="agent")
            self.advance(30)
            self.advance(500)
        self.assertEqual(len(self.log), 2)
        self.assertFalse(self.state["jobs"])

    def test_provider_error_spellings_wait_for_retry(self):
        for message, kind in (
            ("Service temporarily unavailable", "upstream"),
            ("rate_limit_exceeded: your requests have exceeded token rate limit", "throttled"),
            ("Stream disconnected before completion: Too many pending requests", "throttled"),
        ):
            self.assertEqual(classify(message), kind)
        for message in ("413 Payload Too Large", "403 Service temporarily unavailable",
                        "Billing service temporarily unavailable"):
            self.assertNotIn(classify(message), engine.DELAY)
        for message in (
            "This conversation has reached 20 turns. Please start a new session to continue.",
            "This session has reached the limit of 100 requests. Please start a new session to continue.",
            "当前会话已满 20 轮对话，请新开一个会话继续。",
            "当前会话已达到 100 次请求上限，请新开一个会话继续。",
        ):
            self.assertEqual(classify(message), "context", message)

    def test_pressure_isolated_while_other_provider_continues(self):
        self.thread("z", "new-instance", "opencode")
        self.outcome("a1", "429 retry after 15 minutes")
        self.outcome("z1", "upstream_error", provider="new-instance")
        self.advance()
        self.advance(160)
        self.assertEqual([rid for rid, _ in self.log], ["z2"])
        self.outcome("z2", author="agent", provider="new-instance")
        self.sql("UPDATE @runs SET status='running',completed_at=null WHERE run_id='z2'")
        self.advance(950)
        self.assertEqual([rid for rid, _ in self.log], ["z2", "a2"])

    def test_exact_session_and_late_switch(self):
        self.thread("b")
        self.sql("UPDATE @provider_sessions SET status='stopped' WHERE provider_session_id='a'")
        self.outcome("a1", "upstream_error")
        self.advance()
        self.advance(180)
        self.assertFalse(self.log)
        self.sql("UPDATE @provider_sessions SET status='ready' WHERE provider_session_id='a'")
        self.sql("UPDATE @provider_threads SET provider_session_id='b' WHERE thread_id='a'")
        self.advance(60)
        self.assertFalse(self.log)
        self.assertFalse(self.state["jobs"])

    def test_late_change_of_provider(self):
        self.outcome("a1", "upstream_error")
        self.advance()
        self.sql("UPDATE @threads SET provider_instance_id='other'")
        self.advance(160)
        self.assertFalse(self.log)
        self.assertFalse(self.state["jobs"])

    def test_unsupported_compaction_including_after_recovery(self):
        self.thread("b", "custom", "antigravity")
        self.outcome("b1", "session_turn_limit_exceeded", provider="custom")
        self.advance()
        self.advance(200)
        self.assertFalse(self.log)
        self.outcome("b2", "upstream_error", provider="custom")
        self.advance()
        self.advance(180)
        self.assertEqual(len(self.log), 1)
        self.outcome("b3", "session_turn_limit_exceeded", author="agent", provider="custom")
        self.advance()
        self.advance(420)
        self.assertEqual(len(self.log), 1)
        self.assertFalse(self.state["jobs"])

    def test_legacy_reservation_survives_and_old_chats_stay_idle(self):
        self.thread("b", "custom", "pi")
        self.now -= 40
        self.outcome("b1", "upstream_error", provider="custom")
        self.now += 40
        old = dict(version=1, since=self.now-500, cursor=self.now-60, jobs={}, seen={}, events=[],
                   sends=[[self.now-150, "a"]], pressure=[], successes=[], hold_until=self.now+200)
        self.state = engine.migrate(old, self.now)
        self.advance()
        self.assertFalse(self.state["jobs"])
        self.assertEqual(self.state["sends"], [[self.now-150, PROVIDER, "a"]])
        self.assertEqual(self.state["providers"][PROVIDER]["hold_until"], self.now+200)
        self.now += 5
        self.outcome("b2", "upstream_error", provider="custom")
        self.advance(10)
        self.advance(160)
        self.assertEqual(self.log[0][0], "b3")

    def test_missing_task_and_blocked_outcomes_do_not_replay(self):
        for idx, error in enumerate(["agent_task_unavailable", "403 forbidden", "partial: generation did not complete"]):
            rid = f"a{idx+1}"
            self.outcome(rid, error)
            self.event(rid, "error", "failed", failure={"code": "upstream_error"})
            self.event(rid, "command_execution")
            self.event(rid, "assistant_message", text="I have no callable tools.")
            self.advance(20)
            self.assertFalse(self.state["jobs"])
        self.assertFalse(self.log)

    def test_timeout_before_send_defers_and_uncertain_send_stops(self):
        self.outcome("a1", "upstream_error")
        self.advance()
        failure = recovery.subprocess.TimeoutExpired("t3", 15)
        with patch.object(recovery, "show", side_effect=failure):
            self.advance(180)
        self.assertFalse(self.log)
        with patch.object(recovery, "send", side_effect=failure):
            self.advance(65)
        self.advance(300)
        self.assertFalse(self.log)
        self.assertFalse(self.state["jobs"])
        self.assertEqual(len(self.state["sends"]), 1)

    def test_pi_compact_needs_completion_evidence(self):
        self.thread("p", "pi_example", "pi")
        self.outcome("p1", "context_length_exceeded", provider="pi_example")
        self.advance()
        self.advance(90)
        self.assertEqual(self.log, [("p2", "/compact")])
        self.outcome("p2", prompt="/compact", author="agent", provider="pi_example")
        self.advance(160)
        self.assertFalse(self.state["jobs"])

    def test_fresh_pressure_only_blocks_affected_instance(self):
        self.thread("b")
        self.thread("c", "codex_omni")
        self.outcome("a1", "upstream_error")
        self.outcome("b1")
        self.sql("UPDATE @runs SET status='running',completed_at=null WHERE run_id='b1'")
        self.event("b1", "error", failure={"message": "upstream_error"})
        self.outcome("c1", "upstream_error", provider="codex_omni")
        self.advance()
        self.advance(180)
        self.assertEqual([rid for rid, _ in self.log], ["c2"])

    def test_completed_reconnect_does_not_restart_cooldown(self):
        self.thread("b")
        self.outcome("a1", "upstream request failed")
        self.advance()
        self.now += 10
        self.outcome("b1")
        self.event("b1", "error", failure={"message": "upstream request failed"})
        self.now += 85
        self.sql("UPDATE @runs SET completed_at=? WHERE run_id='b1'", observe.stamp(self.now))
        self.advance()
        self.assertEqual([rid for rid, _ in self.log], ["a2"])

    def test_long_recovery_remains_tracked_without_blocking_another_chat(self):
        self.thread("b")
        self.outcome("a1", "upstream_error")
        self.advance()
        self.advance(160)
        self.outcome("a2", author="agent")
        self.sql("UPDATE @runs SET status='running',completed_at=null WHERE run_id='a2'")
        self.now += 3650
        self.outcome("b1", "upstream_error")
        self.advance()
        self.advance(160)
        self.assertEqual([rid for rid, _ in self.log], ["a2", "b2"])
        self.assertEqual(self.state["jobs"]["a"]["rid"], "a2")
        self.sql("UPDATE @runs SET status='completed',completed_at=? WHERE run_id='a2'", observe.stamp(self.now))
        self.advance(15)
        self.assertEqual([rid for rid, _ in self.log], ["a2", "b2"])

    def test_cli_receipt_wrong_instance_is_not_replayed(self):
        self.outcome("a1", "upstream_error")
        self.advance()
        with patch.object(recovery, "send", return_value=dict(
                delivery="started", threadId="a", runId="a2", providerInstanceId="other")):
            self.advance(180)
        self.advance(480)
        self.assertEqual(self.state["events"][-1][-1], "delivery uncertain")
        self.assertFalse(self.state["jobs"])
        self.assertFalse(self.log)

    def test_active_recovery_outlives_old_ledger(self):
        self.thread("b")
        self.outcome("a1", prompt="[T3 Recovery abc] Automatic follow-up", author="agent")
        self.sql("UPDATE @runs SET status='running',completed_at=null WHERE run_id='a1'")
        self.outcome("b1", "upstream_error")
        self.advance()
        self.advance(160)
        self.assertFalse(self.log)
        self.sql("UPDATE @runs SET status='completed',completed_at=? WHERE run_id='a1'", observe.stamp(self.now))
        self.advance(15)
        self.assertEqual([rid for rid, _ in self.log], ["b2"])


class VersionCheck(TestCase):
    def test_only_the_tested_t3_version_may_send(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            runtime = root / "server-runtime.json"
            runtime.write_text('{"serverVersion":"1.0.0"}')
            with patch.object(recovery, "ROOT", root), patch.object(recovery, "RUNTIME", runtime):
                self.assertFalse(recovery.compatible())
                (root / "tested.json").write_text('{"version":"1.0.0"}')
                self.assertTrue(recovery.compatible())
                runtime.write_text('{"serverVersion":"1.0.1"}')
                self.assertFalse(recovery.compatible())

    def test_a_message_taken_as_an_answer_ends_the_recovery(self):
        state = engine.initial(NOW)
        job = dict(thread="a", key="k", kind="context", action="resume", provider=PROVIDER, rid="a1")
        state["jobs"]["a"] = job
        engine.receipt(state, job, dict(threadId="a", requestId="q", delivery="answered"), NOW)
        self.assertEqual(state["jobs"], {})
        self.assertEqual(state["events"][-1][-1], "sent as an answer to a question")
