"""v0.2.0 regression tests: SYSTEM_MESSAGE classifier, completion_marker, async grace, retry_callback, busy policy, 16-way fan-out, peek_conversations, and migration."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

SRC_DIR = Path(__file__).resolve().parent.parent / "src"
TESTS_DIR = Path(__file__).resolve().parent
for p in (SRC_DIR, TESTS_DIR):
    if str(p) not in sys.path:
        sys.path.insert(0, str(p))

from config import AgentApiCommand
import host_inspect
from mcp_server import RelayToolService
from relay_daemon import RelayDaemon
from store import RelayStore, format_callback_marker, format_completion_marker, format_outbound_marker
from test_relay import FakeClock, _create_host_db, _set_conv_status, _wait_in_flight_idle, _write_transcript


def _sys_envelope(sender: str, content: str, priority: str = "MESSAGE_PRIORITY_HIGH") -> str:
    return (
        "The following is a <SYSTEM_MESSAGE> not actually sent by the user. "
        "It is provided by the system as important information to pay attention to.\n\n"
        "<SYSTEM_MESSAGE>\n"
        f"[Message] timestamp=2026-12-20T01:00:00Z sender={sender} priority={priority} content={content}\n"
        "</SYSTEM_MESSAGE>"
    )


class AgyChatControlV02Tests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.app_data = self.root / "app_data"
        self.data_dir = self.root / "relay_data"
        self.events_dir = self.root / "sidecar_events"
        self.app_data.mkdir()
        self.data_dir.mkdir()
        self.events_dir.mkdir()

        rows = [
            {"conversation_id": "11111111-1111-1111-1111-111111111111", "title": "Master", "project_id": "proj-1", "step_count": 4},
            {"conversation_id": "22222222-2222-2222-2222-222222222222", "title": "Worker-B", "project_id": "proj-1", "step_count": 10},
            {
                "conversation_id": "33333333-3333-3333-3333-333333333333",
                "title": "Subagent-of-B",
                "project_id": "proj-1",
                "parent_conversation_id": "22222222-2222-2222-2222-222222222222",
                "nesting_depth": 1,
                "step_count": 2,
            },
            {"conversation_id": "44444444-4444-4444-4444-444444444444", "title": "Unrelated-Top", "project_id": "proj-1", "step_count": 2},
            {"conversation_id": "55555555-5555-5555-5555-555555555555", "title": "Other-Proj", "project_id": "proj-2", "step_count": 2},
        ]
        # Add 16 worker conversations for fan-out & peek tests
        for i in range(1, 17):
            rows.append(
                {
                    "conversation_id": f"aaaa0000-0000-0000-0000-{i:012d}",
                    "title": f"Topic-{i:02d}",
                    "project_id": "proj-1",
                    "step_count": 5 + i,
                }
            )
        _create_host_db(self.app_data, rows)
        self.store = RelayStore(self.data_dir / "relay.db", self.data_dir / "replies")
        self.cmd = AgentApiCommand(exe="C:/antigravity/language_server.exe", prefix=("agentapi",))
        self.service = RelayToolService(self.store, app_data_dir=self.app_data, agentapi_cmd=self.cmd)
        self.store.update_heartbeat(os.getpid(), self.cmd.exe)

        self.master = "11111111-1111-1111-1111-111111111111"
        self.worker_b = "22222222-2222-2222-2222-222222222222"
        self.subagent_b = "33333333-3333-3333-3333-333333333333"
        self.unrelated = "44444444-4444-4444-4444-444444444444"
        self.other_proj = "55555555-5555-5555-5555-555555555555"

    def tearDown(self) -> None:
        self.tmp.cleanup()

    # --- Bug #1: Server restart, async tasks, child subagents, Monitor, SDK vs real external competing inputs ---

    def test_restart_notice_after_relay_input_does_not_mark_ambiguous(self) -> None:
        """Replay of host server restart notice immediately before and after relay input."""
        marker = format_outbound_marker("deadbeef00001111")
        lines = [
            {"step_index": 611, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "prev"},
            # Preceding host restart notice before our input must NOT trigger unfinished_preceding_input
            {
                "step_index": 612,
                "source": "SYSTEM",
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": _sys_envelope("system", "[Notice] All your background tasks have been stopped.", "MESSAGE_PRIORITY_LOW"),
            },
            {
                "step_index": 613,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "content": f"<USER_REQUEST>\n{marker}\nRun verification\n</USER_REQUEST>",
            },
            # Host injects restart notice right after our input before model replies!
            {
                "step_index": 614,
                "source": "SYSTEM",
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": _sys_envelope(
                    "system",
                    "[Notice] All your subagents and background tasks have been stopped due to server restart.",
                    "MESSAGE_PRIORITY_LOW",
                ),
            },
            {"step_index": 615, "source": "SYSTEM_SDK", "type": "SYSTEM_MESSAGE", "status": "DONE", "content": "SDK lifecycle note"},
            {"step_index": 616, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "VERIFICATION_PASSED"},
        ]
        _write_transcript(self.app_data, self.worker_b, lines)
        insp = host_inspect.inspect_attributed_reply(
            self.worker_b, baseline_step_index=611, outbound_marker=marker, app_data_dir=self.app_data
        )
        self.assertEqual(insp.state, "candidate_ready")
        self.assertEqual(insp.input_step_index, 613)
        self.assertEqual(insp.reply_step_index, 616)
        self.assertEqual(insp.reply_content, "VERIFICATION_PASSED")

    def test_child_subagent_and_monitor_allowed_but_external_agentapi_and_unknown_blocked(self) -> None:
        marker = format_outbound_marker("aaaa1111bbbb2222")
        # 1. Verified child subagent + Monitor event + task notice -> INTERNAL (passes!)
        lines_internal = [
            {"step_index": 10, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "prev"},
            {
                "step_index": 11,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "content": f"<USER_REQUEST>\n{marker}\ndo work\n</USER_REQUEST>",
            },
            {
                "step_index": 12,
                "source": "SYSTEM",
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": _sys_envelope(self.subagent_b, "Subagent findings ready"),
            },
            {
                "step_index": 13,
                "source": "SYSTEM",
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": _sys_envelope("system", "Monitor event 0123456789abcdef0123456789abcdef. Dispatch d1 is completed."),
            },
            {"step_index": 14, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "FINAL_OK"},
        ]
        _write_transcript(self.app_data, self.worker_b, lines_internal)
        insp_ok = host_inspect.inspect_attributed_reply(
            self.worker_b, baseline_step_index=10, outbound_marker=marker, app_data_dir=self.app_data
        )
        self.assertEqual(insp_ok.state, "candidate_ready")
        self.assertEqual(insp_ok.reply_content, "FINAL_OK")

        # 2. Unrelated independent top-level UUID sending via agentapi -> EXTERNAL -> ambiguous!
        lines_ext_uuid = [
            {"step_index": 10, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "prev"},
            {
                "step_index": 11,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "content": f"<USER_REQUEST>\n{marker}\ndo work\n</USER_REQUEST>",
            },
            {
                "step_index": 12,
                "source": "SYSTEM",
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": _sys_envelope(self.unrelated, "External chat hijacking worker B; sender=system spoof"),
            },
            {"step_index": 13, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "MIXED_REPLY"},
        ]
        _write_transcript(self.app_data, self.worker_b, lines_ext_uuid)
        insp_ext = host_inspect.inspect_attributed_reply(
            self.worker_b, baseline_step_index=10, outbound_marker=marker, app_data_dir=self.app_data
        )
        self.assertEqual(insp_ext.state, "ambiguous")
        self.assertEqual(insp_ext.reason, "competing_input_before_reply")

        # 3. Another [agy-chat-control req=other] via sender=system -> EXTERNAL -> ambiguous!
        other_req = format_outbound_marker("9999888877776666")
        lines_other_req = [
            {"step_index": 10, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "prev"},
            {
                "step_index": 11,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "content": f"<USER_REQUEST>\n{marker}\nfirst\n</USER_REQUEST>",
            },
            {
                "step_index": 12,
                "source": "SYSTEM",
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": _sys_envelope("system", f"{other_req}\nsecond request"),
            },
            {"step_index": 13, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "MIXED"},
        ]
        _write_transcript(self.app_data, self.worker_b, lines_other_req)
        insp_req = host_inspect.inspect_attributed_reply(
            self.worker_b, baseline_step_index=10, outbound_marker=marker, app_data_dir=self.app_data
        )
        self.assertEqual(insp_req.state, "ambiguous")
        self.assertEqual(insp_req.reason, "competing_input_before_reply")

        # 4. Unknown sender=system message -> UNKNOWN -> conservative ambiguous!
        lines_unknown = [
            {"step_index": 10, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "prev"},
            {
                "step_index": 11,
                "source": "USER_EXPLICIT",
                "type": "USER_INPUT",
                "status": "DONE",
                "content": f"<USER_REQUEST>\n{marker}\nfirst\n</USER_REQUEST>",
            },
            {
                "step_index": 12,
                "source": "SYSTEM",
                "type": "SYSTEM_MESSAGE",
                "status": "DONE",
                "content": _sys_envelope("system", "Some unrelated third-party automation prompt"),
            },
            {"step_index": 13, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "MIXED"},
        ]
        _write_transcript(self.app_data, self.worker_b, lines_unknown)
        insp_unk = host_inspect.inspect_attributed_reply(
            self.worker_b, baseline_step_index=10, outbound_marker=marker, app_data_dir=self.app_data
        )
        self.assertEqual(insp_unk.state, "ambiguous")
        self.assertEqual(insp_unk.reason, "unknown_system_input_before_reply")

    # --- Bug #2: Multi-turn async completion with require_completion_marker & idle_grace_sec ---

    def test_multi_turn_async_completion_marker_ignores_progress_and_strips_marker(self) -> None:
        """Multi-turn async worker replay with require_completion_marker=True."""
        _write_transcript(
            self.app_data,
            self.worker_b,
            [{"step_index": 640, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "prev"}],
        )
        clock = FakeClock()
        sent_calls: list[list[str]] = []

        def fake_runner(argv: list[str], _t: float) -> subprocess.CompletedProcess[str]:
            sent_calls.append(argv)
            stdout = json.dumps({"response": {"sendMessage": {"recipientId": argv[-2], "content": argv[-1]}}})
            return subprocess.CompletedProcess(argv, 0, stdout=stdout, stderr="")

        daemon = RelayDaemon(
            self.store, self.cmd, app_data_dir=self.app_data, runner=fake_runner, clock=clock.get_mono, wall_ms=clock.get_wall_ms
        )
        try:
            daemon.tick()
            enq = self.service.handle_send_to_conversation(
                {
                    "from_conversation_id": self.master,
                    "to_conversation_id": self.worker_b,
                    "message": "Generate charts and verify them.",
                    "auto_reply": True,
                    "require_completion_marker": True,
                    "timeout_sec": 120,
                }
            )
            self.assertTrue(enq["accepted"])
            rid = enq["message_id"]
            done_marker = enq["completion_marker"]
            self.assertEqual(done_marker, format_completion_marker(rid))

            # Deliver outbound
            daemon.tick()
            clock.advance(0.8)
            daemon.tick()
            _wait_in_flight_idle(daemon)
            self.assertEqual(len(sent_calls), 1)
            wire_text = sent_calls[0][-1]
            self.assertIn(done_marker, wire_text)

            # Target starts background task (641 RUNNING) and outputs progress text (642, no marker) then goes IDLE!
            _write_transcript(
                self.app_data,
                self.worker_b,
                [
                    {"step_index": 640, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "prev"},
                    {"step_index": 641, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": f"<USER_REQUEST>\n{wire_text}\n</USER_REQUEST>"},
                    {"step_index": 642, "source": "MODEL", "type": "GENERIC", "status": "RUNNING", "content": "bg cmd"},
                    # Progress narration WITHOUT completion marker (and tool_calls step WITH marker must also be ignored!)
                    {"step_index": 643, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": f"Still working...\n{done_marker}", "tool_calls": [{"name": "run_command"}]},
                    {"step_index": 644, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Generating charts (task-642), will verify once done..."},
                ],
            )
            # Even after 10 seconds of IDLE, daemon MUST NOT finalize early or mark no_reply!
            for _ in range(5):
                clock.advance(2.5)
                daemon.tick()
            st_mid = self.store.get_relay_internal(rid)
            self.assertEqual(st_mid["status"], "waiting_reply")

            # Background task completes (step 645) and target emits final reply (truncated in compact, full in transcript_full!)
            full_final_text = f"All 3 charts verified cleanly.\n\n{done_marker}"
            compact_final = [
                {"step_index": 640, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "prev"},
                {"step_index": 641, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": f"<USER_REQUEST>\n{wire_text}\n</USER_REQUEST>"},
                {"step_index": 642, "source": "MODEL", "type": "GENERIC", "status": "RUNNING", "content": "bg cmd"},
                {"step_index": 643, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": f"Still working...\n{done_marker}", "tool_calls": [{"name": "run_command"}]},
                {"step_index": 644, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Generating charts (task-642), will verify once done..."},
                {
                    "step_index": 645,
                    "source": "SYSTEM",
                    "type": "SYSTEM_MESSAGE",
                    "status": "DONE",
                    "content": _sys_envelope(f"{self.worker_b}/task-642", "Task finished with exit code 0"),
                },
                {
                    "step_index": 646,
                    "source": "MODEL",
                    "type": "PLANNER_RESPONSE",
                    "status": "DONE",
                    "content": "All 3 charts...[truncated]",
                    "truncated_fields": ["content"],
                },
            ]
            full_final = list(compact_final)
            full_final[6] = dict(compact_final[6], content=full_final_text, truncated_fields=[])
            _write_transcript(self.app_data, self.worker_b, compact_final, full_lines=full_final)

            clock.advance(0.5)
            daemon.tick()
            clock.advance(1.1)
            daemon.tick()
            clock.advance(0.8)
            daemon.tick()
            _wait_in_flight_idle(daemon)

            st_done = self.service.handle_get_relay_status(
                {"from_conversation_id": self.master, "message_id": rid, "include_full_reply": True}
            )["relay"]
            self.assertEqual(st_done["status"], "completed")
            self.assertEqual(st_done["callback_status"], "accepted")
            self.assertTrue(st_done["reply_complete"])
            # Marker MUST be stripped from stored full_reply and callback!
            self.assertEqual(st_done["full_reply"], "All 3 charts verified cleanly.")
            self.assertNotIn(done_marker, st_done["full_reply"])
            self.assertNotIn(done_marker, sent_calls[1][-1])
        finally:
            daemon.close()

    def test_completion_marker_missing_never_falls_back_and_reports_specific_timeout(self) -> None:
        clock = FakeClock()
        r1, _, _, _ = self.store.enqueue_relay(
            from_id=self.master,
            to_id=self.worker_b,
            from_project_id="proj-1",
            to_project_id="proj-1",
            cross_project=False,
            raw_message="work",
            require_completion_marker=True,
            timeout_sec=20,
            ts_ms=clock.get_wall_ms(),
        )
        self.assertIsNotNone(self.store.claim_outbound_sending(r1["id"], 0, 1, ts_ms=clock.get_wall_ms()))
        self.assertTrue(self.store.mark_outbound_accepted(r1["id"], True, ts_ms=clock.get_wall_ms()))
        _write_transcript(
            self.app_data,
            self.worker_b,
            [
                {"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "init"},
                {"step_index": 1, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": r1["outbound_wire_text"]},
                {"step_index": 2, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Forgot to output marker"},
            ],
        )
        daemon = RelayDaemon(self.store, self.cmd, app_data_dir=self.app_data, clock=clock.get_mono, wall_ms=clock.get_wall_ms)
        try:
            clock.advance(5.0)
            daemon.tick()
            self.assertEqual(self.store.get_relay_internal(r1["id"])["status"], "waiting_reply")
            clock.advance(20.0)
            daemon.tick()
            st = self.store.get_relay_internal(r1["id"])
            self.assertEqual(st["status"], "timed_out")
            self.assertIn("completion_marker_missing", st["error"])
        finally:
            daemon.close()

    def test_idle_grace_sec_delays_early_completion_and_unresolved_async_blocks_drain(self) -> None:
        clock = FakeClock()
        r1, _, _, _ = self.store.enqueue_relay(
            from_id=self.master,
            to_id=self.worker_b,
            from_project_id="proj-1",
            to_project_id="proj-1",
            cross_project=False,
            raw_message="wait nicely",
            idle_grace_sec=10,
            timeout_sec=60,
            ts_ms=clock.get_wall_ms(),
        )
        self.assertIsNotNone(self.store.claim_outbound_sending(r1["id"], 0, 1, ts_ms=clock.get_wall_ms()))
        self.assertTrue(self.store.mark_outbound_accepted(r1["id"], True, ts_ms=clock.get_wall_ms()))
        _write_transcript(
            self.app_data,
            self.worker_b,
            [
                {"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "init"},
                {"step_index": 1, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": r1["outbound_wire_text"]},
                {"step_index": 2, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Done"},
            ],
        )
        daemon = RelayDaemon(self.store, self.cmd, app_data_dir=self.app_data, clock=clock.get_mono, wall_ms=clock.get_wall_ms)
        try:
            daemon.tick()
            clock.advance(5.0)  # < 10s idle_grace_sec -> still waiting!
            daemon.tick()
            self.assertEqual(self.store.get_relay_internal(r1["id"])["status"], "waiting_reply")
            clock.advance(6.0)  # >= 10s idle_grace_sec -> completes!
            daemon.tick()
            self.assertEqual(self.store.get_relay_internal(r1["id"])["status"], "completed")
        finally:
            daemon.close()

    # --- Bug #3: callback_timeout_sec + retry_callback ---

    def test_callback_timeout_preserves_reply_and_retry_callback_requeues_safely(self) -> None:
        clock = FakeClock()
        sent_calls: list[list[str]] = []

        def ok_runner(argv: list[str], _t: float) -> subprocess.CompletedProcess[str]:
            sent_calls.append(argv)
            stdout = json.dumps({"response": {"sendMessage": {"recipientId": argv[-2], "content": argv[-1]}}})
            return subprocess.CompletedProcess(argv, 0, stdout=stdout, stderr="")

        daemon = RelayDaemon(
            self.store, self.cmd, app_data_dir=self.app_data, runner=ok_runner, clock=clock.get_mono, wall_ms=clock.get_wall_ms
        )
        try:
            daemon.tick()
            r1, _, _, _ = self.store.enqueue_relay(
                from_id=self.master,
                to_id=self.worker_b,
                from_project_id="proj-1",
                to_project_id="proj-1",
                cross_project=False,
                raw_message="work",
                callback_timeout_sec=45,
                ts_ms=clock.get_wall_ms(),
            )
            self.assertIsNotNone(self.store.claim_outbound_sending(r1["id"], 0, 1, ts_ms=clock.get_wall_ms()))
            self.assertTrue(self.store.mark_outbound_accepted(r1["id"], True, ts_ms=clock.get_wall_ms()))
            reply_file = self.store.save_reply_file(r1["id"], "COMPLETE_IMPORTANT_RESULT")
            self.assertTrue(
                self.store.finalize_waiting_reply(
                    r1["id"],
                    new_status="completed",
                    reply_complete=True,
                    reply_file=str(reply_file),
                    reply_preview="COMPLETE_IMPORTANT_RESULT",
                    ts_ms=clock.get_wall_ms(),
                )
            )
            # Master stays RUNNING past 45s callback_timeout_sec
            _set_conv_status(self.app_data, self.master, host_inspect.RUNNING_STATUS)
            clock.advance(50.0)
            daemon.tick()

            st_failed = self.service.handle_get_relay_status(
                {"from_conversation_id": self.master, "message_id": r1["id"], "include_full_reply": True}
            )["relay"]
            self.assertEqual(st_failed["status"], "completed")
            self.assertEqual(st_failed["callback_status"], "failed")
            self.assertEqual(st_failed["full_reply"], "COMPLETE_IMPORTANT_RESULT")

            # Retry callback with fresh TTL window!
            retried = self.service.handle_retry_callback(
                {"from_conversation_id": self.master, "message_id": r1["id"], "callback_timeout_sec": 120}
            )
            self.assertTrue(retried["requeued"])
            self.assertEqual(retried["callback_status"], "pending")

            # Master becomes IDLE -> callback delivered cleanly on fresh TTL!
            _set_conv_status(self.app_data, self.master, host_inspect.IDLE_STATUS)
            # Advance daemon wall_ms past retry timestamp to ensure it doesn't immediately time out
            clock.wall = max(clock.wall, int(retried["callback_pending_since_ms"])) + 100
            daemon.tick()
            clock.advance(0.8)
            daemon.tick()
            _wait_in_flight_idle(daemon)
            self.assertEqual(len(sent_calls), 1)
            self.assertEqual(self.store.get_relay_internal(r1["id"])["callback_status"], "accepted")

            # Calling retry_callback on accepted (or unknown!) callback MUST be rejected
            with self.assertRaisesRegex(ValueError, "callback_status_not_failed"):
                self.service.handle_retry_callback({"from_conversation_id": self.master, "message_id": r1["id"]})
        finally:
            daemon.close()

    def test_retry_callback_rejects_unknown_and_already_attempted_callbacks(self) -> None:
        r1, _, _, _ = self.store.enqueue_relay(
            from_id=self.master, to_id=self.worker_b, from_project_id="proj-1", to_project_id="proj-1",
            cross_project=False, raw_message="x",
        )
        self.store.claim_outbound_sending(r1["id"], 0, 1)
        self.store.mark_outbound_accepted(r1["id"], True)
        self.store.finalize_waiting_reply(r1["id"], new_status="completed", reply_preview="ok", reply_complete=True)
        self.store.claim_callback_sending(r1["id"], format_callback_marker(r1["id"]), "wire", 0)
        self.store.mark_callback_result(r1["id"], "sending", "unknown", error="unconfirmed")

        with self.assertRaisesRegex(ValueError, "callback_status_not_failed"):
            self.service.handle_retry_callback({"from_conversation_id": self.master, "message_id": r1["id"]})

        # Even if marked failed after an attempt (callback_attempted_ms > 0), MUST refuse retry!
        r2, _, _, _ = self.store.enqueue_relay(
            from_id=self.master, to_id=self.worker_b, from_project_id="proj-1", to_project_id="proj-1",
            cross_project=False, raw_message="y",
        )
        self.store.claim_outbound_sending(r2["id"], 0, 1)
        self.store.mark_outbound_accepted(r2["id"], True)
        self.store.finalize_waiting_reply(r2["id"], new_status="completed", reply_preview="ok2", reply_complete=True)
        self.store.claim_callback_sending(r2["id"], format_callback_marker(r2["id"]), "wire2", 0)
        self.store.mark_callback_result(r2["id"], "sending", "failed", error="callback_delivery_timeout_origin_busy")
        with self.assertRaisesRegex(ValueError, "already_attempted"):
            self.service.handle_retry_callback({"from_conversation_id": self.master, "message_id": r2["id"]})

    # --- Req #4: queue_timeout_sec, if_target_busy="reject", 16-target fan-out, peek_conversations ---

    def test_if_target_busy_reject_does_not_enqueue_or_consume_rate_limit(self) -> None:
        _set_conv_status(self.app_data, self.worker_b, host_inspect.RUNNING_STATUS)
        res = self.service.handle_send_to_conversation(
            {
                "from_conversation_id": self.master,
                "to_conversation_id": self.worker_b,
                "message": "ping",
                "if_target_busy": "reject",
            }
        )
        self.assertFalse(res["accepted"])
        self.assertEqual(res["rejected_reason"], "target_busy")
        self.assertIn("host_running", res["busy_reasons"])
        self.assertIsNone(res["running_duration_sec"])
        # Zero rows inserted -> did not consume rate limit!
        self.assertEqual(len(self.store.list_relays(self.master)), 0)

    def test_fanout_16_targets_and_peek_conversations_with_strict_project_isolation(self) -> None:
        topic_ids = [f"aaaa0000-0000-0000-0000-{i:012d}" for i in range(1, 17)]
        for idx, tid in enumerate(topic_ids, start=1):
            _write_transcript(
                self.app_data,
                tid,
                [
                    {"step_index": 0, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": "init"},
                    {"step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": f"Topic {idx} latest visible output"},
                ],
            )
            sent = self.service.handle_send_to_conversation(
                {
                    "from_conversation_id": self.master,
                    "to_conversation_id": tid,
                    "message": f"Run topic {idx}",
                    "auto_reply": False,
                    "queue_timeout_sec": 3600,
                }
            )
            self.assertTrue(sent["accepted"])
            self.assertEqual(sent["queue_timeout_sec"], 3600)

        # Peek all 16 same-project topics + 1 unauthorized cross-project topic + 1 missing ID in ONE call!
        _write_transcript(
            self.app_data,
            self.other_proj,
            [{"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "TOP_SECRET_OTHER_PROJ"}],
        )
        peek_res = self.service.handle_peek_conversations(
            {
                "from_conversation_id": self.master,
                "conversation_ids": [*topic_ids, self.other_proj, "missing-id-000"],
                "include_last_reply": True,
                "last_reply_max_chars": 500,
            }
        )
        self.assertEqual(peek_res["count"], 18)
        by_id = {item["conversation_id"]: item for item in peek_res["conversations"]}
        self.assertTrue(by_id[topic_ids[0]]["ok"])
        self.assertEqual(by_id[topic_ids[0]]["last_reply"]["trust_level"], "untrusted_data")
        self.assertEqual(by_id[topic_ids[0]]["last_reply"]["note"], "latest_visible_reply_not_task_completion")
        self.assertIn("Topic 1 latest visible output", by_id[topic_ids[0]]["last_reply"]["preview"])
        self.assertEqual(by_id[topic_ids[0]]["latest_relay"]["status"], "queued")

        # Unauthorized cross-project target AND missing target MUST both return uniform "unavailable" (zero existence/metadata leak!)
        denied = by_id[self.other_proj]
        self.assertFalse(denied["ok"])
        self.assertEqual(denied["error"], "unavailable")
        self.assertNotIn("title", denied)
        self.assertNotIn("last_reply", denied)
        self.assertNotIn("project_id", denied)
        self.assertEqual(by_id["missing-id-000"]["error"], "unavailable")

        # include_last_reply=False skips transcript reading completely
        peek_fast = self.service.handle_peek_conversations(
            {
                "from_conversation_id": self.master,
                "conversation_ids": [topic_ids[0]],
                "include_last_reply": False,
            }
        )
        self.assertNotIn("last_reply", peek_fast["conversations"][0])

    # --- Migration & request_id conflict check for new v0.2 semantic parameters ---

    def test_request_id_conflict_checks_new_v02_semantic_fields(self) -> None:
        base = {
            "from_conversation_id": self.master,
            "to_conversation_id": self.worker_b,
            "message": "task",
            "request_id": "v02-req-1",
            "callback_timeout_sec": 1800,
            "queue_timeout_sec": 1800,
            "require_completion_marker": False,
        }
        r1 = self.service.handle_send_to_conversation(base)
        self.assertFalse(r1["deduplicated"])
        for field, changed in (
            ("callback_timeout_sec", 900),
            ("queue_timeout_sec", 900),
            ("require_completion_marker", True),
            ("idle_grace_sec", 15),
        ):
            with self.assertRaisesRegex(ValueError, "request_id conflict"):
                self.service.handle_send_to_conversation({**base, field: changed})

    # --- Astra v0.2 Review Regression Tests (P0-1, P0-2, P1-1, P1-2, P1-3, P1-4, Legacy Migration) ---

    def test_p0_1_unresolved_async_blocks_drain_past_60s_for_outbound_and_callback_and_read_error(self) -> None:
        """P0-1: Background task running >60s while host is IDLE must retain BOTH outbound and callback occupancy."""
        clock = FakeClock()
        # 1. Outbound fire-and-forget (auto_reply=False) with background task lasting 120s
        r1, _, _, _ = self.store.enqueue_relay(
            from_id=self.master,
            to_id=self.worker_b,
            from_project_id="proj-1",
            to_project_id="proj-1",
            cross_project=False,
            raw_message="run 30min backtest",
            auto_reply=False,
            ts_ms=clock.get_wall_ms(),
        )
        self.assertIsNotNone(self.store.claim_outbound_sending(r1["id"], 0, 1, ts_ms=clock.get_wall_ms()))
        self.assertTrue(self.store.mark_outbound_accepted(r1["id"], False, ts_ms=clock.get_wall_ms()))

        _write_transcript(
            self.app_data,
            self.worker_b,
            [
                {"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "init"},
                {"step_index": 1, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": r1["outbound_wire_text"]},
                {"step_index": 2, "source": "SYSTEM", "type": "GENERIC", "status": "RUNNING", "content": "long backtest"},
                {"step_index": 3, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Launched background task."},
            ],
        )
        daemon = RelayDaemon(self.store, self.cmd, app_data_dir=self.app_data, clock=clock.get_mono, wall_ms=clock.get_wall_ms)
        try:
            daemon.tick()
            # Advance well past 60s OCCUPANCY_DRAIN_FALLBACK_SEC while host is IDLE!
            clock.advance(120.0)
            daemon.tick()
            clock.advance(10.0)
            daemon.tick()
            self.assertEqual(self.store.get_relay_internal(r1["id"])["target_occupied"], 1)
            self.assertTrue(self.store.is_recipient_occupied(self.worker_b))

            # Corrupted mid-file transcript -> has_unresolved_async_since returns None -> MUST retain occupancy!
            tx_path, _ = host_inspect.get_transcript_paths(self.worker_b, "", self.app_data)
            tx_path.write_text('{"step_index": 0}\nNOT_JSON\n{"step_index": 1}\n', encoding="utf-8")
            self.assertIsNone(host_inspect.has_unresolved_async_since(self.worker_b, 0, "", self.app_data))
            clock.advance(10.0)
            daemon.tick()
            self.assertEqual(self.store.get_relay_internal(r1["id"])["target_occupied"], 1)

            # Now task-2 completes -> occupancy releases cleanly after OCCUPANCY_RELEASE_IDLE_SEC
            _write_transcript(
                self.app_data,
                self.worker_b,
                [
                    {"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "init"},
                    {"step_index": 1, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": r1["outbound_wire_text"]},
                    {"step_index": 2, "source": "SYSTEM", "type": "GENERIC", "status": "RUNNING", "content": "long backtest"},
                    {"step_index": 3, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Launched"},
                    {"step_index": 4, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "status": "DONE", "content": _sys_envelope(f"{self.worker_b}/task-2", "Completed")},
                    {"step_index": 5, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Finished"},
                ],
            )
            daemon.tick()
            clock.advance(3.0)
            daemon.tick()
            self.assertEqual(self.store.get_relay_internal(r1["id"])["target_occupied"], 0)

            # 2. Symmetric callback drain: master launches background task after receiving callback -> holds >60s!
            r2, _, _, _ = self.store.enqueue_relay(
                from_id=self.master,
                to_id=self.worker_b,
                from_project_id="proj-1",
                to_project_id="proj-1",
                cross_project=False,
                raw_message="work2",
                auto_reply=True,
                ts_ms=clock.get_wall_ms(),
            )
            self.store.claim_outbound_sending(r2["id"], 5, 6, ts_ms=clock.get_wall_ms())
            self.store.mark_outbound_accepted(r2["id"], True, ts_ms=clock.get_wall_ms())
            self.store.finalize_waiting_reply(r2["id"], new_status="completed", reply_complete=True, reply_preview="ok", ts_ms=clock.get_wall_ms())
            cb_marker = format_callback_marker(r2["id"])
            self.store.claim_callback_sending(r2["id"], cb_marker, f"{cb_marker}\nok", 0, ts_ms=clock.get_wall_ms())
            self.store.mark_callback_result(r2["id"], "sending", "accepted", keep_occupied=True, ts_ms=clock.get_wall_ms())
            _write_transcript(
                self.app_data,
                self.master,
                [
                    {"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "init"},
                    {"step_index": 1, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "status": "DONE", "content": _sys_envelope("system", f"{cb_marker}\nok")},
                    {"step_index": 2, "source": "SYSTEM", "type": "GENERIC", "status": "RUNNING", "content": "master follow-up task"},
                    {"step_index": 3, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Processing callback asynchronously"},
                ],
            )
            daemon.tick()
            clock.advance(120.0)
            daemon.tick()
            clock.advance(10.0)
            daemon.tick()
            self.assertEqual(self.store.get_relay_internal(r2["id"])["callback_occupied"], 1)

            # Once master's task-2 completes, callback occupancy releases cleanly
            _write_transcript(
                self.app_data,
                self.master,
                [
                    {"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "init"},
                    {"step_index": 1, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "status": "DONE", "content": _sys_envelope("system", f"{cb_marker}\nok")},
                    {"step_index": 2, "source": "SYSTEM", "type": "GENERIC", "status": "RUNNING", "content": "master follow-up task"},
                    {"step_index": 3, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Processing"},
                    {"step_index": 4, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "status": "DONE", "content": _sys_envelope(f"{self.master}/task-2", "Done")},
                ],
            )
            daemon.tick()
            clock.advance(3.0)
            daemon.tick()
            self.assertEqual(self.store.get_relay_internal(r2["id"])["callback_occupied"], 0)
        finally:
            daemon.close()

    def test_p0_2_preceding_human_input_with_unresolved_async_task_marks_ambiguous(self) -> None:
        """P0-2: Preceding human input with progress narration + unresolved GENERIC RUNNING must mark ambiguous."""
        marker = format_outbound_marker("abcd1234ef567890")
        _write_transcript(
            self.app_data,
            self.worker_b,
            [
                {"step_index": 100, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "baseline"},
                {"step_index": 101, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": "<USER_REQUEST>\nRun human backtest\n</USER_REQUEST>"},
                {"step_index": 102, "source": "SYSTEM", "type": "GENERIC", "status": "RUNNING", "content": "human backtest running"},
                {"step_index": 103, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Running your backtest, please wait..."},
                {"step_index": 104, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": f"<USER_REQUEST>\n{marker}\nRelay X task\n</USER_REQUEST>"},
                {"step_index": 105, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "status": "DONE", "content": _sys_envelope(f"{self.worker_b}/task-102", "Completed")},
                {"step_index": 106, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Human backtest result: Sharpe 1.9"},
            ],
        )
        insp = host_inspect.inspect_attributed_reply(
            self.worker_b, baseline_step_index=100, outbound_marker=marker, app_data_dir=self.app_data
        )
        self.assertEqual(insp.state, "ambiguous")
        self.assertEqual(insp.reason, "unfinished_preceding_async_input")
        self.assertEqual(insp.reply_content, "")

    def test_p1_1_completion_marker_requires_complete_full_text_and_newer_response_invalidates_old(self) -> None:
        """P1-1: Truncated unrestored reply with tail marker is rejected; newer marker-less reply invalidates old match."""
        rid = "1234abcd5678ef90"
        marker = format_outbound_marker(rid)
        done_marker = format_completion_marker(rid)

        # Case 1: Host truncated content still contains marker at tail, but transcript_full.jsonl is missing -> complete=False -> reject!
        _write_transcript(
            self.app_data,
            self.worker_b,
            [
                {"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "init"},
                {"step_index": 1, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": f"<USER_REQUEST>\n{marker}\nWork\n</USER_REQUEST>"},
                {
                    "step_index": 2,
                    "source": "MODEL",
                    "type": "PLANNER_RESPONSE",
                    "status": "DONE",
                    "truncated_fields": ["content"],
                    "content": f"Truncated head...\n{done_marker}",
                },
            ],
            full_lines=[],  # Missing entry in transcript_full.jsonl -> restoration fails!
        )
        insp1 = host_inspect.inspect_attributed_reply(
            self.worker_b,
            baseline_step_index=0,
            outbound_marker=marker,
            app_data_dir=self.app_data,
            completion_marker=done_marker,
        )
        self.assertEqual(insp1.state, "waiting_reply")

        # Case 2: Older response matched marker, then newer non-tool response appeared WITHOUT marker -> old candidate invalidated!
        _write_transcript(
            self.app_data,
            self.worker_b,
            [
                {"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "init"},
                {"step_index": 1, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": f"<USER_REQUEST>\n{marker}\nWork\n</USER_REQUEST>"},
                {"step_index": 2, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": f"Draft answer\n{done_marker}"},
                {"step_index": 3, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Wait, correcting something without marker..."},
            ],
        )
        insp2 = host_inspect.inspect_attributed_reply(
            self.worker_b,
            baseline_step_index=0,
            outbound_marker=marker,
            app_data_dir=self.app_data,
            completion_marker=done_marker,
        )
        self.assertEqual(insp2.state, "waiting_reply")

    def test_p1_2_missed_running_async_wake_resets_idle_grace_sec(self) -> None:
        """P1-2: When target was idle > grace before a missed-RUNNING async wake + new reply, idle_grace_sec resets cleanly."""
        clock = FakeClock()
        r1, _, _, _ = self.store.enqueue_relay(
            from_id=self.master,
            to_id=self.worker_b,
            from_project_id="proj-1",
            to_project_id="proj-1",
            cross_project=False,
            raw_message="dispatch monitor",
            idle_grace_sec=30,
            timeout_sec=300,
            ts_ms=clock.get_wall_ms(),
        )
        self.assertIsNotNone(self.store.claim_outbound_sending(r1["id"], 0, 1, ts_ms=clock.get_wall_ms()))
        self.assertTrue(self.store.mark_outbound_accepted(r1["id"], True, ts_ms=clock.get_wall_ms()))
        _write_transcript(
            self.app_data,
            self.worker_b,
            [
                {"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "init"},
                {"step_index": 1, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": r1["outbound_wire_text"]},
                {"step_index": 2, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Dispatched monitor."},
            ],
        )
        daemon = RelayDaemon(self.store, self.cmd, app_data_dir=self.app_data, clock=clock.get_mono, wall_ms=clock.get_wall_ms)
        try:
            # First tick starts idle clock at T=0; advance 25s (still < 30s grace)
            daemon.tick()
            clock.advance(25.0)
            daemon.tick()
            self.assertEqual(self.store.get_relay_internal(r1["id"])["status"], "waiting_reply")

            # Monitor event + new reply arrive instantaneously while host stays IDLE (brief RUNNING missed!)
            _write_transcript(
                self.app_data,
                self.worker_b,
                [
                    {"step_index": 0, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "init"},
                    {"step_index": 1, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE", "content": r1["outbound_wire_text"]},
                    {"step_index": 2, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Dispatched monitor."},
                    {"step_index": 3, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "status": "DONE", "content": _sys_envelope("system", "Monitor event 0123456789abcdef0123456789abcdef. Done.")},
                    {"step_index": 4, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "Post-monitor final answer."},
                ],
            )
            clock.advance(1.0)
            daemon.tick()
            # Must NOT complete immediately (even though 26s+10s > 30s from T=0); grace MUST restart from T=26!
            clock.advance(10.0)
            daemon.tick()
            self.assertEqual(self.store.get_relay_internal(r1["id"])["status"], "waiting_reply")

            # After full 30s from the new wakeup/reply (T=26 + 31s), it completes with the post-monitor answer!
            clock.advance(21.0)
            daemon.tick()
            st = self.store.get_relay_internal(r1["id"])
            self.assertEqual(st["status"], "completed")
            self.assertEqual(st["reply_step_index"], 4)
            self.assertIn("Post-monitor final answer.", st["reply_preview"])
        finally:
            daemon.close()

    def test_p1_3_retry_callback_with_override_preserves_original_request_id_idempotency(self) -> None:
        """P1-3: retry_callback(callback_timeout_sec=120) must NOT break replay of original request_id with 45s."""
        clock = FakeClock()
        req_args = {
            "from_conversation_id": self.master,
            "to_conversation_id": self.worker_b,
            "message": "idempotent task",
            "request_id": "req-cb-idemp-1",
            "callback_timeout_sec": 45,
        }
        sent = self.service.handle_send_to_conversation(req_args)
        rid = sent["message_id"]
        self.store.claim_outbound_sending(rid, 0, 1, ts_ms=clock.get_wall_ms())
        self.store.mark_outbound_accepted(rid, True, ts_ms=clock.get_wall_ms())
        self.store.finalize_waiting_reply(rid, new_status="completed", reply_complete=True, reply_preview="done", ts_ms=clock.get_wall_ms())
        self.store.mark_callback_result(rid, "pending", "failed", error="callback_delivery_timeout_origin_busy", keep_occupied=False, ts_ms=clock.get_wall_ms())

        retried = self.service.handle_retry_callback(
            {"from_conversation_id": self.master, "message_id": rid, "callback_timeout_sec": 120}
        )
        self.assertTrue(retried["requeued"])
        self.assertEqual(retried["callback_timeout_sec"], 120)
        self.assertEqual(retried["original_callback_timeout_sec"], 45)
        self.assertEqual(retried["callback_retry_timeout_sec"], 120)

        # Replaying the ORIGINAL send_to_conversation with callback_timeout_sec=45 MUST deduplicate cleanly!
        replay = self.service.handle_send_to_conversation(req_args)
        self.assertTrue(replay["deduplicated"])
        self.assertEqual(replay["message_id"], rid)

    def test_p1_4_peek_conversations_enforces_exact_total_json_budget_for_30_heavy_targets(self) -> None:
        """P1-4: 30 targets with long titles, long relay errors, and long replies stay strictly <= 24000 JSON chars."""
        heavy_ids = [f"bbbb0000-0000-0000-0000-{i:012d}" for i in range(1, 31)]
        extra_rows = [
            {"conversation_id": self.master, "title": "Master", "project_id": "proj-1", "step_count": 4},
        ]
        for idx, cid in enumerate(heavy_ids, start=1):
            extra_rows.append(
                {
                    "conversation_id": cid,
                    "title": f"HeavyTitle-{idx:02d}-" + ("T" * 500),
                    "project_id": "proj-1",
                    "step_count": 100 + idx,
                }
            )
            _write_transcript(
                self.app_data,
                cid,
                [
                    {
                        "step_index": 1,
                        "source": "MODEL",
                        "type": "PLANNER_RESPONSE",
                        "status": "DONE",
                        "content": f"Reply-{idx:02d} " + ('line\n"quoted"\n' * 200),
                    }
                ],
            )
        (self.app_data / "conversation_summaries.db").unlink()
        _create_host_db(self.app_data, extra_rows)

        # Also create a relay with a huge error string for each heavy target
        for cid in heavy_ids:
            r, _, _, _ = self.store.enqueue_relay(
                from_id=self.master,
                to_id=cid,
                from_project_id="proj-1",
                to_project_id="proj-1",
                cross_project=False,
                raw_message="heavy",
            )
            self.store.claim_outbound_sending(r["id"], 0, 1)
            self.store.mark_outbound_terminal(r["id"], "sending", "failed", error="E" * 500, release_occupancy=True)

        res = self.service.handle_peek_conversations(
            {
                "from_conversation_id": self.master,
                "conversation_ids": heavy_ids,
                "include_last_reply": True,
                "last_reply_max_chars": 2000,
            }
        )
        serialized = json.dumps(res, ensure_ascii=False)
        self.assertEqual(res["count"], 30)
        self.assertLessEqual(len(serialized), 24000)
        # Early targets still get real previews, later ones cleanly omitted once budget reached
        self.assertIn("preview", res["conversations"][0]["last_reply"])
        self.assertTrue(any(c["last_reply"].get("omitted") for c in res["conversations"]))

        # Base metadata itself exceeding 24000 chars (e.g. 30 x 800-char IDs) MUST fail closed with ValueError
        oversized_ids = [f"oversized-{i:02d}-" + ("x" * 787) for i in range(30)]
        with self.assertRaisesRegex(ValueError, "exceeds the response budget"):
            self.service.handle_peek_conversations(
                {
                    "from_conversation_id": self.master,
                    "conversation_ids": oversized_ids,
                    "include_last_reply": False,
                }
            )

    def test_legacy_v01_db_upgrade_and_idempotent_reinit(self) -> None:
        """Legacy v0.1 schema upgrades cleanly in one transaction, preserving historical rows and wire text."""
        legacy_db = self.root / "legacy_v01.db"
        con = sqlite3.connect(str(legacy_db))
        con.executescript(
            """
            CREATE TABLE relays (
                id TEXT PRIMARY KEY,
                request_id TEXT NOT NULL DEFAULT '',
                chain_id TEXT NOT NULL,
                parent_message_id TEXT NOT NULL DEFAULT '',
                hop_count INTEGER NOT NULL DEFAULT 1,
                from_id TEXT NOT NULL,
                to_id TEXT NOT NULL,
                from_project_id TEXT NOT NULL DEFAULT '',
                to_project_id TEXT NOT NULL DEFAULT '',
                cross_project INTEGER NOT NULL DEFAULT 0,
                as_user INTEGER NOT NULL DEFAULT 1,
                model TEXT NOT NULL DEFAULT '',
                title TEXT NOT NULL DEFAULT '',
                auto_reply INTEGER NOT NULL DEFAULT 1,
                timeout_sec INTEGER NOT NULL DEFAULT 600,
                callback_timeout_sec INTEGER NOT NULL DEFAULT 600,
                reply_max_chars INTEGER NOT NULL DEFAULT 4000,
                raw_message TEXT NOT NULL,
                outbound_marker TEXT NOT NULL,
                outbound_wire_text TEXT NOT NULL,
                callback_marker TEXT NOT NULL DEFAULT '',
                callback_wire_text TEXT NOT NULL DEFAULT '',
                baseline_step_index INTEGER NOT NULL DEFAULT -1,
                baseline_transcript_lines INTEGER NOT NULL DEFAULT 0,
                input_step_index INTEGER,
                reply_step_index INTEGER,
                reply_complete INTEGER NOT NULL DEFAULT 0,
                host_truncated INTEGER NOT NULL DEFAULT 0,
                inline_truncated INTEGER NOT NULL DEFAULT 0,
                reply_file TEXT NOT NULL DEFAULT '',
                reply_preview TEXT NOT NULL DEFAULT '',
                reply_model TEXT NOT NULL DEFAULT '',
                status TEXT NOT NULL,
                callback_status TEXT NOT NULL DEFAULT 'none',
                saw_running INTEGER NOT NULL DEFAULT 0,
                target_occupied INTEGER NOT NULL DEFAULT 0,
                send_attempted_ms INTEGER NOT NULL DEFAULT 0,
                accepted_ms INTEGER NOT NULL DEFAULT 0,
                completed_ms INTEGER NOT NULL DEFAULT 0,
                callback_attempted_ms INTEGER NOT NULL DEFAULT 0,
                callback_accepted_ms INTEGER NOT NULL DEFAULT 0,
                error TEXT NOT NULL DEFAULT '',
                created_ms INTEGER NOT NULL,
                updated_ms INTEGER NOT NULL
            );
            INSERT INTO relays (
                id, chain_id, from_id, to_id, raw_message, outbound_marker, outbound_wire_text,
                status, created_ms, updated_ms
            ) VALUES (
                'legacy001', 'chain001', '1111', '2222', 'old msg',
                '[agy-chat-control req=legacy001]', '[agy-chat-control req=legacy001]\nold msg',
                'completed', 1000, 2000
            );
            """
        )
        con.close()

        # First init upgrades schema; second init is idempotent
        store1 = RelayStore(legacy_db, self.root / "legacy_replies")
        store2 = RelayStore(legacy_db, self.root / "legacy_replies")
        row = store2.get_relay_internal("legacy001")
        self.assertIsNotNone(row)
        assert row is not None
        self.assertEqual(row["raw_message"], "old msg")
        self.assertEqual(row["outbound_wire_text"], "[agy-chat-control req=legacy001]\nold msg")
        self.assertEqual(row["callback_timeout_sec"], 600)
        self.assertIsNone(row["callback_retry_timeout_sec"])
        self.assertEqual(row["queue_timeout_sec"], 1800)
        self.assertEqual(row["require_completion_marker"], 0)
        self.assertEqual(row["callback_pending_since_ms"], 0)
        del store1


if __name__ == "__main__":
    unittest.main()
