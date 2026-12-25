"""v0.2.1 callback, queue diagnostics and atomic replacement regressions."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

for directory in (Path(__file__).resolve().parent.parent / "src", Path(__file__).resolve().parent):
    if str(directory) not in sys.path:
        sys.path.insert(0, str(directory))

from config import AgentApiCommand
import host_inspect
from mcp_server import RelayToolService
from relay_daemon import RelayDaemon
from store import RelayStore, format_callback_marker, format_outbound_marker
from test_relay import FakeClock, _create_host_db, _set_conv_status, _wait_in_flight_idle, _write_transcript
from test_v02_features import _sys_envelope


class ReplacementTests(unittest.TestCase):
    def setUp(self) -> None:
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.app_data = root / "app_data"
        self.app_data.mkdir()
        _create_host_db(self.app_data, [
            {"conversation_id": cid, "title": cid, "project_id": "p", "step_count": 5}
            for cid in ("master", "worker", "other")
        ])
        self.store = RelayStore(root / "relay.db", root / "replies")
        self.cmd = AgentApiCommand(exe="language_server.exe", prefix=("agentapi",))
        self.store.update_heartbeat(os.getpid(), self.cmd.exe)
        self.service = RelayToolService(self.store, app_data_dir=self.app_data, agentapi_cmd=self.cmd)

    def send(self, **options):
        return self.service.handle_send_to_conversation({
            "from_conversation_id": "master", "to_conversation_id": "worker",
            "message": "new task", **options,
        })

    def waiting(self, *, accepted_ms: int | None = None) -> str:
        rid = self.send(message="old task", require_completion_marker=True)["message_id"]
        self.assertIsNotNone(self.store.claim_outbound_sending(rid, 4, 1))
        self.assertTrue(self.store.mark_outbound_accepted(rid, True, ts_ms=accepted_ms))
        self.old_input = {
            "step_index": 5, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE",
            "content": f"<USER_REQUEST>\n{format_outbound_marker(rid)}\nold task\n</USER_REQUEST>",
        }
        self.path = _write_transcript(self.app_data, "worker", [self.old_input])
        return rid

    def test_blockers_show_only_safe_fields_in_order_and_exclude_self(self):
        now = FakeClock().get_wall_ms()
        with patch("store.now_ms", return_value=now - 20_000):
            old = self.waiting(accepted_ms=now - 12_000)
        with patch("store.now_ms", return_value=now):
            first = self.send()
            self.assertTrue(first["target_idle"])
            self.assertEqual(first["replace_waiting_message_id"], "")
            self.assertEqual(first["blocking_relays"], [{
                "message_id": old, "status": "waiting_reply", "require_completion_marker": True,
                "delivery_mode": "task", "target_occupied": True, "blocking_kind": "active_or_occupied", "age_sec": 12,
            }])
            self.assertTrue(self.store.cancel_relay("master", old)[0])
            second = self.send()
            self.assertEqual(second["queue_position"], 2)
            self.assertEqual(second["blocking_relays"], [
                {**first["blocking_relays"][0], "status": "cancelled"},
                {"message_id": first["message_id"], "status": "queued", "require_completion_marker": False,
                 "delivery_mode": "task", "target_occupied": False, "blocking_kind": "queued_ahead", "age_sec": 0},
            ])
        with patch("store.now_ms", return_value=now + 3_000):
            rejected = self.send(if_target_busy="reject")
            self.assertFalse(rejected["accepted"])
            self.assertTrue(rejected["target_idle"])
            self.assertCountEqual(rejected["busy_reasons"], ["relay_occupied", "relay_queued"])
            self.assertEqual([item["message_id"] for item in rejected["blocking_relays"]],
                             [old, first["message_id"], second["message_id"]])
            self.assertEqual([item["age_sec"] for item in rejected["blocking_relays"]], [15, 3, 3])
            self.assertEqual(len(self.store.list_relays("master")), 3)

    def test_other_caller_only_sees_generic_busy_reason(self):
        old = self.waiting()
        rejected = self.send(from_conversation_id="other", if_target_busy="reject")
        self.assertEqual(rejected["busy_reasons"], ["relay_occupied"])
        self.assertEqual(rejected["blocking_relays"], [])
        self.assertNotIn(old, json.dumps(rejected))
        queued = self.send(from_conversation_id="other")
        self.assertEqual(queued["busy_reasons"], ["relay_occupied"])
        self.assertEqual(queued["blocking_relays"], [])
        self.assertNotIn(old, json.dumps(queued))
        with self.assertRaises(ValueError):
            self.send(from_conversation_id="other", replace_waiting_message_id=old)
        self.assertEqual(self.store.get_relay_internal(old)["status"], "waiting_reply")

    def test_replacement_retains_occupancy_until_strict_drain_then_dispatches(self):
        old = self.waiting()
        new = self.send(replace_waiting_message_id=old)
        self.assertTrue(new["accepted"])
        self.assertEqual(new["status"], "queued")
        self.assertEqual(new["replace_waiting_message_id"], old)
        self.assertEqual(new["replaced_waiting_message_id"], old)
        self.assertEqual([b["message_id"] for b in new["blocking_relays"]], [old])
        self.assertEqual(new["blocking_relays"][0]["status"], "cancelled")
        previous = self.store.get_relay_internal(old)
        self.assertEqual(previous["error"], "cancelled_by_caller_replaced")
        self.assertEqual(previous["callback_status"], "none")
        self.assertEqual(previous["target_occupied"], 1)
        self.assertFalse(self.store.finalize_waiting_reply(old, new_status="completed"))
        public = self.service.handle_get_relay_status({
            "from_conversation_id": "master", "message_id": new["message_id"],
        })["relay"]
        self.assertEqual(public["replace_waiting_message_id"], old)

        calls = []
        def runner(argv, timeout):
            calls.append(argv[-1])
            output = {"response": {"sendMessage": {"recipientId": argv[-2], "content": argv[-1]}}}
            return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(output), stderr="")

        clock = FakeClock()
        daemon = RelayDaemon(self.store, self.cmd, app_data_dir=self.app_data, runner=runner,
                             clock=clock.get_mono, wall_ms=clock.get_wall_ms)
        self.addCleanup(daemon.close)
        _set_conv_status(self.app_data, "worker", host_inspect.IDLE_STATUS, not_fully_idle=1)
        daemon.tick()
        clock.advance(65)
        daemon.tick()
        self.assertEqual(self.store.get_relay_internal(old)["target_occupied"], 1)
        self.assertEqual(self.store.get_relay_internal(new["message_id"])["status"], "queued")
        _set_conv_status(self.app_data, "worker", host_inspect.IDLE_STATUS)
        daemon.tick()
        self.assertEqual(self.store.get_relay_internal(old)["target_occupied"], 1)
        clock.advance(1.1)
        daemon.tick()
        _wait_in_flight_idle(daemon)
        self.assertEqual(self.store.get_relay_internal(old)["target_occupied"], 0)
        current = self.store.get_relay_internal(new["message_id"])
        self.assertEqual(current["status"], "waiting_reply")
        self.assertEqual(calls, [current["outbound_wire_text"]])

    def test_replay_after_replacement_bypasses_preflight_but_checks_semantics(self):
        old = self.waiting()
        args = {"request_id": "retry-me", "replace_waiting_message_id": old}
        new = self.send(**args)
        self.path.unlink()
        _set_conv_status(self.app_data, "worker", host_inspect.RUNNING_STATUS)
        replay = self.send(**args)
        self.assertTrue(replay["deduplicated"])
        self.assertEqual(replay["message_id"], new["message_id"])
        self.assertFalse(replay["target_idle"])
        self.assertEqual([b["message_id"] for b in replay["blocking_relays"]], [old])
        for options in ({}, {"replace_waiting_message_id": "other-id"}):
            with self.subTest(options=options), self.assertRaisesRegex(ValueError, "request_id conflict"):
                self.send(request_id="retry-me", **options)
        self.assertEqual(len(self.store.list_relays("master")), 2)

    def test_matching_request_committed_between_duplicate_check_and_preflight(self):
        old = self.waiting()
        args = {"request_id": "concurrent", "replace_waiting_message_id": old}
        get_relay = self.store.get_relay
        winner = {}

        def read_after_commit(caller, message_id):
            with patch.object(self.store, "get_relay", get_relay):
                winner.update(self.send(**args))
            return get_relay(caller, message_id)

        with patch.object(self.store, "get_relay", side_effect=read_after_commit):
            replay = self.send(**args)
        self.assertTrue(replay["deduplicated"])
        self.assertEqual(replay["message_id"], winner["message_id"])
        self.assertEqual(len(self.store.list_relays("master")), 2)

    def test_stale_id_cannot_replace_a_later_waiting_request(self):
        old = self.waiting()
        self.assertTrue(self.store.finalize_waiting_reply(old, new_status="completed"))
        current = self.waiting()
        before = self.store.list_relays("master")
        for options in ({"replace_waiting_message_id": old},
                        {"replace_waiting_message_id": current, "to_conversation_id": "other"}):
            with self.subTest(options=options), self.assertRaises(ValueError):
                self.send(**options)
            self.assertEqual(self.store.list_relays("master"), before)

    def test_completion_between_preflight_and_enqueue_wins_without_inserting(self):
        old = self.waiting()
        def finish(*args, **kwargs):
            self.assertTrue(self.store.finalize_waiting_reply(old, new_status="completed"))
            return True, "ok", 5

        with patch.object(host_inspect, "verify_waiting_relay_safe_to_replace", side_effect=finish):
            with self.assertRaises(ValueError):
                self.send(replace_waiting_message_id=old)
        self.assertEqual(self.store.list_relays("master"), [self.store.get_relay_internal(old)])
        self.assertEqual(self.store.get_relay_internal(old)["status"], "completed")

    def test_failed_insert_rolls_back_the_cancellation(self):
        old = self.waiting()
        before = self.store.list_relays("master")
        with self.store._tx(write=True) as con:
            con.execute("""CREATE TRIGGER fail_insert BEFORE INSERT ON relays
                           BEGIN SELECT RAISE(ABORT, 'forced insert failure'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "forced insert failure"):
            self.send(replace_waiting_message_id=old)
        self.assertEqual(self.store.list_relays("master"), before)

    def test_store_enforces_owner_target_and_queue_policy_even_without_mcp_preflight(self):
        old = self.waiting()
        before = self.store.list_relays("master")
        for caller, target, policy in (("other", "worker", "queue"), ("master", "other", "queue"),
                                       ("master", "worker", "reject")):
            with self.subTest(caller=caller, target=target, policy=policy), self.assertRaises(ValueError):
                self.store.enqueue_relay(
                    from_id=caller, to_id=target, from_project_id="p", to_project_id="p",
                    cross_project=False, raw_message="new task", replace_waiting_message_id=old,
                    if_target_busy=policy,
                )
            self.assertEqual(self.store.list_relays("master"), before)
            self.assertEqual(self.store.list_relays("other"), [])

    def test_policy_parent_and_rate_failures_preserve_old_request(self):
        old = self.waiting()
        before = self.store.list_relays("master")
        self.assertFalse(self.send(if_target_busy="reject")["accepted"])
        with self.assertRaisesRegex(ValueError, "only supported"):
            self.send(replace_waiting_message_id=old, if_target_busy="reject")
        with self.assertRaisesRegex(ValueError, "parent_message_id"):
            self.send(replace_waiting_message_id=old, parent_message_id="missing")
        with patch.dict(os.environ, {"AGY_CHAT_CONTROL_RATE_LIMIT_MAX_SENDS": "1"}):
            with self.assertRaisesRegex(ValueError, "Rate limit exceeded"):
                self.send(replace_waiting_message_id=old)
        self.assertEqual(self.store.list_relays("master"), before)

    def test_busy_or_unverified_target_never_cancels_old_request(self):
        old = self.waiting()
        before = self.store.list_relays("master")
        for status, background in ((host_inspect.RUNNING_STATUS, 0), (host_inspect.IDLE_STATUS, 1)):
            _set_conv_status(self.app_data, "worker", status, not_fully_idle=background)
            with self.subTest(status=status), self.assertRaises(ValueError):
                self.send(replace_waiting_message_id=old)
            self.assertEqual(self.store.list_relays("master"), before)
        _set_conv_status(self.app_data, "worker", host_inspect.IDLE_STATUS)
        self.path.unlink()
        for reason, lines in (
            ("transcript_missing", None),
            ("transcript_corrupted", ["{broken", self.old_input]),
            ("transcript_step_regressed", [{"step_index": 3}]),
            ("outbound_marker_not_observed_in_transcript", [{**self.old_input, "step_index": 4}]),
            ("outbound_marker_not_observed_in_transcript", [{**self.old_input, "content": "unrelated"}]),
            ("unresolved_async_tasks", [self.old_input, {"step_index": 6, "type": "GENERIC", "status": "RUNNING"}]),
        ):
            if lines is not None:
                _write_transcript(self.app_data, "worker", lines)
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                self.send(replace_waiting_message_id=old)
            self.assertEqual(self.store.list_relays("master"), before)
        with patch.object(Path, "read_bytes", side_effect=PermissionError):
            with self.assertRaisesRegex(ValueError, "transcript_read_error"):
                self.send(replace_waiting_message_id=old)
        self.assertEqual(self.store.list_relays("master"), before)

    def test_recorded_input_still_requires_readable_transcript_and_resolved_tasks(self):
        old = self.waiting()
        self.store.record_input_step(old, 5)
        self.path.unlink()
        with self.assertRaisesRegex(ValueError, "transcript_missing"):
            self.send(replace_waiting_message_id=old)
        running = {"step_index": 6, "type": "GENERIC", "status": "RUNNING"}
        _write_transcript(self.app_data, "worker", [running])
        with self.assertRaisesRegex(ValueError, "unresolved_async_tasks"):
            self.send(replace_waiting_message_id=old)
        notice = {"step_index": 7, "source": "SYSTEM", "type": "SYSTEM_MESSAGE", "status": "DONE",
                  "content": _sys_envelope("worker/task-6", "Task finished with exit code 0")}
        _write_transcript(self.app_data, "worker", [running, notice])
        self.assertTrue(self.send(replace_waiting_message_id=old)["accepted"])

    def test_v020_migration_preserves_history_and_reinitializes_idempotently(self):
        old = self.waiting()
        before = self.store.get_relay_internal(old)
        with self.store._tx(write=True) as con:
            con.execute("ALTER TABLE relays DROP COLUMN replace_waiting_message_id")
        for _ in range(2):
            reopened = RelayStore(self.store.db_path, self.store.replies_dir)
            self.assertEqual(reopened.get_relay_internal(old), before)
            self.assertEqual(reopened.get_relay_internal(old)["replace_waiting_message_id"], "")
        self.assertTrue(self.send(replace_waiting_message_id=old)["accepted"])

    def test_replay_excludes_queued_messages_behind_current_request(self):
        old = self.waiting()
        r1 = self.send(request_id="q-r1", message="task 1")
        r2 = self.send(request_id="q-r2", message="task 2")
        r3 = self.send(request_id="q-r3", message="task 3")
        self.assertEqual(r1["queue_position"], 1)
        self.assertEqual(r2["queue_position"], 2)
        self.assertEqual(r3["queue_position"], 3)

        # Replay R1 (head of queue): R2 & R3 are BEHIND R1 and must NOT appear as queued_ahead!
        replay_r1 = self.send(request_id="q-r1", message="task 1")
        self.assertTrue(replay_r1["deduplicated"])
        self.assertEqual(replay_r1["queue_position"], 1)
        self.assertEqual([b["message_id"] for b in replay_r1["blocking_relays"]], [old])
        self.assertEqual(replay_r1["busy_reasons"], ["relay_occupied"])

        # Replay R2 (middle of queue): sees old + R1 ahead, NOT R3 behind!
        replay_r2 = self.send(request_id="q-r2", message="task 2")
        self.assertTrue(replay_r2["deduplicated"])
        self.assertEqual(replay_r2["queue_position"], 2)
        self.assertEqual([b["message_id"] for b in replay_r2["blocking_relays"]], [old, r1["message_id"]])
        self.assertCountEqual(replay_r2["busy_reasons"], ["relay_occupied", "relay_queued"])

    def test_replay_of_completed_request_has_no_current_blockers(self):
        first = self.send(request_id="done-req", message="finished task")
        self.assertIsNotNone(self.store.claim_outbound_sending(first["message_id"], 4, 1))
        self.assertTrue(self.store.mark_outbound_accepted(first["message_id"], True))
        self.assertTrue(self.store.finalize_waiting_reply(first["message_id"], new_status="completed"))
        # Start a new unrelated task occupying the target
        _active = self.waiting()
        replay = self.send(request_id="done-req", message="finished task")
        self.assertTrue(replay["deduplicated"])
        self.assertEqual(replay["status"], "completed")
        self.assertEqual(replay["blocking_relays"], [])
        self.assertEqual(replay["busy_reasons"], [])

    def test_same_millisecond_queue_order_uses_rowid(self):
        same_ts = FakeClock().get_wall_ms()
        with patch("store.now_ms", return_value=same_ts):
            r1 = self.send(request_id="same-ms-1", message="m1")
            r2 = self.send(request_id="same-ms-2", message="m2")
            r3 = self.send(request_id="same-ms-3", message="m3")
            replay_r1 = self.send(request_id="same-ms-1", message="m1")
            replay_r2 = self.send(request_id="same-ms-2", message="m2")
            replay_r3 = self.send(request_id="same-ms-3", message="m3")
        self.assertEqual(replay_r1["blocking_relays"], [])
        self.assertEqual([b["message_id"] for b in replay_r2["blocking_relays"]], [r1["message_id"]])
        self.assertEqual(
            [b["message_id"] for b in replay_r3["blocking_relays"]],
            [r1["message_id"], r2["message_id"]],
        )

    def test_replacement_rejects_regression_below_recorded_input_step(self):
        rid = self.send(message="old task", require_completion_marker=True)["message_id"]
        self.assertIsNotNone(self.store.claim_outbound_sending(rid, 100, 1))
        self.assertTrue(self.store.mark_outbound_accepted(rid, True))
        self.store.record_input_step(rid, 105)
        # Transcript regressed to step 102 (still >= baseline 100, but < recorded input_step_index 105!)
        _write_transcript(self.app_data, "worker", [{"step_index": 102, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "old"}])
        before = self.store.list_relays("master")
        with self.assertRaisesRegex(ValueError, "transcript_step_regressed"):
            self.send(replace_waiting_message_id=rid)
        self.assertEqual(self.store.list_relays("master"), before)

    def test_recorded_input_with_empty_transcript_cannot_replace(self):
        rid = self.send(message="old task", require_completion_marker=True)["message_id"]
        self.assertIsNotNone(self.store.claim_outbound_sending(rid, -1, 0))
        self.assertTrue(self.store.mark_outbound_accepted(rid, True))
        self.store.record_input_step(rid, 1)
        _write_transcript(self.app_data, "worker", [])
        before = self.store.list_relays("master")
        with self.assertRaisesRegex(ValueError, "transcript_step_regressed"):
            self.send(replace_waiting_message_id=rid)
        self.assertEqual(self.store.list_relays("master"), before)

    def test_replaced_target_retains_occupancy_if_transcript_regresses_before_drain(self):
        rid = self.send(message="old task", require_completion_marker=True)["message_id"]
        self.assertIsNotNone(self.store.claim_outbound_sending(rid, 100, 1))
        self.assertTrue(self.store.mark_outbound_accepted(rid, True))
        self.store.record_input_step(rid, 105)
        _write_transcript(self.app_data, "worker", [
            {"step_index": 105, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE",
             "content": f"<USER_REQUEST>\n{format_outbound_marker(rid)}\nold task\n</USER_REQUEST>"},
        ])
        new = self.send(replace_waiting_message_id=rid)
        self.assertTrue(new["accepted"])
        # Transcript regresses below recorded input_step_index=105 BEFORE daemon drains!
        _write_transcript(self.app_data, "worker", [
            {"step_index": 102, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "stale"},
        ])
        clock = FakeClock()
        daemon = RelayDaemon(self.store, self.cmd, app_data_dir=self.app_data,
                             clock=clock.get_mono, wall_ms=clock.get_wall_ms)
        self.addCleanup(daemon.close)
        daemon.tick()
        clock.advance(120)
        daemon.tick()
        clock.advance(5)
        daemon.tick()
        # Must fail closed and retain occupancy even past 60s fallback!
        self.assertEqual(self.store.get_relay_internal(rid)["target_occupied"], 1)
        self.assertEqual(self.store.get_relay_internal(new["message_id"])["status"], "queued")

    def test_marker_only_replacement_retains_input_evidence_across_regression(self):
        rid = self.send(message="old task", require_completion_marker=True)["message_id"]
        self.assertIsNotNone(self.store.claim_outbound_sending(rid, 100, 1))
        self.assertTrue(self.store.mark_outbound_accepted(rid, True))
        # DB input_step_index is STILL NULL (daemon hasn't polled yet), only transcript has marker at step 105!
        self.assertIsNone(self.store.get_relay_internal(rid)["input_step_index"])
        _write_transcript(self.app_data, "worker", [
            {"step_index": 105, "source": "USER_EXPLICIT", "type": "USER_INPUT", "status": "DONE",
             "content": f"<USER_REQUEST>\n{format_outbound_marker(rid)}\nold task\n</USER_REQUEST>"},
        ])
        new = self.send(replace_waiting_message_id=rid)
        self.assertTrue(new["accepted"])
        # Replacement transaction MUST have persisted observed input_step_index=105 on the cancelled relay!
        self.assertEqual(self.store.get_relay_internal(rid)["input_step_index"], 105)

        # Transcript now regresses to 102 (>= baseline 100, < persisted input_step_index 105) before drain!
        _write_transcript(self.app_data, "worker", [
            {"step_index": 102, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE", "content": "stale"},
        ])
        clock = FakeClock()
        daemon = RelayDaemon(self.store, self.cmd, app_data_dir=self.app_data,
                             clock=clock.get_mono, wall_ms=clock.get_wall_ms)
        self.addCleanup(daemon.close)
        daemon.tick()
        clock.advance(120)
        daemon.tick()
        clock.advance(5)
        daemon.tick()
        self.assertEqual(self.store.get_relay_internal(rid)["target_occupied"], 1)
        self.assertEqual(self.store.get_relay_internal(new["message_id"])["status"], "queued")


class RelayDaemonCase(unittest.TestCase):
    extra_recipients = ()

    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.workers = [f"worker-{i}" for i in range(16)]
        _create_host_db(self.root, [
            {"conversation_id": cid, "project_id": "p", "title": cid}
            for cid in ["M", "A", *self.workers, *self.extra_recipients]
        ])
        self.store = RelayStore(self.root / "relay.db", self.root / "replies")
        self.clock = FakeClock()
        self.sent = []

        def send(argv, timeout):
            self.sent.append((argv[-2], argv[-1]))
            payload = {"response": {"sendMessage": {"recipientId": argv[-2], "content": argv[-1]}}}
            return subprocess.CompletedProcess(argv, 0, stdout=json.dumps(payload), stderr="")

        self.daemon = RelayDaemon(
            self.store, AgentApiCommand(exe="test", prefix=()), runner=send,
            app_data_dir=self.root, events_dir=self.root, clock=self.clock.get_mono,
            wall_ms=self.clock.get_wall_ms,
        )
        self.addCleanup(self.daemon.close)
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS, not_fully_idle=1)

    def tick(self, seconds=0):
        self.clock.advance(seconds)
        self.daemon.tick()
        _wait_in_flight_idle(self.daemon)

    def enqueue(self, sender, recipient):
        row, *_ = self.store.enqueue_relay(
            from_id=sender, to_id=recipient, from_project_id="p", to_project_id="p",
            cross_project=False, raw_message="work", auto_reply=True, ts_ms=self.clock.get_wall_ms(),
        )
        return row["id"]

    def accept(self, rid):
        now = self.clock.get_wall_ms()
        self.assertIsNotNone(self.store.claim_outbound_sending(rid, -1, 0, ts_ms=now))
        self.assertTrue(self.store.mark_outbound_accepted(rid, True, ts_ms=now))

    def pending(self, worker=0):
        rid = self.enqueue("M", self.workers[worker])
        self.accept(rid)
        self.store.finalize_waiting_reply(
            rid, new_status="completed", reply_preview="done", reply_complete=True,
            ts_ms=self.clock.get_wall_ms(),
        )
        return rid

    def step(self, index, kind, content, **extra):
        source = {"PLANNER_RESPONSE": "MODEL", "USER_INPUT": "USER_EXPLICIT"}.get(kind, "SYSTEM")
        return dict(step_index=index, type=kind, source=source, content=content, status="DONE") | extra

    def callback(self, rid, index=0):
        return self.step(index, "SYSTEM_MESSAGE", _sys_envelope("system", format_callback_marker(rid) + "\nok"))


class CallbackTests(RelayDaemonCase):
    def test_16_callbacks_serial_with_persistent_schedule_and_competing_outbound(self):
        ids = [self.pending(i) for i in range(16)]
        queued = self.enqueue("A", "M")
        entries = [self.step(0, "GENERIC", "schedule", status="RUNNING")]
        _write_transcript(self.root, "M", entries)
        self.tick()
        self.tick(0.5)
        self.assertFalse(self.sent)
        self.tick(0.4)
        for i, rid in enumerate(ids):
            with self.subTest(index=i):
                self.assertEqual(len(self.sent), i + 1)
                row = self.store.get_relay_internal(rid)
                self.assertEqual(row["callback_status"], "accepted")
                self.assertEqual(self.sent[i], ("M", row["callback_wire_text"]))
                self.assertEqual([r["id"] for r in self.store.get_occupied_callbacks()], [rid])
                self.assertEqual(row["callback_saw_running"], 0)
                self.assertEqual(self.store.get_relay_internal(queued)["status"], "queued")
                n = len(entries)
                entries.extend([
                    self.step(n, "SYSTEM_MESSAGE", _sys_envelope("system", self.sent[i][1])),
                    self.step(n + 1, "GENERIC", "schedule", status="RUNNING"),
                    self.step(n + 2, "PLANNER_RESPONSE", "scheduled"),
                ])
                _write_transcript(self.root, "M", entries)
                self.tick(0.6)
                self.assertEqual(len(self.sent), i + 1)
                self.assertTrue(self.store.get_relay_internal(rid)["callback_occupied"])
                self.tick(0.5)
                self.assertFalse(self.store.get_relay_internal(rid)["callback_occupied"])
        self.tick(65)
        self.assertEqual(len(self.sent), 16)
        self.assertFalse(self.store.is_recipient_occupied("M"))
        self.assertFalse(self.store.get_pending_callbacks())

    def test_real_running_blocks_dispatch_and_drain_past_fallback(self):
        a, b = self.pending(), self.pending(1)
        _set_conv_status(self.root, "M", host_inspect.RUNNING_STATUS)
        self.tick()
        self.tick(65)
        self.assertFalse(self.sent)
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS, 1)
        self.tick()
        self.tick(1)
        _set_conv_status(self.root, "M", host_inspect.RUNNING_STATUS)
        self.tick()
        self.tick(65)
        self.assertTrue(self.store.get_relay_internal(a)["callback_occupied"])
        self.assertEqual(self.store.get_relay_internal(b)["callback_status"], "pending")
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS, 1)
        self.tick()
        self.assertEqual(len(self.sent), 1)
        self.tick(1.1)
        self.assertFalse(self.store.get_relay_internal(a)["callback_occupied"])
        self.assertEqual(self.store.get_relay_internal(b)["callback_status"], "accepted")

    def test_only_unique_callback_with_final_answer_inside_its_window_releases(self):
        rid = self.pending()
        self.tick()
        self.tick(1)
        marker = self.callback(rid)
        answer = self.step(1, "PLANNER_RESPONSE", "done")
        tool = self.step(1, "PLANNER_RESPONSE", "working", tool_calls=[{"name": "run"}])
        human = self.step(1, "USER_INPUT", "X")
        reply = self.step(2, "PLANNER_RESPONSE", "reply")
        for entries in (
            [marker], [marker, tool], [marker, human, reply],
            [marker, self.step(1, "SYSTEM_MESSAGE", "unknown input"), reply],
            [marker, self.callback(rid, 1), reply],
            [marker, answer, tool | {"step_index": 2}],
            [marker, answer, self.step(2, "GENERIC", "busy", status="RUNNING")],
            [marker, "broken", reply],
        ):
            with self.subTest(entries=entries):
                _write_transcript(self.root, "M", entries)
                self.tick(2)
                row = self.store.get_relay_internal(rid)
                self.assertEqual((row["callback_occupied"], row["callback_saw_running"]), (1, 0))
        _write_transcript(self.root, "M", [marker, answer, human | {"step_index": 2}])
        self.tick()
        self.assertFalse(self.store.is_recipient_occupied("M"))

    def test_host_read_error_cannot_count_toward_callback_idle(self):
        rid = self.pending()
        self.tick()
        self.tick(1)
        _write_transcript(self.root, "M", [self.callback(rid), self.step(1, "PLANNER_RESPONSE", "ok")])
        with patch.object(host_inspect, "lookup_conversation",
                          return_value=host_inspect.HostLookupResult(state="read_error")):
            self.tick(65)
        self.assertTrue(self.store.is_recipient_occupied("M"))
        self.tick()
        self.assertTrue(self.store.is_recipient_occupied("M"))
        self.tick(1.1)
        self.assertFalse(self.store.is_recipient_occupied("M"))

    def test_recovered_outbound_requires_fresh_strict_idle_before_drain(self):
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS)
        row, *_ = self.store.enqueue_relay(
            from_id="A", to_id="M", from_project_id="p", to_project_id="p",
            cross_project=False, raw_message="notice", auto_reply=False, ts_ms=self.clock.get_wall_ms(),
        )
        self.tick()
        self.assertIsNotNone(self.store.claim_outbound_sending(row["id"], -1, 0, ts_ms=self.clock.get_wall_ms()))
        _write_transcript(self.root, "M", [self.step(0, "USER_INPUT", row["outbound_wire_text"])])
        self.tick(2)
        self.assertTrue(self.store.is_recipient_occupied("M"))
        self.tick(1.1)
        self.assertFalse(self.store.is_recipient_occupied("M"))

    def test_recovery_restarts_idle_for_accepted_and_unknown(self):
        for worker, status in enumerate(("accepted", "unknown")):
            rid = self.pending(worker)
            marker = format_callback_marker(rid)
            self.store.claim_callback_sending(
                rid, marker, marker, -1, ts_ms=self.clock.get_wall_ms()
            )
            if status == "accepted":
                _write_transcript(self.root, "M", [self.callback(rid), self.step(1, "PLANNER_RESPONSE", "ok")])
            self.daemon._reactive_idle_since["M"] = self.clock.get_mono()
            self.tick(65)
            row = self.store.get_relay_internal(rid)
            self.assertEqual((row["callback_status"], row["callback_occupied"]), (status, 1))
            with patch.object(self.daemon, "_log") as log:
                self.tick(1.1)
            row = self.store.get_relay_internal(rid)
            self.assertEqual((row["callback_status"], row["callback_occupied"]), (status, 0))
            if status == "unknown":
                self.assertFalse(self.store.retry_callback("M", rid)[0])
                for field in (rid, "callback_status=unknown", "age_ms=", "reason=fallback"):
                    self.assertIn(field, log.call_args.args[0])

    def test_nested_waiting_target_blocks_callback_and_new_outbound(self):
        old = self.enqueue("A", "M")
        self.accept(old)
        cb = self.pending()
        new = self.enqueue("A", "M")
        row = self.store.get_relay_internal(old)
        request = self.step(0, "USER_INPUT", row["outbound_wire_text"])
        answer = self.step(1, "PLANNER_RESPONSE", "done")
        _write_transcript(self.root, "M", [request, answer])
        self.tick()
        self.tick(65)
        self.assertEqual(self.store.get_relay_internal(old)["status"], "waiting_reply")
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS)
        # A must not consume its own ambiguity notification during this lock test.
        _set_conv_status(self.root, "A", host_inspect.RUNNING_STATUS)
        _write_transcript(self.root, "M", [request, "broken", answer])
        self.tick()
        self.tick(65)
        row = self.store.get_relay_internal(old)
        self.assertEqual((row["status"], row["target_occupied"]), ("ambiguous", 1))
        self.assertEqual(self.store.get_relay_internal(cb)["callback_status"], "pending")
        self.assertEqual(self.store.get_relay_internal(new)["status"], "queued")
        self.assertFalse(self.sent)

