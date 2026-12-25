"""v0.2.2 delivery modes, occupancy and three-tier orchestration regressions."""
from __future__ import annotations

import json
import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch

for directory in (Path(__file__).resolve().parent.parent / "src", Path(__file__).resolve().parent):
    if str(directory) not in sys.path:
        sys.path.insert(0, str(directory))

from config import AgentApiCommand
import host_inspect
from mcp_server import RelayToolService, TOOLS_SCHEMA
from store import RelayStore, format_callback_marker
from test_relay import _create_host_db, _set_conv_status, _write_transcript
from test_v02_features import _sys_envelope
from test_v021_features import RelayDaemonCase


class DeliveryModeTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.app_data = Path(tmp.name)
        _create_host_db(self.app_data, [
            {"conversation_id": cid, "project_id": "secret" if cid == "hidden" else "p"}
            for cid in ("caller", "target", "other", "hidden")
        ])
        self.store = RelayStore(self.app_data / "relay.db", self.app_data / "replies")
        cmd = AgentApiCommand(exe="language_server.exe", prefix=("agentapi",))
        self.store.update_heartbeat(os.getpid(), cmd.exe)
        self.service = RelayToolService(self.store, app_data_dir=self.app_data, agentapi_cmd=cmd)

    def send(self, **options):
        return self.service.handle_send_to_conversation({
            "from_conversation_id": "caller", "to_conversation_id": "target",
            "message": "phase update", **options,
        })

    def notify(self, **options):
        return self.send(delivery_mode="notify", auto_reply=False, **options)

    def test_schema_defaults_and_notification_title(self):
        schema = next(t for t in TOOLS_SCHEMA if t["name"] == "send_to_conversation")
        props = schema["inputSchema"]["properties"]
        self.assertEqual(props["delivery_mode"]["default"], "task")
        self.assertCountEqual(props["delivery_mode"]["enum"], ["task", "notify"])
        self.assertNotIn("default", props["as_user"])
        task = self.send()
        self.assertEqual(task["delivery_mode"], "task")
        self.assertTrue(task["as_user"])
        event = self.notify(title="Phase 2", parent_message_id=task["message_id"],
                            request_id="report", queue_timeout_sec=120)
        self.assertFalse(event["as_user"])
        self.assertEqual(event["delivery_mode"], "notify")
        self.assertEqual(self.store.get_relay_internal(event["message_id"])["title"], "Phase 2")
        public = self.service.handle_get_relay_status({
            "from_conversation_id": "caller", "message_id": event["message_id"],
        })["relay"]
        self.assertEqual(public["delivery_mode"], "notify")

    def test_store_defaults_message_identity_by_mode(self):
        for mode, expected in (("task", True), ("notify", False)):
            row, *_ = self.store.enqueue_relay(
                from_id="caller", to_id="target", from_project_id="p", to_project_id="p",
                cross_project=False, raw_message="update", delivery_mode=mode, auto_reply=False,
            )
            self.assertEqual(row["as_user"], expected)

    def test_invalid_notifications_rejected_by_service_and_store(self):
        for invalid in ({"delivery_mode": "other"}, {"delivery_mode": ""}, {"auto_reply": True},
                        {"as_user": True}, {"model": "model"}, {"require_completion_marker": True},
                        {"replace_waiting_message_id": "old"}):
            options = {"delivery_mode": "notify", "as_user": False, "auto_reply": False, **invalid}
            with self.subTest(invalid=invalid):
                with self.assertRaises(ValueError):
                    self.send(**options)
                with self.assertRaises(ValueError):
                    self.store.enqueue_relay(from_id="caller", to_id="target", from_project_id="p",
                                             to_project_id="p", cross_project=False, raw_message="m", **options)
        self.assertEqual(self.store.list_relays("caller"), [])

    def test_v021_migration_preserves_history_occupancy_and_request_identity(self):
        args = {"request_id": "legacy", "as_user": False, "auto_reply": False}
        delivered = self.send(**args)["message_id"]
        self.store.claim_outbound_sending(delivered, 1, 1)
        self.assertTrue(self.store.mark_outbound_accepted(delivered, False))
        queued = self.send()["message_id"]
        # Recreate v0.2.1 with real queued and occupied rows, omitting the new column.
        with self.store._tx(write=True) as con:
            con.execute("ALTER TABLE relays DROP COLUMN delivery_mode")
        for _ in range(2):
            reopened = RelayStore(self.store.db_path, self.store.replies_dir)
            for rid, status, occupied in ((delivered, "delivered", 1), (queued, "queued", 0)):
                row = reopened.get_relay_internal(rid)
                self.assertEqual((row["delivery_mode"], row["status"], row["target_occupied"]),
                                 ("task", status, occupied))
        for overrides in ({}, {"delivery_mode": "task"}):
            replay = self.send(**args, **overrides)
            self.assertTrue(replay["deduplicated"])
            self.assertEqual(replay["message_id"], delivered)
        with self.assertRaisesRegex(ValueError, "request_id conflict"):
            self.send(**args, delivery_mode="notify")
        self.notify(request_id="event")
        with self.assertRaisesRegex(ValueError, "request_id conflict"):
            self.send(request_id="event", as_user=False, auto_reply=False)

    def test_notify_reject_distinguishes_watchdog_running_and_other_states(self):
        for status, reason in ((host_inspect.RUNNING_STATUS, "host_running"), ("PAUSED", "host_not_idle")):
            _set_conv_status(self.app_data, "target", status, not_fully_idle=1)
            rejected = self.notify(if_target_busy="reject")
            self.assertFalse(rejected["accepted"])
            self.assertEqual(rejected["busy_reasons"], [reason])
            self.assertTrue(rejected["not_fully_idle"])
            self.assertEqual(rejected["delivery_mode"], "notify")
        _set_conv_status(self.app_data, "target", host_inspect.IDLE_STATUS, not_fully_idle=1)
        self.assertEqual(self.send(if_target_busy="reject")["busy_reasons"], ["host_not_fully_idle"])
        accepted = self.notify(if_target_busy="reject")
        self.assertTrue(accepted["accepted"])
        self.assertFalse(accepted["target_idle"])
        self.assertTrue(accepted["not_fully_idle"])
        self.assertEqual(accepted["busy_reasons"], [])

    def test_notify_reject_only_discloses_callers_own_blockers(self):
        rid = self.notify()["message_id"]
        for reason in ("relay_queued", "relay_occupied"):
            if reason == "relay_occupied":
                self.assertIsNotNone(self.store.claim_outbound_sending(rid, 1, 1))
            own = self.notify(if_target_busy="reject")
            self.assertFalse(own["accepted"])
            self.assertEqual(own["busy_reasons"], [reason])
            self.assertEqual([(b["message_id"], b["delivery_mode"]) for b in own["blocking_relays"]],
                             [(rid, "notify")])
            other = self.notify(if_target_busy="reject", from_conversation_id="other")
            self.assertFalse(other["accepted"])
            self.assertEqual(other["busy_reasons"], [reason])
            self.assertEqual(other["blocking_relays"], [])
            self.assertNotIn(rid, json.dumps(other))

    def test_peek_batches_authorized_occupancy_without_transcript_reads(self):
        self.assertEqual(self.store.get_occupied_recipients([]), set())
        rid = self.notify()["message_id"]
        hidden = self.notify(to_conversation_id="hidden", allow_cross_project=True)["message_id"]
        self.store.claim_outbound_sending(hidden, 1, 1)
        with patch.object(self.store, "get_occupied_recipients",
                          wraps=self.store.get_occupied_recipients) as occupied, \
             patch.object(host_inspect, "get_transcript_paths", side_effect=AssertionError("transcript I/O")):
            items = self.service.handle_peek_conversations({
                "from_conversation_id": "caller", "conversation_ids": ["target", "hidden", "other"],
                "include_last_reply": False,
            })["conversations"]
            occupied.assert_called_once_with(["target", "other"])
        self.assertFalse(items[0]["relay_occupied"])
        self.assertEqual(items[0]["latest_relay"]["delivery_mode"], "notify")
        self.assertNotIn("last_reply", items[0])
        self.assertEqual(items[1], {"conversation_id": "hidden", "ok": False, "error": "unavailable"})
        self.assertFalse(items[2]["relay_occupied"])
        self.assertIsNone(items[2]["latest_relay"])

        def peek():
            return self.service.handle_peek_conversations({
                "from_conversation_id": "other", "conversation_ids": ["target", "caller"],
                "include_last_reply": False,
            })["conversations"]

        self.store.claim_outbound_sending(rid, 1, 1)
        self.assertTrue(peek()[0]["relay_occupied"])
        self.store.mark_outbound_accepted(rid, False)
        self.assertTrue(peek()[0]["relay_occupied"])
        self.assertIsNone(peek()[0]["latest_relay"])
        self.store.release_target_occupancy(rid)
        task = self.send()["message_id"]
        self.store.claim_outbound_sending(task, 1, 1)
        self.store.mark_outbound_accepted(task, True)
        self.assertTrue(peek()[0]["relay_occupied"])
        self.store.finalize_waiting_reply(task, new_status="completed")
        self.store.claim_callback_sending(task, format_callback_marker(task), "callback")
        self.assertEqual([i["relay_occupied"] for i in peek()], [False, True])
        self.store.mark_callback_result(task, "sending", "accepted", keep_occupied=True)
        self.assertTrue(peek()[1]["relay_occupied"])
        self.store.release_callback_occupancy(task)
        self.assertFalse(peek()[1]["relay_occupied"])

    def test_peek_budget_includes_mode_and_occupancy_for_30_notifications(self):
        ids = [f"lead-{i:032d}" for i in range(30)]
        (self.app_data / "conversation_summaries.db").unlink()
        _create_host_db(self.app_data, [{"conversation_id": cid, "title": "T" * 300}
                                         for cid in ["caller", *ids]])
        for cid in ids:
            _write_transcript(self.app_data, cid, [{
                "step_index": 1, "source": "MODEL", "type": "PLANNER_RESPONSE", "status": "DONE",
                "content": 'long\n"reply"' * 300,
            }])
            rid = self.notify(to_conversation_id=cid)["message_id"]
            self.store.claim_outbound_sending(rid, 1, 1)
            self.store.mark_outbound_terminal(rid, "sending", "failed", error="E" * 500, release_occupancy=True)
        result = self.service.handle_peek_conversations({
            "from_conversation_id": "caller", "conversation_ids": ids, "last_reply_max_chars": 2000,
        })
        self.assertLessEqual(len(json.dumps(result, ensure_ascii=False)), 24000)
        self.assertEqual(len(result["conversations"]), 30)
        for item in result["conversations"]:
            self.assertFalse(item["relay_occupied"])
            self.assertEqual(item["latest_relay"]["delivery_mode"], "notify")
        self.assertIn("preview", result["conversations"][0]["last_reply"])

    def test_pair_rate_limit_spans_modes(self):
        with patch.dict(os.environ, {"AGY_CHAT_CONTROL_RATE_LIMIT_MAX_SENDS": "2"}):
            self.send()
            self.notify()
            for send in (self.send, self.notify):
                with self.assertRaisesRegex(ValueError, "Rate limit exceeded"):
                    send()
            self.assertTrue(self.notify(to_conversation_id="other")["accepted"])


class NotifyDeliveryTests(RelayDaemonCase):
    def outbound(self, sender="A", mode="notify"):
        row, *_ = self.store.enqueue_relay(
            from_id=sender, to_id="M", from_project_id="p", to_project_id="p",
            cross_project=False, raw_message="update", delivery_mode=mode,
            auto_reply=False, as_user=False, queue_timeout_sec=7200, ts_ms=self.clock.get_wall_ms(),
        )
        return row

    def message(self, row, index=0):
        return self.step(index, "SYSTEM_MESSAGE", _sys_envelope("system", row["outbound_wire_text"]))

    def claim(self, row):
        self.assertIsNotNone(self.store.claim_outbound_sending(
            row["id"], -1, 0, ts_ms=self.clock.get_wall_ms()
        ))

    def current(self, row):
        return self.store.get_relay_internal(row["id"])

    def test_running_blocks_notify_then_watchdog_allows_only_notify_after_debounce(self):
        _set_conv_status(self.root, "M", host_inspect.RUNNING_STATUS)
        notice = self.outbound()
        task = self.outbound(mode="task")
        self.tick()
        self.tick(120)
        self.assertEqual(self.current(notice)["status"], "queued")
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS, 1)
        self.tick()
        self.tick(0.5)
        self.assertFalse(self.sent)
        self.tick(0.4)
        self.assertEqual(self.sent, [("M", notice["outbound_wire_text"])])
        self.assertEqual(self.current(notice)["status"], "delivered")
        _write_transcript(self.root, "M", [
            self.message(notice), self.step(1, "GENERIC", "schedule", status="RUNNING"),
            self.step(2, "PLANNER_RESPONSE", "scheduled"),
        ])
        self.tick(1.1)
        self.assertFalse(self.store.is_recipient_occupied("M"))
        self.tick(5)
        self.assertEqual(self.current(task)["status"], "queued")
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS)
        self.tick()
        self.tick(0.5)
        self.assertEqual(len(self.sent), 1)
        self.tick(0.4)
        self.assertEqual(self.sent[-1], ("M", task["outbound_wire_text"]))

    def test_task_head_blocks_notify_and_retains_lock_for_long_background_work(self):
        task = self.outbound(mode="task")
        notice = self.outbound()
        self.tick()
        self.tick(5)
        self.assertFalse(self.sent)
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS)
        self.tick()
        self.tick(1)
        self.assertEqual(self.sent, [("M", task["outbound_wire_text"])])
        _write_transcript(self.root, "M", [
            self.message(task), self.step(1, "GENERIC", "backtest", status="RUNNING"),
            self.step(2, "PLANNER_RESPONSE", "started"),
        ])
        self.tick()
        self.tick(100)
        self.assertEqual(self.current(notice)["status"], "queued")
        self.tick(5649)
        self.assertTrue(self.current(task)["target_occupied"])
        self.assertEqual(self.current(notice)["status"], "queued")
        self.assertEqual(len(self.sent), 1)

    def test_task_corrupt_or_regressed_transcript_fails_closed_past_fallback(self):
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS)
        task = self.outbound(mode="task")
        self.tick()
        self.tick(1)
        before = self.step(0, "GENERIC", "before")
        marker = self.message(task, 1)
        _write_transcript(self.root, "M", [before, marker])
        self.tick()
        self.assertEqual(self.current(task)["input_step_index"], 1)
        for entries in ([before, "broken", marker], [before]):
            with self.subTest(entries=entries):
                _write_transcript(self.root, "M", entries)
                self.tick(65)
                self.tick(2)
                self.assertTrue(self.current(task)["target_occupied"])

    def test_recovered_input_index_does_not_prove_consumption_without_attributed_answer(self):
        row = self.outbound()
        self.claim(row)
        marker = self.message(row)
        _write_transcript(self.root, "M", [marker])
        self.tick()
        recovered = self.current(row)
        self.assertEqual((recovered["status"], recovered["input_step_index"]), ("delivered", 0))
        answer = self.step(2, "PLANNER_RESPONSE", "done")
        for entries in (
            [marker],
            [marker, self.step(1, "PLANNER_RESPONSE", "working", tool_calls=[{"name": "run"}])],
            [marker, self.step(1, "USER_INPUT", "human"), answer],
            [marker, self.step(1, "SYSTEM_MESSAGE", "unknown"), answer],
            [marker, self.message(row, 1), answer],
            [marker, "broken", answer],
        ):
            with self.subTest(entries=entries):
                _write_transcript(self.root, "M", entries)
                self.tick(2)
                current = self.current(row)
                self.assertEqual((current["target_occupied"], current["saw_running"]), (1, 0))
        _write_transcript(self.root, "M", [marker, self.step(1, "PLANNER_RESPONSE", "ok")])
        self.tick()
        self.assertFalse(self.store.is_recipient_occupied("M"))
        self.assertFalse(self.sent)

    def test_event_recovery_then_real_running_releases_without_transcript_scan(self):
        row = self.outbound()
        self.claim(row)
        event = {"payload": {"sendMessage": {"recipientId": "M", "content": row["outbound_wire_text"]}}}
        (self.root / "evt.json").write_text(json.dumps(event), encoding="utf-8")
        self.tick()
        self.assertEqual(self.current(row)["status"], "delivered")
        _set_conv_status(self.root, "M", host_inspect.RUNNING_STATUS)
        self.tick()
        self.tick(65)
        self.assertTrue(self.current(row)["saw_running"])
        self.assertTrue(self.current(row)["target_occupied"])
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS, 1)
        with patch.object(host_inspect, "has_attributed_turn_response", side_effect=AssertionError):
            self.tick()
            self.assertTrue(self.current(row)["target_occupied"])
            self.tick(1.1)
        self.assertFalse(self.store.is_recipient_occupied("M"))
        self.assertFalse(self.sent)

    def test_fallback_requires_fresh_stable_idle_after_host_read_error(self):
        row = self.outbound()
        self.tick()
        self.tick(1)
        self.tick(59)
        self.assertTrue(self.current(row)["target_occupied"])
        with patch.object(host_inspect, "lookup_conversation",
                          return_value=host_inspect.HostLookupResult(state="read_error")):
            self.tick(5)
        self.assertTrue(self.current(row)["target_occupied"])
        self.tick()
        self.assertTrue(self.current(row)["target_occupied"])
        with patch.object(self.daemon, "_log") as log:
            self.tick(1.1)
        self.assertFalse(self.store.is_recipient_occupied("M"))
        for field in ("direction=outbound", "delivery_mode=notify", f"relay_id={row['id']}",
                      "status=delivered", "age_ms=", "reason=fallback"):
            self.assertIn(field, log.call_args.args[0])

    def test_unknown_delivery_resets_both_timers_and_keeps_strict_occupancy(self):
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS)
        row = self.outbound()
        self.claim(row)
        self.daemon._idle_since["M"] = self.clock.get_mono()
        self.daemon._reactive_idle_since["M"] = self.clock.get_mono()
        self.clock.advance(65)
        self.daemon._recover_sending_states()
        self.assertEqual(self.current(row)["status"], "delivery_unknown")
        self.assertNotIn("M", self.daemon._idle_since)
        self.assertNotIn("M", self.daemon._reactive_idle_since)
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS, 1)
        self.tick()
        self.tick(65)
        self.assertTrue(self.current(row)["target_occupied"])
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS)
        _write_transcript(self.root, "M", [
            self.message(row), self.step(1, "GENERIC", "schedule", status="RUNNING"),
            self.step(2, "PLANNER_RESPONSE", "ok"),
        ])
        self.tick()
        self.tick(65)
        self.assertTrue(self.current(row)["target_occupied"])
        self.assertFalse(self.sent)

    def test_callback_and_notify_share_one_claim_and_one_recipient_lock(self):
        cb = self.pending()
        notice = self.outbound()
        self.tick()
        self.tick(1)
        self.tick(2)
        self.assertEqual(len(self.sent), 1)
        self.assertTrue(self.store.get_relay_internal(cb)["callback_occupied"])
        self.assertEqual(self.current(notice)["status"], "queued")
        self.assertIsNone(self.store.claim_outbound_sending(notice["id"], -1, 0))
        _write_transcript(self.root, "M", [self.callback(cb), self.step(1, "PLANNER_RESPONSE", "ok")])
        self.tick()
        self.assertEqual(self.sent[1:], [("M", notice["outbound_wire_text"])])

    def test_sending_and_waiting_reply_block_notify(self):
        task = self.enqueue("A", "M")
        self.assertIsNotNone(self.store.claim_outbound_sending(task, -1, 0, ts_ms=self.clock.get_wall_ms()))
        notice = self.outbound()
        self.tick()
        self.tick(2)
        self.assertEqual(self.current(notice)["status"], "queued")
        self.assertTrue(self.store.mark_outbound_accepted(task, True, ts_ms=self.clock.get_wall_ms()))
        self.tick(2)
        self.assertEqual(self.store.get_relay_internal(task)["status"], "waiting_reply")
        self.assertEqual(self.current(notice)["status"], "queued")
        self.assertFalse(self.sent)

    def test_strict_idle_resets_when_watchdog_starts_without_resetting_reactive_idle(self):
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS)
        info = self.daemon._lookup_conversation("M").info
        self.daemon._observe_idle_duration("M", info)
        self.daemon._observe_reactive_idle_duration("M", info)
        self.clock.advance(2)
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS, 1)
        info = self.daemon._lookup_conversation("M").info
        self.assertEqual(self.daemon._observe_idle_duration("M", info), 0)
        self.assertEqual(self.daemon._observe_reactive_idle_duration("M", info), 2)
        _set_conv_status(self.root, "M", host_inspect.IDLE_STATUS)
        info = self.daemon._lookup_conversation("M").info
        self.assertEqual(self.daemon._observe_idle_duration("M", info), 0)
        self.clock.advance(1)
        self.assertEqual(self.daemon._observe_reactive_idle_duration("M", info), 3)
        self.assertEqual(self.daemon._observe_idle_duration("M", info), 1)

    def check_serial_notices(self, count):
        rows = [self.outbound(sender) for sender in self.workers[:count]]
        entries = [self.step(0, "GENERIC", "schedule", status="RUNNING")]
        _write_transcript(self.root, "M", entries)
        self.tick()
        self.tick(1)
        for i, row in enumerate(rows):
            with self.subTest(index=i):
                self.assertEqual(len(self.sent), i + 1)
                self.assertEqual(self.sent[i], ("M", row["outbound_wire_text"]))
                self.assertEqual([r["id"] for r in self.store.get_occupied_terminal_targets()], [row["id"]])
                n = len(entries)
                entries.extend([self.message(row, n), self.step(n + 1, "PLANNER_RESPONSE", "ok")])
                _write_transcript(self.root, "M", entries)
                self.tick(0.5)
                self.assertTrue(self.current(row)["target_occupied"])
                self.tick(0.6)
                self.assertFalse(self.current(row)["target_occupied"])
        self.assertEqual(len(self.sent), count)
        self.assertFalse(self.store.is_recipient_occupied("M"))
        self.assertFalse(self.store.get_queued_outbounds())

    def test_four_domains_notify_one_core_serially(self):
        self.check_serial_notices(4)

    def test_sixteen_notices_release_successively(self):
        self.check_serial_notices(16)


class ThreeTierOrchestrationTests(RelayDaemonCase):
    extra_recipients = ("B", "C", "D")

    def test_two_phases_with_persistent_core_and_lead_watchdogs(self):
        core = "M"
        leads = ["A", *self.extra_recipients]
        logs = {}
        for cid in [core, *leads]:
            _set_conv_status(self.root, cid, host_inspect.IDLE_STATUS, not_fully_idle=1)
            logs[cid] = [self.step(0, "GENERIC", "schedule", status="RUNNING")]
            _write_transcript(self.root, cid, logs[cid])

        service = RelayToolService(self.store, app_data_dir=self.root, agentapi_cmd=self.daemon.agentapi_cmd)
        self.tick()  # Publish the initial daemon heartbeat before the first MCP request.
        notifications = []

        def send(sender, recipient, message, mode="notify"):
            response = service.handle_send_to_conversation({
                "from_conversation_id": sender, "to_conversation_id": recipient,
                "message": message, "delivery_mode": mode, "auto_reply": mode == "task",
            })
            self.assertTrue(response["accepted"], response)
            rid = response["message_id"]
            if mode == "notify":
                notifications.append(rid)
            return rid

        def consume_turns(recipients):
            # Wait for actual CLI deliveries, then simulate short turns entirely between polls.
            start = len(self.sent)
            for _ in range(4):
                self.tick(1.1)
                if len(self.sent) > start:
                    break
            batch = self.sent[start:]
            self.assertCountEqual([cid for cid, _ in batch], recipients)
            for cid, wire in batch:
                log = logs[cid]
                n = len(log)
                log.extend([
                    self.step(n, "SYSTEM_MESSAGE", _sys_envelope("system", wire)),
                    self.step(n + 1, "PLANNER_RESPONSE", "acknowledged"),
                ])
                _write_transcript(self.root, cid, log)

        for lead in leads:
            send(core, lead, "phase 1")
        consume_turns(leads)

        tasks = {}
        for i, leaf in enumerate(self.workers):
            tasks[leaf] = send(leads[i // 4], leaf, f"process {leaf}", mode="task")
        self.tick()
        self.tick(1.1)
        self.assertEqual(len(self.sent), 20)
        for leaf, wire in self.sent[4:]:
            self.assertEqual(self.store.get_relay_internal(tasks[leaf])["status"], "waiting_reply")
            _set_conv_status(self.root, leaf, host_inspect.RUNNING_STATUS)
            _write_transcript(self.root, leaf, [self.step(0, "USER_INPUT", wire)])
        self.tick()

        # One worker per domain finishes in each wave. Its lead must receive the result.
        for wave in range(4):
            for leaf in self.workers[wave::4]:
                row = self.store.get_relay_internal(tasks[leaf])
                _write_transcript(self.root, leaf, [
                    self.step(0, "USER_INPUT", row["outbound_wire_text"]),
                    self.step(1, "PLANNER_RESPONSE", f"done {leaf}"),
                ])
                _set_conv_status(self.root, leaf, host_inspect.IDLE_STATUS)
            consume_turns(leads)
            for leaf in self.workers[wave::4]:
                row = self.store.get_relay_internal(tasks[leaf])
                self.assertEqual(row["status"], "completed")
                self.assertEqual(row["callback_status"], "accepted")
                self.assertIn(f"done {leaf}", row["callback_wire_text"])

        for lead in leads:
            send(lead, core, f"{lead} completed")
        for _ in leads:
            consume_turns([core])
        for lead in leads:
            send(core, lead, "phase 2")
        consume_turns(leads)
        self.tick(1.1)

        expected = []
        for rid in notifications:
            row = self.store.get_relay_internal(rid)
            self.assertEqual(row["status"], "delivered")
            expected.append((row["to_id"], row["outbound_wire_text"]))
        for leaf, rid in tasks.items():
            row = self.store.get_relay_internal(rid)
            expected.append((leaf, row["outbound_wire_text"]))
            expected.append((row["from_id"], row["callback_wire_text"]))
        self.assertEqual(len(set(expected)), 44)
        self.assertCountEqual(self.sent, expected)
        self.assertFalse(self.store.get_occupied_recipients([core, *leads, *self.workers]))
        self.assertFalse(self.store.get_pending_callbacks())
