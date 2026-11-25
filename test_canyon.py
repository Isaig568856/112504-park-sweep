"""峡谷协同服务的验收测试：覆盖题面每一条协同语义。

 partner 相关用例会启动仓库自带的 partner_stub（端口 0 临时端口 + 临时 SQLite），
 真实验证 commit_disconnect / GET 回报 / 同 ID 幂等重试 / 409 冲突等协议。
"""
from __future__ import annotations

import json
import tempfile
import unittest
from http.client import HTTPConnection
from pathlib import Path
from threading import Thread
from urllib.request import Request, urlopen
from urllib.error import HTTPError as UrlHTTPError

from canyon_core import (
    CanyonService,
    HttpPartner,
    PERSON_INSIDE,
    PERSON_UNKNOWN_SEGMENT,
)
from partner_stub import PartnerServer
from server import CanyonHTTPServer, dispatch

ROOT = Path(__file__).resolve().parent
FIXTURES = ROOT / "fixtures"
REGISTERS = json.loads((FIXTURES / "registers.json").read_text(encoding="utf-8"))


def make_service(partner=None, seed=True, state_path=None):
    return CanyonService(registers=REGISTERS if seed else None,
                         partner=partner, state_path=state_path)


class ScriptedPartner:
    """按 operation id 编排 post/get 结果，用于乱序回报与版本保护测试。"""

    def __init__(self):
        self.posts = []
        self.gets = []
        self.post_script = {}
        self.get_script = {}

    def post_operation(self, op_id, operation, request):
        self.posts.append((op_id, operation, dict(request)))
        return self.post_script.get(op_id, ("reply", {"gate_version": 1, "mode": request["mode"]}))

    def get_operation(self, op_id):
        self.gets.append(op_id)
        return self.get_script[op_id]


class SeededLedgerTest(unittest.TestCase):
    def setUp(self):
        self.svc = make_service()

    def test_fixture_reconciliation_distinguishes_three_populations(self):
        rec = self.svc.reconciliation()
        # guest-a 闸机离园；guest-b 凭证人工离园（无后续冲突记录）；guest-c 明确在 lower
        self.assertEqual(rec["exited_via_gate"], 1)
        self.assertEqual(rec["exited_via_manual_credentialed"], 1)
        self.assertEqual(rec["confirmed_inside"], 1)
        self.assertEqual(rec["segment_unconfirmed"], 0)
        self.assertEqual(rec["inside_by_segment"], {"lower": 1})
        self.assertEqual(rec["actual_arrivals"], 1)  # 只有 guest-a 有 enter 记录

    def test_manual_claim_conflicting_with_later_gate_record_is_segment_unknown(self):
        self.svc.report_manual_exit({"person": "guest-x", "credential": "V-X-1",
                                     "at": "2028-07-03T11:00:00+08:00"})
        # 闸机/现场记录显示其在人工离园声明之后仍出现在 lower
        self.svc.add_observation({"person": "guest-x", "kind": "inside", "segment": "lower",
                                  "at": "2028-07-03T11:10:00+08:00", "source": "gate_record"})
        view = self.svc.reconcile_person("guest-x")
        self.assertEqual(view["status"], PERSON_UNKNOWN_SEGMENT)
        self.assertIn("lower", view["possible_segments"])
        rec = self.svc.reconciliation()
        self.assertEqual(rec["segment_unconfirmed"], 1)
        self.assertEqual(rec["confirmed_inside"], 1)  # 仍只有 guest-c

    def test_manual_claim_without_credential_rejected(self):
        from canyon_core import ApiError
        with self.assertRaises(ApiError) as ctx:
            self.svc.report_manual_exit({"person": "guest-z"})
        self.assertEqual(ctx.exception.status, 400)

    def test_later_manual_claim_resolves_inside_record(self):
        self.svc.add_observation({"person": "guest-y", "kind": "inside", "segment": "lower",
                                  "at": "2028-07-03T11:01:00+08:00"})
        self.svc.report_manual_exit({"person": "guest-y", "credential": "V-Y",
                                     "at": "2028-07-03T11:20:00+08:00"})
        self.assertEqual(self.svc.reconcile_person("guest-y")["status"],
                         "exited_manual_credentialed")


class GroupAndScanIdempotencyTest(unittest.TestCase):
    def setUp(self):
        # 空白台账：没有任何封闭令，入口默认放行，便于验证扫描去重
        self.svc = make_service(seed=False)
        self.svc.create_gate({"id": "g1", "edge": ["visitor", "gorge"], "mode": "both"})

    def test_leader_exit_does_not_exit_other_members(self):
        self.svc.create_pass({"id": "group-9", "leader": "leader-1",
                              "members": ["leader-1", "m1", "m2"]})
        for m in ("leader-1", "m1", "m2"):
            self.svc.add_observation({"person": m, "kind": "inside", "segment": "gorge",
                                      "at": "2028-07-03T10:00:00+08:00"})
        out = self.svc.gate_scan("g1", {"person": "leader-1", "direction": "exit",
                                        "at": "2028-07-03T10:30:00+08:00"})
        self.assertTrue(out["decision"]["permitted"])
        view = self.svc.pass_view("group-9")
        self.assertEqual(view["exited_count"], 1)
        self.assertEqual(view["still_accounted_inside"], 2)
        statuses = {m["person"]: m["status"] for m in view["members_view"]}
        self.assertEqual(statuses["leader-1"], "exited_gate")
        self.assertEqual(statuses["m1"], PERSON_INSIDE)
        self.assertEqual(statuses["m2"], PERSON_INSIDE)

    def test_repeated_scan_of_same_guest_changes_arrival_count_once(self):
        first = self.svc.gate_scan("g1", {"person": "repeat-1", "direction": "entry"})
        self.assertTrue(first["arrival_counted"])
        self.assertEqual(first["actual_arrivals"], 1)
        second = self.svc.gate_scan("g1", {"person": "repeat-1", "direction": "entry"})
        self.assertFalse(second["arrival_counted"])
        self.assertTrue(second["duplicate_scan"])
        self.assertEqual(second["actual_arrivals"], 1)

    def test_same_scan_id_is_idempotent_replay(self):
        payload = {"id": "scan-uuid-1", "person": "repeat-2", "direction": "entry"}
        first = self.svc.gate_scan("g1", payload)
        second = self.svc.gate_scan("g1", dict(payload))
        self.assertEqual(first["actual_arrivals"], 1)
        self.assertTrue(second["duplicate_request"])
        self.assertEqual(second["actual_arrivals"], 1)
        self.assertEqual(len([e for e in self.svc.s["events"] if e["person"] == "repeat-2"]), 1)

    def test_group_can_leave_in_batches_without_auto_exiting_rest(self):
        self.svc.create_pass({"id": "group-b", "members": ["b1", "b2", "b3", "b4"]})
        for m in ("b1", "b2", "b3", "b4"):
            self.svc.add_observation({"person": m, "kind": "inside", "segment": "gorge"})
        out = self.svc.pass_exit_batch("group-b", {"members": ["b1", "b2"], "gate": "g1"})
        self.assertEqual(out["pass_view"]["exited_count"], 2)
        self.assertEqual(out["pass_view"]["still_accounted_inside"], 2)
        # 第二批只走 b3，b4 仍在园
        out2 = self.svc.pass_exit_batch("group-b", {"members": ["b3"], "gate": "g1"})
        statuses = {m["person"]: m["status"] for m in out2["pass_view"]["members_view"]}
        self.assertEqual(statuses["b4"], PERSON_INSIDE)
        self.assertNotEqual(statuses["b1"], PERSON_INSIDE)
        with self.assertRaises(Exception):
            self.svc.pass_exit_batch("group-b", {"members": ["not-in-group"]})


class PassageClassificationTest(unittest.TestCase):
    def setUp(self):
        self.svc = make_service()

    def test_egress_through_closed_segment_is_never_trapped(self):
        # guest-d 明确在已封闭的 gorge
        self.svc.add_observation({"person": "guest-d", "kind": "inside", "segment": "gorge",
                                  "at": "2028-07-03T10:30:00+08:00"})
        # gorge -> exit 法定方向直达出口
        decision = self.svc.authorize_passage(
            {"person": "guest-d", "from": "gorge", "to": "exit"})
        self.assertEqual(decision["flow"], "leave_park")
        self.assertTrue(decision["permitted"])
        # gorge -> lower 的段内移动属于下游疏散，即使两段都封闭
        hop = self.svc.authorize_passage(
            {"person": "guest-d", "from": "gorge", "to": "lower"})
        self.assertEqual(hop["flow"], "downstream_evacuation")
        self.assertTrue(hop["permitted"])

    def test_lower_guest_can_leave_via_lower_out_exit_only(self):
        decision = self.svc.authorize_passage(
            {"person": "guest-c", "direction": "exit"}, "lower-out")
        self.assertEqual(decision["flow"], "leave_park")
        self.assertTrue(decision["permitted"])
        self.assertTrue(decision["gate_direction_open"])

    def test_new_ticket_holder_is_held_during_closure(self):
        self.svc.create_ticket({"id": "t-open", "person": "buyer-1"})
        decision = self.svc.authorize_passage(
            {"person": "buyer-1", "direction": "entry"}, "west-2")
        self.assertEqual(decision["flow"], "denied")
        self.assertFalse(decision["permitted"])
        self.assertTrue(decision["would_reach_closed_segments"])


class SweepAndWorklistTest(unittest.TestCase):
    def setUp(self):
        self.svc = make_service()

    def test_seed_sweep_is_retrievable_but_overturned_by_alternate(self):
        view = self.svc.sweep_view("sweep-2")
        self.assertTrue(view["validity"]["retrievable"])
        self.assertFalse(view["effective"])
        codes = [x["code"] for x in view["invalidations"]]
        self.assertIn("upstream_alternate_opened", codes)
        # 当时可达范围包含 gorge 下游的 lower/exit
        self.assertEqual(set(view["reachable_scope_at_report"]), {"gorge", "lower", "exit"})

    def test_late_passage_record_overturns_fresh_sweep(self):
        sweep = self.svc.create_sweep({"id": "sweep-x", "segments": ["lower"],
                                        "at": "2028-07-03T11:00:00+08:00"})
        self.assertTrue(sweep["effective"])
        self.svc.supplement_sweep("sweep-x", {
            "person": "guest-late", "kind": "passage", "segment": "lower",
            "at": "2028-07-03T11:05:00+08:00"})
        view = self.svc.sweep_view("sweep-x")
        self.assertFalse(view["effective"])
        self.assertIn("late_passage_record",
                      [x["code"] for x in view["invalidations"]])

    def test_patrol_worklist_groups_segments_and_people(self):
        self.svc.report_manual_exit({"person": "guest-x", "credential": "V-X",
                                     "at": "2028-07-03T11:00:00+08:00"})
        self.svc.add_observation({"person": "guest-x", "kind": "inside", "segment": "lower",
                                  "at": "2028-07-03T11:10:00+08:00", "source": "gate_record"})
        wl = self.svc.patrol_worklist()
        self.assertIn("lower", wl["segments_needing_review"])
        people = {p["person"] for p in wl["people_needing_review"]}
        self.assertIn("guest-c", people)
        self.assertIn("guest-x", people)
        # 下一轮分组里既有按路段的组，也有“位置不明”专项组
        keys = [r["round_for_segment"] for r in wl["next_rounds"]]
        self.assertIn("lower", keys)
        self.assertIn("__location_unconfirmed__", keys)


class ReopeningSafetyTest(unittest.TestCase):
    def setUp(self):
        self.svc = make_service()

    def test_lift_blocked_without_sweep_and_by_open_connections(self):
        order = self.svc.active_order()
        report = self.svc.reopening_check(order, ["gorge"], "west-2", "entry")
        self.assertFalse(report["approved"])
        codes = {b["code"] for b in report["blockers"]}
        self.assertIn("no_effective_sweep", codes)
        self.assertIn("entry_reaches_unlifted_area", codes)
        # visitor 可经临时旁路 visitor->lower 直接进入未解除的 lower
        self.assertIn("lower", report["checks"]["entry_safety"]["would_reach_unlifted"])

    def test_full_partial_reopen_arc_with_controls_and_sweep(self):
        # 1) 补来记录（10:55）进一步推翻旧覆盖；当事人 11:10 经 gorge->exit 离园
        self.svc.add_observation({"person": "guest-late", "kind": "passage", "segment": "gorge",
                                  "at": "2028-07-03T10:55:00+08:00"})
        self.svc.add_observation({"person": "guest-late", "kind": "exit", "segment": "exit",
                                  "at": "2028-07-03T11:10:00+08:00", "gate": "gorge-exit"})
        # 2) 部署连接管控：临时旁路 + gorge->lower 连接段，使新人到不了 lower
        self.svc.create_barrier({"id": "ctl-alt", "edge": ["visitor", "lower"],
                                 "reason": "临时旁路关闭/值守"})
        self.svc.create_barrier({"id": "ctl-link", "edge": ["gorge", "lower"],
                                 "reason": "分段隔离连接段"})
        # 3) 新一轮有效清场确认（晚于所有补来记录）
        sweep = self.svc.create_sweep({"id": "sweep-3", "segments": ["gorge"],
                                        "at": "2028-07-03T11:20:00+08:00"})
        self.assertTrue(sweep["effective"])
        # 4) 安全检查通过（guest-c 有 lower->exit 独立疏散线，gorge 不是其必经段）
        order = self.svc.active_order()
        report = self.svc.reopening_check(order, ["gorge"], "west-2", "entry")
        self.assertTrue(report["approved"], report["blockers"])
        self.assertEqual(report["checks"]["entry_safety"]["would_reach_unlifted"], [])

        # 5) 执行解除但不连对端：指令停在 approved
        out = self.svc.lift_closure(
            {"segments": ["gorge"], "gate": "west-2", "mode": "entry",
             "dispatch": False, "id": "lift-1"})
        self.assertEqual(out["lift"]["segments"], ["gorge"])
        self.assertEqual(out["command"]["desk_state"], "approved")
        self.assertEqual(self.svc.active_order()["status"], "partially_lifted")

    def test_sole_evacuation_channel_blocks_opening_on_chain_graph(self):
        svc = make_service(seed=False)
        svc.s["segments"] = ["up", "neck", "exit"]
        svc.s["edges"] = [
            {"id": "e1", "from": "up", "to": "neck", "kind": "path", "open": True},
            {"id": "e2", "from": "neck", "to": "exit", "kind": "path", "open": True},
        ]
        order = svc.create_closure({"id": "cl", "segments": ["neck"]})
        svc.add_observation({"person": "stranded", "kind": "inside", "segment": "up",
                             "at": "2028-07-03T10:00:00+08:00"})
        svc.create_sweep({"id": "sw", "segments": ["neck"],
                          "at": "2028-07-03T11:00:00+08:00"})
        report = svc.reopening_check(order, ["neck"])
        self.assertIn("sole_evacuation_channel", {b["code"] for b in report["blockers"]})
        # 打通第二条 up -> exit 通道后，neck 不再是唯一撤离通道
        svc.s["edges"].append({"id": "e3", "from": "up", "to": "exit",
                               "kind": "path", "open": True})
        report2 = svc.reopening_check(order, ["neck"])
        self.assertNotIn("sole_evacuation_channel", {b["code"] for b in report2["blockers"]})


class PartnerCommandLifecycleTest(unittest.TestCase):
    """对真实 partner_stub 验证三态、断连、查询、幂等重试与版本保护。"""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        exchanges = FIXTURES / "partner-exchanges.json"
        journal = Path(self.tmp.name) / "partner.sqlite3"
        self.server = PartnerServer(("127.0.0.1", 0), exchanges, journal)
        self.addCleanup(self.server.server_close)
        self.thread = Thread(target=self.server.serve_forever,
                             kwargs={"poll_interval": 0.02}, daemon=True)
        self.thread.start()
        self.addCleanup(self.thread.join, 2)
        self.addCleanup(self.server.shutdown)
        self.partner = HttpPartner(f"http://127.0.0.1:{self.server.server_port}")
        self.svc = make_service(partner=self.partner)

    def test_disconnect_then_poll_confirms_v6_and_retry_is_idempotent(self):
        # 第一次下发 west-2 -> exit-only：样例配置 commit_disconnect
        cmd = self.svc.create_command({"id": "cmd-close-west2",
                                        "gate": "west-2", "mode": "exit-only"})
        self.assertEqual(cmd["desk_state"], "unconfirmed")
        self.assertTrue(cmd["approved"])
        self.assertFalse(cmd["gate_usable"])
        self.assertEqual(cmd["partner_request"], {"gate": "west-2", "mode": "exit-only"})

        # 值班台此时能区分：已批准，但闸口实际状态暂不能确认
        board = self.svc.duty_board()
        self.assertIn("cmd-close-west2", board["unconfirmed"])

        # 按 operation id 查询对端：其实已提交，回报 gate_version 6
        confirmed = self.svc.reconcile_command("cmd-close-west2")
        self.assertEqual(confirmed["desk_state"], "usable")
        self.assertEqual(confirmed["gate_version"], 6)
        self.assertEqual(confirmed["reply_mode"], "exit-only")
        gate = self.svc.gate_view("west-2")
        self.assertEqual(gate["reported_mode"], "exit-only")
        self.assertEqual(gate["gate_version"], 6)

        # 重试：复用同一 operation id 与同一请求体，对端回放原回报，模式不变
        op_id = confirmed["partner_operation_id"]
        retried = self.svc.retry_command("cmd-close-west2")
        self.assertEqual(retried["partner_operation_id"], op_id)
        self.assertEqual(retried["desired_mode"], "exit-only")
        self.assertEqual(retried["gate_version"], 6)
        self.assertEqual(self.svc.gate_view("west-2")["reported_mode"], "exit-only")

    def test_lower_out_exit_only_ack_v21(self):
        cmd = self.svc.create_command({"id": "cmd-lower-out",
                                        "gate": "lower-out", "mode": "exit-only"})
        self.assertEqual(cmd["desk_state"], "usable")
        self.assertEqual(cmd["gate_version"], 21)

    def test_execute_closure_plans_and_issues_exit_only_for_both_gates(self):
        out = self.svc.execute_closure({}, "closure-current")
        mandated = {p["gate"]: p["mandated_mode"] for p in out["plan"]}
        self.assertEqual(mandated, {"west-2": "exit-only", "lower-out": "exit-only"})
        by_gate = {c["gate"]: c for c in out["commands"]}
        # west-2 命中 commit_disconnect：先停在 unconfirmed
        self.assertEqual(by_gate["west-2"]["desk_state"], "unconfirmed")
        self.assertEqual(by_gate["west-2"]["partner_request"],
                         {"gate": "west-2", "mode": "exit-only"})
        # lower-out 同步 v21
        self.assertEqual(by_gate["lower-out"]["desk_state"], "usable")
        self.assertEqual(by_gate["lower-out"]["gate_version"], 21)
        # 再次执行是幂等回放，不产生重复指令
        again = self.svc.execute_closure({}, "closure-current")
        self.assertTrue(again["idempotent_replay"])
        self.assertEqual(again["command_ids"], out["command_ids"])

    def test_operations_envelope_adapter_returns_partner_reply_shape(self):
        code, body = dispatch(self.svc, "POST", "/operations", {}, {
            "id": "env-lower", "operation": "set-gate",
            "request": {"gate": "lower-out", "mode": "exit-only"}})
        self.assertEqual(code, 200)
        self.assertEqual(body, {"id": "env-lower",
                                 "reply": {"gate_version": 21, "mode": "exit-only"}})
        # commit_disconnect 样例：首次 202 未确认，随后 GET 适配查询得到 v6 原回报
        code, body = dispatch(self.svc, "POST", "/operations", {}, {
            "id": "env-west", "operation": "set-gate",
            "request": {"gate": "west-2", "mode": "exit-only"}})
        self.assertEqual(code, 202)
        self.assertEqual(body["status"], "unconfirmed")
        code, body = dispatch(self.svc, "GET", "/operations/env-west", {}, None)
        self.assertEqual(code, 200)
        self.assertEqual(body["reply"], {"gate_version": 6, "mode": "exit-only"})

    def test_west2_entry_ack_v7_completes_reopen(self):
        self.svc.create_barrier({"edge": ["visitor", "lower"]})
        self.svc.create_barrier({"edge": ["gorge", "lower"]})
        self.svc.create_sweep({"id": "sweep-3", "segments": ["gorge"],
                               "at": "2028-07-03T11:20:00+08:00"})
        out = self.svc.lift_closure({"segments": ["gorge"], "gate": "west-2",
                                      "mode": "entry", "id": "lift-final"})
        cmd = out["command"]
        self.assertEqual(cmd["desk_state"], "usable")
        self.assertEqual(cmd["gate_version"], 7)
        self.assertEqual(self.svc.gate_view("west-2")["reported_mode"], "entry")

        overview = self.svc.overview()
        restored = {g["gate"]: g for g in overview["entry_restored_gates"]}
        self.assertTrue(restored["west-2"]["admitting_now"])
        exit_only = {g["gate"] for g in overview["exit_only_gates"]}
        self.assertIn("lower-out", exit_only)
        ticketing = self.svc.ticketing_status()
        self.assertEqual(ticketing["admitting_gates"], ["west-2"])
        self.assertTrue(ticketing["can_receive_next_batch"])

    def test_stale_reply_never_rolls_back_newer_mode(self):
        fake = ScriptedPartner()
        svc = make_service(partner=fake)
        # cmd1 exit-only：发后无回应
        fake.post_script = {}
        c1 = svc._create_command_locked({"id": "c1", "gate": "west-2", "mode": "exit-only"})
        op1 = c1["partner_operation_id"]
        fake.post_script[op1] = ("disconnected", None)
        svc.dispatch_command("c1")
        self.assertEqual(svc.command_view("c1")["desk_state"], "unconfirmed")
        # cmd2 entry：成功 v7
        c2 = svc._create_command_locked({"id": "c2", "gate": "west-2", "mode": "entry"})
        op2 = c2["partner_operation_id"]
        fake.post_script[op2] = ("reply", {"gate_version": 7, "mode": "entry"})
        svc.dispatch_command("c2")
        self.assertEqual(svc.gate_view("west-2")["gate_version"], 7)
        self.assertEqual(svc.gate_view("west-2")["reported_mode"], "entry")
        # 旧指令迟到的 v6 exit-only 回报
        fake.get_script[op1] = ("reply", {"gate_version": 6, "mode": "exit-only"})
        view = svc.reconcile_command("c1")
        self.assertTrue(view.get("stale_reply_blocked_rollback"))
        gate = svc.gate_view("west-2")
        self.assertEqual(gate["gate_version"], 7)
        self.assertEqual(gate["reported_mode"], "entry")
        # 重试旧指令也不能把模式改回 exit-only / 初始 both
        fake.post_script[op1] = ("reply", {"gate_version": 6, "mode": "exit-only"})
        svc.retry_command("c1")
        sent = [req for oid, op, req in fake.posts if oid == op1]
        self.assertTrue(all(r == {"gate": "west-2", "mode": "exit-only"} for r in sent))
        gate = svc.gate_view("west-2")
        self.assertEqual(gate["reported_mode"], "entry")
        self.assertEqual(gate["gate_version"], 7)


class PersistenceTest(unittest.TestCase):
    def test_state_file_survives_service_restart(self):
        with tempfile.TemporaryDirectory() as d:
            path = Path(d) / "state.json"
            svc = CanyonService(registers=REGISTERS, state_path=path)
            svc.create_command({"id": "keep-me", "gate": "lower-out",
                                 "mode": "exit-only", "dispatch": False})
            self.assertTrue(path.exists())
            svc2 = CanyonService(state_path=path)
            self.assertEqual(svc2.command_view("keep-me")["desired_mode"], "exit-only")
            self.assertEqual(svc2.reconciliation()["confirmed_inside"], 1)


class HttpApiTest(unittest.TestCase):
    def setUp(self):
        self.svc = make_service(partner=None)
        self.httpd = CanyonHTTPServer(("127.0.0.1", 0), self.svc)
        self.thread = Thread(target=self.httpd.serve_forever, daemon=True)
        self.thread.start()
        self.addCleanup(self.httpd.shutdown)
        self.addCleanup(self.httpd.server_close)
        self.base = f"http://127.0.0.1:{self.httpd.server_address[1]}"

    def call(self, method, path, payload=None):
        data = None if payload is None else json.dumps(payload).encode()
        req = Request(self.base + path, data=data, method=method,
                      headers={"Content-Type": "application/json"})
        try:
            with urlopen(req, timeout=3) as resp:
                return resp.status, json.loads(resp.read().decode())
        except UrlHTTPError as exc:
            return exc.code, json.loads(exc.read().decode())

    def test_health_catalog_and_gets(self):
        status, body = self.call("GET", "/health")
        self.assertEqual(status, 200)
        self.assertTrue(body["ok"])
        status, catalog = self.call("GET", "/")
        self.assertEqual(status, 200)
        self.assertIn("endpoints", catalog)
        status, rec = self.call("GET", "/api/reconciliation")
        self.assertEqual(status, 200)
        self.assertIn("segment_unconfirmed", rec)

    def test_manual_exit_over_http_and_desk_approved_state(self):
        status, out = self.call("POST", "/manual-exits",
                                {"person": "http-x", "credential": "V-HTTP"})
        self.assertEqual(status, 201)
        self.assertTrue(out["event"]["credential_provided"])
        status, cmd = self.call("POST", "/commands",
                                {"id": "http-cmd", "gate": "west-2", "mode": "exit-only"})
        self.assertEqual(status, 201)
        # 未配置 partner：只可能停在 approved，而不是谎称可用
        self.assertEqual(cmd["desk_state"], "approved")
        self.assertFalse(cmd["gate_usable"])
        status, board = self.call("GET", "/desk")
        self.assertEqual(status, 200)
        self.assertIn("http-cmd", board["approved"])

    def test_scan_and_overview_routes(self):
        status, result = self.call("POST", "/gates/lower-out/scans",
                                    {"person": "guest-c", "direction": "exit"})
        self.assertEqual(status, 200)
        self.assertEqual(result["decision"]["flow"], "leave_park")
        status, overview = self.call("GET", "/overview")
        self.assertEqual(status, 200)
        self.assertIn("sweeping_segments", overview)
        self.assertIn("ticketing", overview)

    def test_error_status_codes(self):
        self.assertEqual(self.call("GET", "/nope")[0], 404)
        status, body = self.call("POST", "/manual-exits", {"person": "z"})
        self.assertEqual(status, 400)
        self.assertIn("credential_required", body["error"])

    def test_dispatch_unit_returns_tuple(self):
        code, body = dispatch(self.svc, "GET", "/gates", {}, None)
        self.assertEqual(code, 200)
        self.assertTrue(any(g["id"] == "west-2" for g in body))

    def test_arrival_endpoint_dedups_and_aliases(self):
        st, a = self.call("POST", "/arrivals", {"person": "arr-1"})
        self.assertEqual(st, 200)
        self.assertTrue(a["arrival_counted"])
        st, b = self.call("POST", "/check-ins", {"person": "arr-1"})
        self.assertFalse(b["arrival_counted"])
        self.assertEqual(b["actual_arrivals"], a["actual_arrivals"])
        st, stats = self.call("GET", "/stats")
        self.assertEqual(st, 200)
        self.assertIn("segment_unconfirmed", stats)

    def test_post_exits_alias_credential_routes_to_manual(self):
        st, body = self.call("POST", "/exits",
                             {"person": "alias-x", "credential": "V-ALIAS"})
        self.assertEqual(st, 201)
        self.assertTrue(body["event"]["credential_provided"])

    def test_observation_same_id_replay_is_duplicate_not_conflict(self):
        payload = {"id": "obs-replay-1", "person": "obs-p", "kind": "inside", "segment": "lower"}
        st1, b1 = self.call("POST", "/observations", payload)
        st2, b2 = self.call("POST", "/observations", payload)
        self.assertEqual((st1, st2), (201, 201))
        self.assertTrue(b2["duplicate_request"])
        st3, b3 = self.call("POST", "/observations",
                            {**payload, "segment": "gorge"})
        self.assertEqual(st3, 409)

    def test_closure_execute_route_returns_plan_and_approved_commands(self):
        st, body = self.call("POST", "/closures/closure-current/execute", {})
        self.assertEqual(st, 200)
        gates = {p["gate"]: p["mandated_mode"] for p in body["plan"]}
        self.assertEqual(gates.get("west-2"), "exit-only")
        self.assertTrue(body["command_ids"])
        # 未配置 partner：指令停在 approved，而不是谎称 usable
        self.assertTrue(all(c["desk_state"] == "approved" for c in body["commands"]))
        st2, again = self.call("POST", "/closures/closure-current/execute", {})
        self.assertEqual(st2, 200)
        self.assertTrue(again["idempotent_replay"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
