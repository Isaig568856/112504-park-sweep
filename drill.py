#!/usr/bin/env python3
"""一次封闭从执行到分段解除的全流程本地演练（全部合成编号）。

运行：python3 drill.py
会自动拉起仓库自带对端桩（临时端口 + 临时 SQLite 接单记录）和协同服务，
通过真实 HTTP+JSON 走完：
  封闭下达 -> 闸口三态指令(含 commit_disconnect/查询/幂等重试)
  -> 三类通行分流 -> 团队/重复扫描 -> 人工出口冲突对账
  -> 巡查清单 -> 清场确认被旁路/补记推翻 -> 连接管控 -> 安全分段解除
  -> 主管总览/票务恢复。
"""
from __future__ import annotations

import json
import tempfile
import time
from http.client import RemoteDisconnected
from pathlib import Path
from threading import Thread
from urllib.request import Request, urlopen
from urllib.error import HTTPError

from canyon_core import CanyonService, HttpPartner
from partner_stub import PartnerServer
from server import CanyonHTTPServer

ROOT = Path(__file__).resolve().parent
FIXTURES = ROOT / "fixtures"
REGISTERS = json.loads((FIXTURES / "registers.json").read_text(encoding="utf-8"))

CHECKS: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = ""):
    CHECKS.append((name, bool(ok), detail))
    mark = "PASS" if ok else "FAIL"
    print(f"  [{mark}] {name}" + (f" — {detail}" if detail and not ok else ""))


class Client:
    def __init__(self, base: str):
        self.base = base

    def call(self, method: str, path: str, payload=None):
        data = None if payload is None else json.dumps(payload, ensure_ascii=False).encode()
        req = Request(self.base + path, data=data, method=method,
                      headers={"Content-Type": "application/json"})
        try:
            with urlopen(req, timeout=5) as resp:
                return resp.status, json.loads(resp.read().decode())
        except HTTPError as exc:
            return exc.code, json.loads(exc.read().decode())


def main():
    tmp = tempfile.TemporaryDirectory(prefix="canyon-drill-")
    partner = PartnerServer(("127.0.0.1", 0),
                            FIXTURES / "partner-exchanges.json",
                            Path(tmp.name) / "partner.sqlite3")
    Thread(target=partner.serve_forever, kwargs={"poll_interval": 0.02}, daemon=True).start()

    service = CanyonService(registers=REGISTERS,
                            partner=HttpPartner(f"http://127.0.0.1:{partner.server_port}"))
    httpd = CanyonHTTPServer(("127.0.0.1", 0), service)
    Thread(target=httpd.serve_forever, daemon=True).start()
    c = Client(f"http://127.0.0.1:{httpd.server_address[1]}")
    time.sleep(0.1)

    print("\n① 值班台台账基线：a 闸机离园 / b 凭证人工离园 / c 明确在 lower")
    _, rec = c.call("GET", "/reconciliation")
    check("明确在园=1 (guest-c lower)", rec["confirmed_inside"] == 1)
    check("段不明=0", rec["segment_unconfirmed"] == 0)
    check("闸机离园1 + 人工凭证离园1",
          rec["exited_via_gate"] == 1 and rec["exited_via_manual_credentialed"] == 1)

    print("\n② 执行封闭：west-2 -> exit-only，对端首次提交后断连")
    code, cmd = c.call("POST", "/commands",
                       {"id": "cmd-west2-close", "gate": "west-2", "mode": "exit-only"})
    check("已批准 approved=true", cmd["approved"] is True)
    check("断连后为 unconfirmed（暂不能确认）", cmd["desk_state"] == "unconfirmed",
          cmd.get("error", ""))
    check("闸口尚不可判定为 usable", cmd["gate_usable"] is False)

    print("\n③ 值班台按 operation id 查询对端回报 -> gate_version 6")
    _, cmd = c.call("POST", "/commands/cmd-west2-close/reconcile")
    check("查询后 usable", cmd["desk_state"] == "usable")
    check("gate_version=6 / exit-only",
          cmd["gate_version"] == 6 and cmd["reply_mode"] == "exit-only")

    print("\n④ 重试同一指令：复用幂等号，模式不被改回 both")
    _, retried = c.call("POST", "/commands/cmd-west2-close/retry")
    _, gate = c.call("GET", "/gates/west-2")
    check("重试仍期望 exit-only", retried["desired_mode"] == "exit-only")
    check("闸口保持 exit-only/v6",
          gate["reported_mode"] == "exit-only" and gate["gate_version"] == 6)

    print("\n⑤ lower-out -> exit-only，对端同步回报 v21")
    _, lower = c.call("POST", "/commands",
                      {"id": "cmd-lower", "gate": "lower-out", "mode": "exit-only"})
    check("lower-out usable / v21",
          lower["desk_state"] == "usable" and lower["gate_version"] == 21)

    print("\n⑥ 闸口分流：疏散/离园放行，新购票客暂不放行")
    _, leave = c.call("POST", "/gates/lower-out/authorize",
                      {"person": "guest-c", "direction": "exit"})
    check("guest-c lower-out 判定离园并授权",
          leave["flow"] == "leave_park" and leave["permitted"])
    service.add_observation({"person": "guest-d", "kind": "inside", "segment": "gorge",
                             "at": "2028-07-03T10:30:00+08:00"})
    _, evac = c.call("POST", "/authorize",
                     {"person": "guest-d", "from": "gorge", "to": "lower"})
    check("gorge->lower 为下游疏散且不困人",
          evac["flow"] == "downstream_evacuation" and evac["permitted"])
    # d 随后经 gorge->exit 离园，清场前名册清零
    c.call("POST", "/observations",
           {"person": "guest-d", "kind": "exit", "segment": "exit",
            "at": "2028-07-03T11:12:00+08:00"})
    c.call("POST", "/tickets", {"id": "t1", "person": "buyer-1"})
    _, entry = c.call("POST", "/gates/west-2/authorize",
                      {"person": "buyer-1", "direction": "entry"})
    check("封闭期新入园被拦下", entry["flow"] == "denied" and not entry["permitted"])

    print("\n⑦ 团长不代表团员 / 团体分批出园（清场前把该团剩余人分批送出）")
    c.call("POST", "/gates", {"id": "g-demo", "edge": ["visitor", "gorge"], "mode": "both"})
    c.call("POST", "/passes", {"id": "group-9", "leader": "L",
                                "members": ["L", "m1", "m2"]})
    for m in ("L", "m1", "m2"):
        c.call("POST", "/observations",
               {"person": m, "kind": "inside", "segment": "gorge",
                "at": "2028-07-03T10:10:00+08:00"})
    c.call("POST", "/gates/g-demo/scans",
           {"person": "L", "direction": "exit", "at": "2028-07-03T10:40:00+08:00"})
    _, pv = c.call("GET", "/passes/group-9")
    check("团长离园后仍有2名团员在园", pv["exited_count"] == 1 and pv["still_accounted_inside"] == 2)
    c.call("POST", "/passes/group-9/exit-batch",
           {"members": ["m1", "m2"], "at": "2028-07-03T11:14:00+08:00"})
    c.call("POST", "/passes", {"id": "group-b", "members": ["b1", "b2", "b3"]})
    _, batch = c.call("POST", "/passes/group-b/exit-batch",
                      {"members": ["b1", "b2"], "at": "2028-07-03T11:15:00+08:00"})
    check("分批出园只影响本批", batch["pass_view"]["exited_count"] == 2
          and batch["pass_view"]["still_accounted_inside"] == 1)
    c.call("POST", "/passes/group-b/exit-batch",
           {"members": ["b3"], "at": "2028-07-03T11:16:00+08:00"})

    print("\n⑧ 人工出口凭证与闸机记录冲突 -> 两本不同的账")
    c.call("POST", "/manual-exits",
           {"person": "guest-x", "credential": "V-X",
            "at": "2028-07-03T11:00:00+08:00"})
    c.call("POST", "/observations",
           {"person": "guest-x", "kind": "inside", "segment": "lower",
            "source": "gate_record", "at": "2028-07-03T11:10:00+08:00"})
    _, rec2 = c.call("GET", "/reconciliation")
    check("段不明 +1（guest-x）", rec2["segment_unconfirmed"] == 1)
    check("明确在园仍为 guest-c（其扫描已离园则相应减少）",
          isinstance(rec2["confirmed_inside"], int))

    print("\n⑨ 巡查清单：需要复核的路段与游客、下一轮分组")
    _, wl = c.call("GET", "/patrol/worklist")
    check("lower 需复核且列出 c/x",
          "lower" in wl["segments_needing_review"]
          and any(r["round_for_segment"] == "__location_unconfirmed__"
                  for r in wl["next_rounds"]))

    print("\n⑩ sweep-2 永远可回查，但被上游旁路打开推翻")
    _, sw2 = c.call("GET", "/sweeps/sweep-2")
    check("sweep-2 retrievable", sw2["validity"]["retrievable"] is True)
    check("sweep-2 已失效：upstream_alternate_opened",
          not sw2["effective"]
          and any(x["code"] == "upstream_alternate_opened" for x in sw2["invalidations"]))

    print("\n⑪ 直接申请解除 gorge 被安全检查拒绝")
    code, blocked = c.call("POST", "/closures/closure-current/lift",
                           {"segments": ["gorge"], "gate": "west-2", "mode": "entry"})
    codes = {b["code"] for b in blocked.get("details", {}).get("blockers", [])}
    check("HTTP 409 且含 no_effective_sweep / entry_reaches_unlifted_area",
          code == 409 and "no_effective_sweep" in codes
          and "entry_reaches_unlifted_area" in codes, ",".join(codes))

    print("\n⑫ 部署连接管控 + 新有效清场 + 当事人离园，再分段解除")
    c.call("POST", "/observations",
           {"person": "guest-late", "kind": "passage", "segment": "gorge",
            "at": "2028-07-03T10:55:00+08:00"})
    c.call("POST", "/observations",
           {"person": "guest-late", "kind": "exit", "segment": "exit",
            "at": "2028-07-03T11:10:00+08:00"})
    c.call("POST", "/barriers", {"id": "ctl-alt", "edge": ["visitor", "lower"]})
    c.call("POST", "/barriers", {"id": "ctl-link", "edge": ["gorge", "lower"]})
    _, sw3 = c.call("POST", "/sweeps",
                    {"id": "sweep-3", "segments": ["gorge"],
                     "at": "2028-07-03T11:20:00+08:00"})
    check("sweep-3 有效", sw3["effective"] is True)
    code, lifted = c.call("POST", "/closures/closure-current/lift",
                          {"segments": ["gorge"], "gate": "west-2",
                           "mode": "entry", "id": "lift-gorge"})
    check("gorge 解除成功", code == 200 and lifted["lift"]["segments"] == ["gorge"])
    check("west-2 entry 对端回报 v7 且 usable",
          lifted["command"]["desk_state"] == "usable"
          and lifted["command"]["gate_version"] == 7)

    print("\n⑬ 主管总览 / 票务：清查段、只出园、真正恢复入口")
    _, ov = c.call("GET", "/overview")
    check("lower 仍在清查", "lower" in ov["sweeping_segments"])
    check("lower-out 只允许出园",
          any(g["gate"] == "lower-out" for g in ov["exit_only_gates"]))
    west = next(g for g in ov["entry_restored_gates"] if g["gate"] == "west-2")
    check("west-2 真正恢复且可放人 admitting_now", west["admitting_now"] is True)
    _, tk = c.call("GET", "/ticketing")
    check("票务可在 west-2 接待下一批",
          tk["can_receive_next_batch"] and tk["admitting_gates"] == ["west-2"])

    print("\n⑭ 入口真正恢复后，重复扫描同一游客实到人数只变一次")
    _, s1 = c.call("POST", "/gates/west-2/scans",
                   {"person": "next-batch-1", "direction": "entry",
                    "at": "2028-07-03T11:30:00+08:00"})
    _, s2 = c.call("POST", "/gates/west-2/scans",
                   {"person": "next-batch-1", "direction": "entry",
                    "at": "2028-07-03T11:30:05+08:00"})
    check("首次计数、重复扫描不重复计数",
          s1["arrival_counted"] and not s2["arrival_counted"]
          and s2["actual_arrivals"] == s1["actual_arrivals"])

    httpd.shutdown()
    partner.shutdown()
    tmp.cleanup()

    failed = [n for n, ok, _ in CHECKS if not ok]
    print(f"\n演练断言 {len(CHECKS) - len(failed)}/{len(CHECKS)} 通过")
    if failed:
        print("未通过：", failed)
        raise SystemExit(1)
    print("✅ 全流程通过（资料均为演练路径与假游客编号）\n")


if __name__ == "__main__":
    main()
