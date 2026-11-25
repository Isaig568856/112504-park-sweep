"""峡谷协同服务的 HTTP/JSON 接口（仅标准库）。

启动：
    python3 server.py --port 8000 --partner-url http://127.0.0.1:8765

所有业务规则在 canyon_core.CanyonService；本文件只做路由与 JSON 编解码。
"""
from __future__ import annotations

import argparse
import json
import os
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from threading import Thread
from urllib.parse import urlparse, parse_qs

from canyon_core import ApiError, CanyonService, HttpPartner

ROOT = Path(__file__).resolve().parent
DEFAULT_REGISTERS = ROOT / "fixtures" / "registers.json"

API_CATALOG = {
    "service": "canyon-coordination",
    "description_zh": "峡谷封闭—清场—分段解除：闸口/巡查/值班台协同接口（演练假数据）",
    "endpoints": {
        "值班台": [
            "POST /closures                按路段下达封闭令 {segments:[]}（可加 execute:true）",
            "GET  /closures                封闭令列表",
            "GET  /closures/active         当前生效封闭令",
            "GET  /closures/{id}           封闭令详情",
            "GET  /closures/{id}/gate-plan 封闭执行时各闸口应处模式",
            "POST /closures/{id}/execute   执行封闭，幂等下发 exit-only 指令",
            "POST /closures/{id}/lift      申请/执行分段解除（先做安全检查）",
            "POST /reopenings              同 lift，body 可带 closure_id",
            "POST /commands                批准并下发闸机模式 {gate,mode,dispatch?}",
            "POST /operations              兼容对端信封 {id,operation:'set-gate',request}",
            "GET  /operations/{id}         按信封 id 查回报（必要时向对端补查询）",
            "GET  /commands                指令列表（approved/usable/unconfirmed）",
            "GET  /commands/{id}           指令三态详情",
            "POST /commands/{id}/dispatch  下发/补发已批准指令",
            "POST /commands/{id}/retry     原幂等号重试，不会改回旧模式",
            "POST /commands/{id}/reconcile 向对端查询回报",
            "POST /commands/reconcile-all  轮询所有 unconfirmed 指令",
            "GET  /desk                    值班台看板",
        ],
        "闸口": [
            "GET  /gates                   闸口与当前模式",
            "POST /gates                   登记闸口",
            "GET  /gates/{id}              闸口详情",
            "GET  /gates/{id}/traffic      此刻三流向放行摘要",
            "POST /gates/{id}/authorize    只判断不放行：新入园/下游疏散/离园",
            "POST /gates/{id}/scans        扫描并记录（到达去重、放行生效）",
            "POST /gates/{id}/report       闸机主动回报实际模式/版本",
            "POST /gates/{id}/mode         等价于下发 {gate:id,mode} 指令",
            "POST /authorize               同上（body 带 gate）",
            "POST /scans                   同上（body 带 gate）",
            "POST /arrivals                显式实到幂等口（别名 /check-ins）",
            "GET/POST /tickets             票/未入园购票人",
            "GET/POST /passes              团队凭证（团长离园不代表团员）",
            "GET  /passes/{id}             团员逐人状态",
            "POST /passes/{id}/exit-batch  团体分批出园，只记本批 members[]",
            "GET  /people                  人员列表",
            "GET  /people/{id}             单人对账",
            "GET/POST /observations        通行/现场记录（含补来记录）",
            "POST /manual-exits            有凭证的临时人工出口离园事实",
            "POST /exits                   离园记录（带 credential 即人工凭证）",
            "GET  /reconciliation          离园/在园/段不明 对账与计数（别名 /counts /stats）",
        ],
        "巡查": [
            "GET/POST /sweeps              清场确认（范围=检查路段+当时可达范围）",
            "GET  /sweeps/{id}             永远可回查；带当前效力/推翻原因",
            "POST /sweeps/{id}/supplement  补来通行记录并重算效力",
            "GET  /patrol/worklist         需复核路段+游客清单+下一轮分组",
            "GET  /patrol/rounds            仅下一轮清查分组",
        ],
        "主管/票务": [
            "GET  /overview                在哪清查/只出园/哪些入口真正恢复",
            "GET  /ticketing               票务可接待入口与未入园人数",
        ],
        "连接管控": [
            "GET  /topology                路段/法定方向/旁路",
            "GET/POST /barriers             连接段管控点（防止进入未解除区）",
            "POST /barriers/{id}/remove    解除管控",
            "GET  /health                  健康检查",
        ],
    },
}


def _json_list(value):
    return list(value.values()) if isinstance(value, dict) else value


def dispatch(service: CanyonService, method: str, path: str,
             query: dict | None = None, body: dict | None = None):
    """返回 (status_code, json_payload)。纯函数式路由，便于测试。"""
    query = query or {}
    body = body if body is not None else {}
    if not isinstance(body, dict):
        raise ApiError(400, "invalid_body", "请求体必须是 JSON 对象")

    raw = path
    if raw.startswith("/api/"):
        raw = raw[4:]
    elif raw == "/api":
        raw = "/"
    parts = [p for p in raw.split("/") if p]
    p = parts

    # 元信息 ---------------------------------------------------------------
    if method == "GET" and (not p or p == ["index"]):
        return 200, API_CATALOG
    if method == "GET" and p and p[0] in ("health", "healthz"):
        return 200, {"ok": True, "service": "canyon-coordination"}

    # 拓扑 -----------------------------------------------------------------
    if method == "GET" and p == ["topology"]:
        return 200, {"segments": service.s["segments"], "edges": service.s["edges"],
                     "topology_events": service.s["topology_events"],
                     "barriers": service.s["barriers"]}
    if method == "GET" and p == ["segments"]:
        return 200, service.s["segments"]

    # 封闭令 ---------------------------------------------------------------
    if p and p[0] in ("closures", "closure", "orders"):
        if method == "GET" and len(p) == 1:
            return 200, service.s["closure_orders"]
        if method == "POST" and len(p) == 1:
            order = service.create_closure(body)
            if body.get("execute"):
                execution = service.execute_closure(
                    {"dispatch": body.get("dispatch", True)}, order["id"])
                return 201, {"closure": order, "execution": execution}
            return 201, order
        if len(p) >= 2 and p[1] == "active" and method == "GET":
            return 200, service.active_order(body.get("closure_id"))
        cid = p[1] if len(p) >= 2 else None
        if len(p) == 2 and method == "GET":
            return 200, service.active_order(cid)
        if len(p) == 3 and p[2] in ("execute", "apply", "dispatch") and method == "POST":
            return 200, service.execute_closure(body, cid)
        if len(p) == 3 and p[2] in ("gate-plan", "plan", "traffic-plan") and method == "GET":
            return 200, service.closure_gate_plan(service.active_order(cid))
        if len(p) == 3 and p[2] in ("lift", "release", "reopen", "unseal") and method == "POST":
            return 200, service.lift_closure(body, cid)

    if method == "POST" and p and p[0] in ("reopenings", "reopening", "reopen"):
        return 200, service.lift_closure(body, body.get("closure_id"))
    if method == "POST" and p == ["close"]:
        return 201, service.create_closure(body)
    if method == "POST" and p in (["lift"], ["unseal"]):
        return 200, service.lift_closure(body, body.get("closure_id"))

    # 屏障 -----------------------------------------------------------------
    if p and p[0] in ("barriers", "controls"):
        if method == "GET" and len(p) == 1:
            return 200, service.s["barriers"]
        if method == "POST" and len(p) == 1:
            return 201, service.create_barrier(body)
        if len(p) == 3 and p[2] in ("remove", "delete") and method == "POST":
            return 200, service.remove_barrier(p[1])
        if method == "DELETE" and len(p) == 2:
            return 200, service.remove_barrier(p[1])

    # 闸口 -----------------------------------------------------------------
    if p and p[0] in ("gates", "gate"):
        if method == "GET" and len(p) == 1:
            return 200, [service.gate_view(gid) for gid in service.s["gates"]]
        if method == "POST" and len(p) == 1:
            return 201, service.create_gate(body)
        gid = p[1]
        if method == "GET" and len(p) == 2:
            return 200, service.gate_view(gid)
        if len(p) == 3 and method == "GET" and p[2] in ("traffic", "flows", "separation"):
            return 200, service.gate_traffic(gid)
        if len(p) == 3 and method == "POST":
            action = p[2]
            if action in ("scans", "scan"):
                return 200, service.gate_scan(gid, body)
            if action in ("authorize", "check", "decision"):
                return 200, service.authorize_passage(body, gid)
            if action == "report":
                return 200, service.gate_report(gid, body)
            if action in ("mode", "command", "commands", "set-mode"):
                payload = dict(body)
                payload["gate"] = gid
                view = service.create_command(payload)
                return 201, view

    if method == "POST" and p and p[0] in ("authorize", "passage-authorize"):
        return 200, service.authorize_passage(body, body.get("gate"))
    if method == "POST" and p and p[0] in ("scans", "scan"):
        gate = body.get("gate") or body.get("gate_id")
        if not gate:
            raise ApiError(400, "gate_required", "/scans 需要 body.gate")
        return 200, service.gate_scan(gate, body)
    if method in ("GET", "POST") and p and p[0] in ("passages",):
        if method == "GET":
            return 200, [e for e in service.s["events"] if e["kind"] in
                         ("passage", "enter", "exit")]
        gate = body.get("gate")
        return 200, service.gate_scan(gate, body)

    # 票/团队/人 ------------------------------------------------------------
    if p and p[0] in ("tickets",):
        if method == "GET" and len(p) == 1:
            return 200, list(service.s["tickets"].values())
        if method == "POST" and len(p) == 1:
            return 201, service.create_ticket(body)

    if p and p[0] in ("passes", "groups", "group-passes"):
        if method == "GET" and len(p) == 1:
            return 200, list(service.s["passes"].values())
        if method == "POST" and len(p) == 1:
            return 201, service.create_pass(body)
        if method == "GET" and len(p) == 2:
            return 200, service.pass_view(p[1])
        if method == "POST" and len(p) == 3 and p[2] in (
                "exit-batch", "batch-exit", "exits", "leave-batch"):
            return 200, service.pass_exit_batch(p[1], body)

    if p and p[0] in ("people", "persons"):
        if method == "GET" and len(p) == 1:
            return 200, sorted(service.s["people"].keys())
        if method == "GET" and len(p) == 2:
            return 200, service.person_view(p[1])

    # 观测/人工出口 ----------------------------------------------------------
    if p and p[0] in ("observations", "records"):
        if method == "GET":
            return 200, [service._public_event(e) for e in service.s["events"]]
        if method == "POST":
            return 201, service.add_observation(body)

    if method == "POST" and p and p[0] in (
            "manual-exits", "manual_exits", "manualexits", "exit-claims", "exits-manual"):
        return 201, service.report_manual_exit(body)

    if p and p[0] in ("exits",):
        if method == "GET":
            return 200, [service._public_event(e) for e in service.s["events"]
                         if e["kind"] in ("exit", "manual_exit")]
        if method == "POST":
            # 带 credential 视为临时人工出口有凭证事实，否则记闸机离园
            if body.get("credential"):
                return 201, service.report_manual_exit(body)
            payload = dict(body)
            payload.setdefault("kind", "exit")
            return 201, service.add_observation(payload)

    # 显式实到/入园幂等口
    if p and p[0] in ("arrivals", "check-ins", "checkins", "checkin"):
        if method == "GET":
            return 200, {"actual_arrivals": len(service.s["arrivals"]),
                         "arrived_distinct": len(service.s["arrivals"]),
                         "arrivals": service.s["arrivals"]}
        if method == "POST":
            return 200, service.record_arrival(body)

    if method == "GET" and p and p[0] in (
            "reconciliation", "reconcile", "counts", "ledger", "stats"):
        return 200, service.reconciliation()
    if method == "GET" and p == ["exits", "reconciliation"]:
        return 200, service.reconciliation()

    # 巡查/清场 --------------------------------------------------------------
    if p and p[0] in ("sweeps", "sweep", "clearances"):
        if method == "GET" and len(p) == 1:
            return 200, [service.sweep_view(x["id"]) for x in service.s["sweeps"]]
        if method == "POST" and len(p) == 1:
            return 201, service.create_sweep(body)
        if len(p) == 2 and method == "GET":
            return 200, service.sweep_view(p[1])
        if len(p) == 3 and p[2] in ("supplement", "observations", "records") and method == "POST":
            return 201, service.supplement_sweep(p[1], body)

    if method == "GET" and p and p[0] in ("patrol", "worklist", "review"):
        if len(p) >= 2 and p[1] == "rounds":
            return 200, service.patrol_worklist()["next_rounds"]
        return 200, service.patrol_worklist()
    if method == "GET" and p == ["patrol", "worklist"]:
        return 200, service.patrol_worklist()
    if method == "GET" and p == ["patrol", "rounds"]:
        return 200, service.patrol_worklist()["next_rounds"]

    # 指令 ------------------------------------------------------------------
    # 兼容对端信封：POST /operations {"id","operation":"set-gate","request":{...}}
    if p == ["operations"] and method == "POST":
        op_id = body.get("id")
        operation = body.get("operation")
        req = body.get("request") if isinstance(body.get("request"), dict) else {}
        if not isinstance(op_id, str) or not op_id:
            raise ApiError(400, "invalid_request", "operations 信封需要字符串 id")
        if operation != "set-gate":
            raise ApiError(422, "unsupported_operation", f"暂只代理 set-gate，收到 {operation}")
        view = service.create_command({
            "id": op_id, "operation_id": op_id,
            "gate": req.get("gate"), "mode": req.get("mode"),
            "reason": body.get("reason", "via /operations envelope")})
        if view.get("partner_last_reply"):
            return 200, {"id": op_id, "reply": view["partner_last_reply"]}
        return 202, {"id": op_id, "status": view["desk_state"], "command": view}

    if len(p) == 2 and p[0] == "operations" and method == "GET":
        key = p[1]
        cmd = next((c for c in service.s["commands"]
                    if c["id"] == key or c["partner_operation_id"] == key), None)
        if cmd is None:
            return 404, {"error": "unknown_operation"}
        view = service.command_view(cmd["id"])
        if view["desk_state"] == "unconfirmed" and service.partner is not None:
            view = service.reconcile_command(cmd["id"])
        if view.get("partner_last_reply"):
            return 200, {"id": key, "reply": view["partner_last_reply"],
                         "desk_state": view["desk_state"]}
        return 202, {"id": key, "status": view["desk_state"], "command": view}

    if p and p[0] in ("commands", "command", "gate-commands"):
        # 静态路径优先
        if len(p) == 2 and p[1] in ("reconcile-all", "poll") and method == "POST":
            return 200, service.reconcile_all()
        if method == "GET" and len(p) == 1:
            return 200, [service.command_view(c["id"]) for c in service.s["commands"]]
        if method == "POST" and len(p) == 1:
            view = service.create_command(body)
            return 201, view
        cid = p[1]
        if method == "GET" and len(p) == 2:
            return 200, service.command_view(cid)
        if len(p) == 3 and method == "POST":
            if p[2] == "retry":
                return 200, service.retry_command(cid)
            if p[2] in ("dispatch", "send"):
                return 200, service.dispatch_command(cid)
            if p[2] in ("reconcile", "poll", "query"):
                return 200, service.reconcile_command(cid)

    if method == "POST" and p and p[0] in ("reconcile", "poll-partner"):
        return 200, service.reconcile_all()
    if method == "POST" and p == ["partner", "reconcile"]:
        return 200, service.reconcile_all()
    if method == "GET" and len(p) == 2 and p[0] == "partner-ops":
        op_id = p[1]
        return 200, service.s["partner_ops"].get(op_id) or {"id": op_id, "known": False}

    # 看板 ------------------------------------------------------------------
    if method == "GET" and p and p[0] in ("desk", "duty", "duty-board", "dispatch-board"):
        return 200, service.duty_board()
    if method == "GET" and p and p[0] in ("overview", "supervisor", "dashboard", "status"):
        return 200, service.overview()
    if method == "GET" and p and p[0] in ("ticketing", "ticket-office", "box-office"):
        return 200, service.ticketing_status()

    raise ApiError(404, "route_not_found", f"没有接口 {method} {path}",
                   {"catalog": "/"})


def make_handler(service: CanyonService):
    class Handler(BaseHTTPRequestHandler):
        server_version = "CanyonCoordination/1.0"

        def _send(self, status: int, payload):
            raw = json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(raw)))
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET,POST,DELETE,OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.end_headers()
            self.wfile.write(raw)

        def _handle(self, method: str):
            parsed = urlparse(self.path)
            query = {k: v[-1] for k, v in parse_qs(parsed.query).items()}
            body = None
            if method in ("POST", "PUT", "PATCH"):
                try:
                    length = int(self.headers.get("Content-Length", "0"))
                except ValueError:
                    length = 0
                if length > 0:
                    if length > 2 * 1024 * 1024:
                        self._send(413, {"error": "body_too_large"})
                        return
                    raw = self.rfile.read(length)
                    try:
                        body = json.loads(raw.decode("utf-8"))
                    except (ValueError, UnicodeDecodeError):
                        self._send(400, {"error": "invalid_json"})
                        return
            try:
                status, payload = dispatch(service, method, parsed.path, query, body or {})
                self._send(status, payload)
            except ApiError as exc:
                self._send(exc.status, {"error": exc.error, "message": exc.message,
                                        "details": exc.details})
            except Exception as exc:  # noqa: BLE001 - 服务端要把错误回给联调方
                self._send(500, {"error": "internal_error", "message": str(exc)})

        def do_GET(self):
            self._handle("GET")

        def do_POST(self):
            self._handle("POST")

        def do_DELETE(self):
            self._handle("DELETE")

        def do_OPTIONS(self):
            self.send_response(204)
            self.send_header("Access-Control-Allow-Origin", "*")
            self.send_header("Access-Control-Allow-Methods", "GET,POST,DELETE,OPTIONS")
            self.send_header("Access-Control-Allow-Headers", "Content-Type")
            self.end_headers()

        def log_message(self, fmt, *args):  # 保持联调输出干净
            if os.environ.get("CANYON_HTTP_LOG"):
                super().log_message(fmt, *args)

    return Handler


class CanyonHTTPServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, address, service: CanyonService):
        self.canyon_service = service
        super().__init__(address, make_handler(service))


def build_service(args) -> CanyonService:
    partner_url = (getattr(args, "partner_url", None)
                   or os.environ.get("CANYON_PARTNER_URL")
                   or os.environ.get("PARTNER_URL")
                   or os.environ.get("PARTNER_STUB_URL")
                   or "http://127.0.0.1:8765")
    partner = None if getattr(args, "no_partner", False) else HttpPartner(partner_url)

    state_path = getattr(args, "state", None) or os.environ.get("CANYON_STATE")
    registers = None
    seed_path = getattr(args, "registers", None)
    if not getattr(args, "no_seed", False):
        path = Path(seed_path) if seed_path else DEFAULT_REGISTERS
        if path.exists():
            registers = json.loads(path.read_text(encoding="utf-8"))

    # --fresh：先丢弃旧状态文件，再按台账重新播种
    if getattr(args, "fresh", False) and state_path and Path(state_path).exists():
        Path(state_path).unlink()

    # 已有状态文件时以文件为准，避免重复播种
    if state_path and Path(state_path).exists() and not getattr(args, "fresh", False):
        return CanyonService(state_path=state_path, partner=partner)
    return CanyonService(registers=registers, state_path=state_path, partner=partner)


def main(argv=None):
    parser = argparse.ArgumentParser(description="峡谷封闭协同服务端")
    parser.add_argument("--host", default=os.environ.get("CANYON_HOST", "0.0.0.0"))
    parser.add_argument("--port", type=int,
                        default=int(os.environ.get("CANYON_PORT", os.environ.get("PORT", "8000"))))
    parser.add_argument("--partner-url", default=None,
                        help="闸机对端地址，默认 http://127.0.0.1:8765")
    parser.add_argument("--no-partner", action="store_true", help="不连接对端，只保留批准态")
    parser.add_argument("--registers", default=None, help="台账 JSON，默认 fixtures/registers.json")
    parser.add_argument("--state", default=None, help="可写透的状态 JSON 路径，便于重启保留指令号")
    parser.add_argument("--no-seed", action="store_true", help="不加载演练台账")
    parser.add_argument("--fresh", action="store_true", help="忽略已有状态文件重新播种")
    parser.add_argument("--auto-reconcile", type=float, default=0.0, metavar="SECONDS",
                        help=">0 时后台周期查询 unconfirmed 指令回报；默认关闭，状态保持确定")
    args = parser.parse_args(argv)

    service = build_service(args)
    httpd = CanyonHTTPServer((args.host, args.port), service)

    if args.auto_reconcile > 0 and service.partner is not None:
        import time

        def poll_forever():
            while True:
                time.sleep(args.auto_reconcile)
                try:
                    with service.store.lock:
                        pending = [c["id"] for c in service.s["commands"]
                                   if c["status"] == "unconfirmed"]
                    for cid in pending:
                        try:
                            service.reconcile_command(cid)
                        except Exception:
                            pass
                except Exception:
                    pass

        Thread(target=poll_forever, daemon=True).start()

    print(f"峡谷协同服务监听 http://{args.host}:{args.port}", flush=True)
    print(f"接口目录 http://{args.host}:{args.port}/  值班台 /desk  总览 /overview", flush=True)
    try:
        httpd.serve_forever()
    except KeyboardInterrupt:
        pass
    finally:
        httpd.server_close()


if __name__ == "__main__":
    main()
