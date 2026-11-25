"""峡谷景区封闭—清场—分段恢复的协同领域核心（仅标准库）。

角色：
- 值班台：按路段下达封闭令、批准分段解除与闸机模式指令；
- 闸口：依据“此刻”的方向/管控状态区分 新入园 / 下游疏散 / 离园；
- 巡查：回查清场确认、需要复核的路段与游客清单。

本模块不依赖 HTTP，便于进程内测试；``dispatch`` 之外的状态变更都在这里。
所有时间使用 ISO8601 字符串，内部转成带时区的 datetime 比较。
"""
from __future__ import annotations

import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable
from urllib.error import HTTPError, URLError
from http.client import RemoteDisconnected
from http.client import HTTPConnection

# ---------------------------------------------------------------------------
# 常量
# ---------------------------------------------------------------------------

GATE_MODES = ("both", "entry", "exit-only", "closed")
# 通行流分类（闸口据此分流）
FLOW_NEW_ENTRY = "new_entry"                 # 新入园
FLOW_DOWNSTREAM = "downstream_evacuation"    # 下游疏散
FLOW_LEAVE_PARK = "leave_park"               # 离园
FLOW_TRAIL = "trail_passage"                 # 开放时的普通路段通行
FLOW_DENIED = "denied"

# 人员对账分类
PERSON_EXITED_GATE = "exited_gate"
PERSON_EXITED_MANUAL = "exited_manual_credentialed"
PERSON_INSIDE = "confirmed_inside"
PERSON_UNKNOWN_SEGMENT = "segment_unconfirmed"
PERSON_NOT_OBSERVED = "not_observed"

EXIT_SEGMENT = "exit"
OUTSIDE_SEGMENT = "visitor"  # 游客中心/闸外一侧，视为园外


class ApiError(Exception):
    def __init__(self, status: int = 400, error: str = "bad_request",
                 message: str = "", details: dict | None = None):
        super().__init__(message or error)
        self.status = status
        self.error = error
        self.message = message or error
        self.details = details or {}


# ---------------------------------------------------------------------------
# 工具
# ---------------------------------------------------------------------------

def now_iso() -> str:
    return datetime.now(timezone.utc).astimezone().isoformat(timespec="seconds")


def parse_ts(value: Any) -> datetime | None:
    if value is None or value == "":
        return None
    if isinstance(value, datetime):
        dt = value
    else:
        text = str(value).strip()
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        try:
            dt = datetime.fromisoformat(text)
        except ValueError as exc:
            raise ApiError(400, "invalid_time", f"无法解析时间 {value!r}") from exc
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt


def iso_or_none(dt: datetime | None) -> str | None:
    return dt.isoformat() if dt else None


def canonical(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":"))


def mode_allows(mode: str | None, direction_kind: str) -> bool:
    """direction_kind: 'entry' | 'exit'。"""
    if mode == "both":
        return True
    if mode == "entry":
        return direction_kind == "entry"
    if mode == "exit-only":
        return direction_kind == "exit"
    return False  # closed / 未知


# ---------------------------------------------------------------------------
# 状态存储（JSON 文件可写透，重启业务服务后指令幂等号仍在）
# ---------------------------------------------------------------------------

def default_state() -> dict:
    return {
        "version": 1,
        "segments": [],
        "edges": [],
        "closure_orders": [],
        "barriers": [],
        "gates": {},
        "passes": {},
        "tickets": {},
        "people": {},
        "events": [],
        "arrivals": {},
        "sweeps": [],
        "commands": [],
        "partner_ops": {},
        "topology_events": [],
        "counters": {},
        "meta": {"created_at": now_iso(), "seeded": False},
    }


class Store:
    def __init__(self, path: str | Path | None = None):
        self.path = Path(path) if path else None
        self.lock = threading.RLock()
        if self.path and self.path.exists():
            self.state = json.loads(self.path.read_text(encoding="utf-8"))
        else:
            self.state = default_state()

    def save_locked(self) -> None:
        if not self.path:
            return
        self.path.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.path.with_suffix(self.path.suffix + ".tmp")
        tmp.write_text(json.dumps(self.state, ensure_ascii=False, indent=2),
                       encoding="utf-8")
        tmp.replace(self.path)

    def next_id(self, prefix: str) -> str:
        counters = self.state["counters"]
        counters[prefix] = int(counters.get(prefix, 0)) + 1
        return f"{prefix}-{counters[prefix]}"


# ---------------------------------------------------------------------------
# 对端（闸机协议桩）HTTP 客户端
# ---------------------------------------------------------------------------

class HttpPartner:
    """与 partner_stub 的 /operations 协议一致。

    关键：发往对端的 request 只能含样例约定的键，否则桩按 422 拒绝。
    """

    def __init__(self, base_url: str = "http://127.0.0.1:8765", timeout: float = 3.0):
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _connection(self):
        from urllib.parse import urlparse
        url = urlparse(self.base_url)
        return HTTPConnection(url.hostname, url.port or 80, timeout=self.timeout)

    def post_operation(self, op_id: str, operation: str, request: dict) -> tuple[str, Any]:
        body = json.dumps({"id": op_id, "operation": operation, "request": request},
                          ensure_ascii=False).encode("utf-8")
        conn = self._connection()
        try:
            conn.request("POST", "/operations", body,
                         {"Content-Type": "application/json"})
            resp = conn.getresponse()
            raw = resp.read()
            if resp.status == 200:
                return "reply", json.loads(raw.decode("utf-8"))["reply"]
            try:
                payload = json.loads(raw.decode("utf-8"))
            except Exception:
                payload = {}
            return "http_error", {"status": resp.status, **payload}
        except RemoteDisconnected:
            # 桩的 commit_disconnect：对端可能已接单提交，但本次 HTTP 无回应
            return "disconnected", None
        except (URLError, OSError, TimeoutError) as exc:
            return "unreachable", {"error": "partner_unreachable", "detail": str(exc)}
        finally:
            conn.close()

    def get_operation(self, op_id: str) -> tuple[str, Any]:
        conn = self._connection()
        try:
            conn.request("GET", f"/operations/{op_id}")
            resp = conn.getresponse()
            raw = resp.read()
            payload = json.loads(raw.decode("utf-8"))
            if resp.status == 200:
                return "reply", payload["reply"]
            return "not_found", payload
        except (URLError, OSError, TimeoutError, RemoteDisconnected) as exc:
            return "unreachable", {"error": "partner_unreachable", "detail": str(exc)}
        finally:
            conn.close()


# ---------------------------------------------------------------------------
# 业务服务
# ---------------------------------------------------------------------------

class CanyonService:
    def __init__(self, registers: dict | None = None, state_path: str | Path | None = None,
                 partner: Any | None = None, clock: Callable[[], datetime] | None = None):
        self.store = Store(state_path)
        self.partner = partner  # None 时只批准不外发
        self._clock = clock or (lambda: datetime.now(timezone.utc).astimezone())
        if registers is not None and not self.store.state["meta"].get("seeded"):
            self.seed_from_registers(registers)

    # -- 基础 -------------------------------------------------------------

    @property
    def s(self) -> dict:
        return self.store.state

    def _now(self) -> datetime:
        return self._clock()

    def _now_iso(self) -> str:
        return iso_or_none(self._now()) or now_iso()

    def _persist(self) -> None:
        self.store.save_locked()

    def _edge_id(self, u: str, v: str) -> str:
        return f"edge:{u}->{v}"

    def _find_edge(self, u: str, v: str) -> dict | None:
        eid = self._edge_id(u, v)
        for edge in self.s["edges"]:
            if edge["id"] == eid:
                return edge
        return None

    def _get_gate(self, gate_id: str) -> dict:
        gate = self.s["gates"].get(gate_id)
        if gate is None:
            raise ApiError(404, "gate_not_found", f"未知闸口 {gate_id}")
        return gate

    def _ensure_person(self, person_id: str | None) -> dict:
        if not person_id:
            raise ApiError(400, "person_required", "必须提供 person 游客编号")
        person_id = str(person_id)
        person = self.s["people"].get(person_id)
        if person is None:
            person = {"id": person_id, "created_at": self._now_iso()}
            self.s["people"][person_id] = person
        return person

    # -- 演练台账播种 ------------------------------------------------------

    def seed_from_registers(self, reg: dict) -> None:
        with self.store.lock:
            s = self.s
            s["segments"] = list(reg.get("segments", []))

            for pair in reg.get("paths", []):
                u, v = pair[0], pair[1]
                if self._find_edge(u, v) is None:
                    s["edges"].append({
                        "id": self._edge_id(u, v), "from": u, "to": v,
                        "kind": "path", "open": True, "opens_at": None,
                    })
            alt_time = reg.get("alternate_open_time")
            alternate = reg.get("alternate", [])
            # 台账里 alternate 既可能是一对 ["u","v"]，也可能是若干对的列表
            alt_pairs: list = []
            if alternate and isinstance(alternate[0], str):
                alt_pairs = [alternate]
            else:
                alt_pairs = alternate
            for pair in alt_pairs:
                u, v = pair[0], pair[1]
                opens = parse_ts(alt_time)
                s["edges"].append({
                    "id": self._edge_id(u, v), "from": u, "to": v,
                    "kind": "alternate",
                    # 台账是 10:51 之后的当前快照：旁路已经临时打开
                    "open": True, "opens_at": alt_time,
                })
                s["topology_events"].append({
                    "id": self.store.next_id("topo"),
                    "kind": "alternate_opened",
                    "edge": self._edge_id(u, v), "from": u, "to": v,
                    "at": alt_time,
                    "note": "上游旁路临时打开（演练台账）",
                })

            closed = list(reg.get("closed", []))
            if closed:
                s["closure_orders"].append({
                    "id": "closure-current",
                    "segments": closed,
                    "lifted": [],
                    "lifts": [],
                    "status": "active",
                    "issued_at": "2028-07-03T10:00:00+08:00",
                    "source": "fixtures/registers.json",
                    "note": "值班台按路段下达的封闭范围（演练播种）",
                })

            for gid, g in reg.get("gates", {}).items():
                u, v = g["edge"][0], g["edge"][1]
                entry_dir, exit_dir = self.derive_orientation(u, v)
                mode = g.get("mode", "both")
                s["gates"][gid] = {
                    "id": gid, "edge": [u, v],
                    "entry_dir": entry_dir, "exit_dir": exit_dir,
                    "seed_mode": mode,
                    "reported_mode": mode,       # 台账已知的现场模式
                    "desired_mode": mode,
                    "gate_version": None,        # 尚未经对端回报确认版本
                    "healthy": None,
                    "last_report_at": None,
                    "latest_command_id": None,
                }

            for p in reg.get("passes", []):
                pid = p["pass"]
                members = list(p.get("people", []))
                for m in members:
                    self._ensure_person(m)
                s["passes"][pid] = {
                    "id": pid, "members": members,
                    "leader": p.get("leader"),
                    "kind": p.get("kind", "group"),
                }

            seen_exit = set(reg.get("seen_exit", []))
            manual_claims = set(reg.get("manual_exit_claim", []))
            for i, obs in enumerate(reg.get("person_observations", [])):
                person = obs["person"]
                self._ensure_person(person)
                kind = obs["kind"]
                event = {
                    "id": f"obs-{i + 1}",
                    "person": person,
                    "kind": kind,
                    "segment": obs.get("segment"),
                    "at": obs.get("at"),
                    "source": "person_observations",
                    "gate": obs.get("gate"),
                    "credential": None,
                    "credential_provided": False,
                }
                if kind == "exit" and person in seen_exit:
                    event["gate_seen"] = True
                    event["source"] = "gate_record+seen_exit"
                if kind == "manual_exit" or person in manual_claims and kind == "manual_exit":
                    event["credential"] = f"drill-voucher-{person}"
                    event["credential_provided"] = True
                    event["source"] = "manual_exit_claim"
                s["events"].append(event)
                if kind == "enter":
                    self._mark_arrival_locked(person, event)

            # 若台账只在 manual_exit_claim 列了人但没有对应 observation，补一条凭证事实
            for person in manual_claims:
                exists = any(e["person"] == person and e["kind"] == "manual_exit"
                             for e in s["events"])
                if not exists:
                    self._ensure_person(person)
                    s["events"].append({
                        "id": self.store.next_id("evt"),
                        "person": person, "kind": "manual_exit",
                        "segment": EXIT_SEGMENT,
                        "at": reg.get("sweep_time"),
                        "source": "manual_exit_claim",
                        "gate": None,
                        "credential": f"drill-voucher-{person}",
                        "credential_provided": True,
                    })

            sweep = reg.get("sweep")
            if sweep:
                sw_time = reg.get("sweep_time")
                segments = list(sweep.get("segments", []))
                record = {
                    "id": sweep.get("id", "sweep-1"),
                    "segments_inspected": segments,
                    "at": sw_time,
                    "reported_at": sw_time,
                    "observed_before_alternate": bool(sweep.get("observed_before_alternate")),
                    "evidence": sweep.get("evidence", "演练台账巡查记录"),
                    "source": "fixtures/registers.json",
                    "reachable_scope_at_report": self.reachable_from(
                        segments, at=parse_ts(sw_time)),
                    "created_at": sw_time,
                }
                s["sweeps"].append(record)

            s["meta"]["seeded"] = True
            s["meta"]["registers_loaded_at"] = self._now_iso()
            self._persist()

    @staticmethod
    def derive_orientation(u: str, v: str) -> tuple[list[str], list[str]]:
        """根据闸口所在边推导“入园方向/出园方向”。

        - 与 visitor（闸外游客中心）相邻：visitor -> 景区 为入园；
        - 与 exit 相邻：通往 exit 为出园；
        - 内部连接段默认边的左->右为入园/正向。
        """
        if u == OUTSIDE_SEGMENT:
            entry = [u, v]
        elif v == OUTSIDE_SEGMENT:
            entry = [v, u]
        elif v == EXIT_SEGMENT:
            entry = [EXIT_SEGMENT, u]  # 反向无实际入园意义，但保持方向完整
        elif u == EXIT_SEGMENT:
            entry = [u, v]
        else:
            entry = [u, v]
        exit_dir = [entry[1], entry[0]]
        return entry, exit_dir

    # -- 到达/实到人数去重 -------------------------------------------------

    def record_arrival(self, payload: dict) -> dict:
        """显式“实到/入园扫描”幂等口：同一游客永远只使实到人数 +1。"""
        person_id = payload.get("person")
        self._ensure_person(person_id)
        with self.store.lock:
            before = len(self.s["arrivals"])
            evt_id = payload.get("id") or payload.get("scan_id") or self.store.next_id("evt")
            existing = next((e for e in self.s["events"] if e["id"] == evt_id
                             or (payload.get("scan_id") and e.get("scan_id") == payload.get("scan_id"))),
                            None)
            if existing is not None:
                counted = False
                duplicate_request = True
            else:
                evt = {
                    "id": evt_id, "person": person_id, "kind": "enter",
                    "segment": payload.get("segment") or "gorge",
                    "at": payload.get("at"), "gate": payload.get("gate"),
                    "source": payload.get("source", "arrival_scan"),
                    "scan_id": payload.get("scan_id"),
                }
                counted = self._append_event_locked(evt)
                duplicate_request = False
                self._link_ticket_locked(person_id)
            self._persist()
            after = len(self.s["arrivals"])
            return {
                "person": person_id,
                "arrival_counted": counted,
                "duplicate": not counted and not duplicate_request,
                "duplicate_request": duplicate_request,
                "actual_arrivals": after,
                "arrived_distinct": after,
                "changed": after != before,
            }

    def _mark_arrival_locked(self, person: str, event: dict) -> bool:
        arrivals = self.s["arrivals"]
        if person in arrivals:
            return False
        arrivals[person] = {
            "at": event.get("at") or self._now_iso(),
            "event_id": event.get("id"),
            "gate": event.get("gate"),
        }
        return True

    # -- 拓扑与可达性 ------------------------------------------------------

    def edge_open_at(self, edge: dict, at: datetime | None) -> bool:
        if edge["kind"] == "path":
            return True
        opens_at = parse_ts(edge.get("opens_at"))
        if opens_at is not None:
            if at is None:
                return bool(edge.get("open", True))
            return opens_at <= at
        return bool(edge.get("open", False))

    def forward_edges(self, at: datetime | None = None) -> list[dict]:
        return [e for e in self.s["edges"] if self.edge_open_at(e, at)]

    def reachable_from(self, starts: str | list[str],
                       at: datetime | None = None) -> list[str]:
        """沿法定左->右方向（含当时已打开的旁路）求可达节点。"""
        if isinstance(starts, str):
            starts = [starts]
        graph: dict[str, list[str]] = {}
        for e in self.forward_edges(at):
            graph.setdefault(e["from"], []).append(e["to"])
        seen: set[str] = set()
        stack = list(starts)
        while stack:
            node = stack.pop()
            if node in seen:
                continue
            seen.add(node)
            stack.extend(graph.get(node, []))
        return sorted(seen)

    def _barrier_blocks_forward(self, u: str, v: str) -> dict | None:
        eid = self._edge_id(u, v)
        for b in self.s["barriers"]:
            if b.get("removed"):
                continue
            edge = b.get("edge") or []
            hit = b.get("edge_id") == eid or (len(edge) == 2 and edge[0] == u and edge[1] == v)
            if hit and b.get("blocks", "forward") in ("forward", "both", "entry"):
                return b
        return None

    def _gate_on_edge(self, u: str, v: str) -> dict | None:
        for gate in self.s["gates"].values():
            a, b = gate["edge"]
            if (a, b) == (u, v) or (a, b) == (v, u):
                return gate
        return None

    def connection_passable_for_entry(self, u: str, v: str,
                                      mode_overlay: dict | None = None) -> tuple[bool, list[str]]:
        """新入园游客沿 u->v 正向移动时，该连接段是否敞开。

        开放连接段 = 拓扑边开放 + 无管控屏障 + 所在闸机当前模式允许该方向。
        """
        reasons: list[str] = []
        edge = self._find_edge(u, v)
        if edge is None:
            return False, ["edge_absent"]
        if edge["kind"] == "alternate" and not edge.get("open", False):
            return False, ["alternate_closed"]
        barrier = self._barrier_blocks_forward(u, v)
        if barrier:
            return False, [f"barrier:{barrier['id']}"]
        gate = self._gate_on_edge(u, v)
        if gate is not None:
            mode = (mode_overlay or {}).get(gate["id"], gate.get("reported_mode"))
            direction_kind = self._direction_kind(gate, u, v)
            if direction_kind and not mode_allows(mode, direction_kind):
                return False, [f"gate_mode:{gate['id']}={mode}"]
        return True, reasons

    @staticmethod
    def _direction_kind(gate: dict, u: str, v: str) -> str | None:
        if gate.get("entry_dir") == [u, v]:
            return "entry"
        if gate.get("exit_dir") == [u, v]:
            return "exit"
        return None

    def entry_reachability(self, origin: str = OUTSIDE_SEGMENT,
                           mode_overlay: dict | None = None) -> dict:
        """从新入园起点（通常 visitor）出发，经“开放连接段”能到达哪里。"""
        if origin not in self.s["segments"]:
            return {"checked": False, "origin": origin, "reachable": [], "routes": {}}
        graph: dict[str, list[tuple[str, list[str]]]] = {}
        for edge in self.s["edges"]:
            u, v = edge["from"], edge["to"]
            ok, why = self.connection_passable_for_entry(u, v, mode_overlay)
            if ok:
                graph.setdefault(u, []).append((v, edge["id"]))
        seen = {origin}
        parent: dict[str, tuple[str, str]] = {}
        stack = [origin]
        while stack:
            u = stack.pop()
            for v, eid in graph.get(u, []):
                if v not in seen:
                    seen.add(v)
                    parent[v] = (u, eid)
                    stack.append(v)
        routes: dict[str, list[str]] = {}
        for node in seen:
            if node == origin:
                routes[node] = []
                continue
            path: list[str] = []
            cur = node
            while cur != origin:
                prev, eid = parent[cur]
                path.append(eid)
                cur = prev
            routes[node] = list(reversed(path))
        return {"checked": True, "origin": origin, "reachable": sorted(seen), "routes": routes}

    # -- 封闭令 ------------------------------------------------------------

    def active_order(self, closure_id: str | None = None) -> dict:
        orders = self.s["closure_orders"]
        if closure_id:
            for o in orders:
                if o["id"] == closure_id:
                    return o
            raise ApiError(404, "closure_not_found", f"未知封闭令 {closure_id}")
        active = [o for o in orders if o["status"] in ("active", "partially_lifted")]
        if not active:
            raise ApiError(404, "no_active_closure", "当前没有生效中的封闭令")
        return active[-1]

    def closed_now(self, order: dict) -> set[str]:
        return set(order["segments"]) - set(order.get("lifted", []))

    def create_closure(self, payload: dict) -> dict:
        segments = payload.get("segments")
        if not isinstance(segments, list) or not segments:
            raise ApiError(400, "segments_required", "值班台必须按路段下达封闭范围 segments[]")
        unknown = [x for x in segments if x not in self.s["segments"]]
        if unknown:
            raise ApiError(422, "unknown_segments", f"台账中没有路段 {unknown}",
                           {"segments": self.s["segments"]})
        with self.store.lock:
            cid = payload.get("id") or self.store.next_id("closure")
            if any(o["id"] == cid for o in self.s["closure_orders"]):
                raise ApiError(409, "closure_id_conflict", f"封闭令 id {cid} 已存在")
            order = {
                "id": cid,
                "segments": list(dict.fromkeys(segments)),
                "lifted": [],
                "lifts": [],
                "status": "active",
                "issued_at": payload.get("at") or self._now_iso(),
                "issued_by": payload.get("by", "duty-desk"),
                "note": payload.get("note", ""),
            }
            self.s["closure_orders"].append(order)
            self._persist()
            return order

    # -- 封闭执行：计算并下发各闸口此刻应处的模式 ----------------------------

    def closure_gate_plan(self, order: dict) -> list[dict]:
        """按当前封闭范围推导每个闸口应被确保的模式。

        - 出口边界闸（出园方向通向 exit/visitor）：封闭执行期间确保 exit-only，
          既保留离园/疏散方向，又不放新客；
        - 入园会经开放连接段抵达当前封闭段的闸：同样切 exit-only；
        - 其余闸口：维持当前期望模式。
        """
        closed = self.closed_now(order)
        plan = []
        for gid, gate in self.s["gates"].items():
            outlet = gate.get("exit_dir", [None, None])[1] in (EXIT_SEGMENT, OUTSIDE_SEGMENT)
            safety = self.entry_reachability(origin=gate["entry_dir"][0])
            reaches = sorted(set(safety.get("reachable", [])) & closed)
            entry_unsafe = bool(reaches) or gate["entry_dir"][1] in closed
            if outlet or entry_unsafe:
                mandated = "exit-only"
                reasons = []
                if outlet:
                    reasons.append("outlet_boundary_keep_egress_open")
                if reaches:
                    reasons.append("entry_reaches_closed:" + ",".join(reaches))
                if gate["entry_dir"][1] in closed:
                    reasons.append(f"destination_{gate['entry_dir'][1]}_closed")
            else:
                mandated = gate.get("desired_mode") or gate.get("reported_mode") or "both"
                reasons = ["entry_basin_clear_keep_current_mode"]
            plan.append({"gate": gid, "mandated_mode": mandated,
                         "current_reported_mode": gate.get("reported_mode"),
                         "gate_version": gate.get("gate_version"),
                         "outlet": outlet, "entry_would_reach_closed": reaches,
                         "reasons": reasons,
                         "command_needed": mandated != gate.get("reported_mode")
                                           or gate.get("gate_version") is None})
        return plan

    def execute_closure(self, payload: dict, closure_id: str | None = None) -> dict:
        order = self.active_order(closure_id or payload.get("closure_id"))
        if order.get("execution") and not payload.get("force"):
            exe = order["execution"]
            return {**exe, "idempotent_replay": True,
                    "commands": [self.command_view(cid) for cid in exe["command_ids"]]}

        plan = self.closure_gate_plan(order)
        dispatch = payload.get("dispatch", True)
        only_changed = payload.get("only_changed", False)
        command_ids: list[str] = []
        commands = []
        for item in plan:
            if item["mandated_mode"] != "exit-only":
                continue
            if only_changed and not item["command_needed"]:
                continue
            cid = f"exec-{order['id']}-{item['gate']}"
            existing = next((c for c in self.s["commands"] if c["id"] == cid), None)
            if existing is None:
                view = self.create_command({
                    "id": cid, "gate": item["gate"], "mode": "exit-only",
                    "reason": f"执行封闭令 {order['id']}：{';'.join(item['reasons'])}",
                    "dispatch": dispatch})
            else:
                view = self.command_view(cid)
                if dispatch and view["desk_state"] == "unconfirmed" and payload.get("retry_pending"):
                    view = self.retry_command(cid)
            command_ids.append(cid)
            commands.append(view)

        execution = {
            "at": self._now_iso(), "by": payload.get("by", "duty-desk"),
            "plan": plan, "command_ids": command_ids,
        }
        with self.store.lock:
            order["execution"] = execution
            self._persist()
        return {**execution, "commands": commands}

    # -- 人员事件与对账 -----------------------------------------------------

    def add_observation(self, payload: dict) -> dict:
        person = self._ensure_person(payload.get("person"))
        kind = payload.get("kind", "inside")
        if kind not in ("enter", "exit", "manual_exit", "inside", "passage", "denied_scan"):
            raise ApiError(400, "invalid_event_kind", f"未知事件类型 {kind}")
        with self.store.lock:
            eid = payload.get("id") or self.store.next_id("evt")
            request_fingerprint = canonical(
                {k: v for k, v in payload.items() if k != "id"})
            for old in self.s["events"]:
                if old["id"] == eid:
                    if request_fingerprint == old.get("_request_canonical"):
                        return {"event": self._public_event(old), "duplicate_request": True}
                    raise ApiError(409, "event_id_conflict", f"事件 id {eid} 已用于不同内容")
            event = {
                "id": eid,
                "person": person["id"],
                "kind": kind,
                "segment": payload.get("segment"),
                "at": payload.get("at") or self._now_iso(),
                "source": payload.get("source", "observation"),
                "gate": payload.get("gate"),
                "credential": payload.get("credential"),
                "credential_provided": bool(payload.get("credential")),
                "supplements_sweep": payload.get("supplements_sweep"),
                "received_at": self._now_iso(),
                "_request_canonical": request_fingerprint,
            }
            self.s["events"].append(event)
            arrival_changed = False
            if kind == "enter":
                arrival_changed = self._mark_arrival_locked(person["id"], event)
            self._persist()
            return {"event": event, "arrival_counted": arrival_changed}

    def report_manual_exit(self, payload: dict) -> dict:
        """临时人工出口上报“有凭证”的离园事实。"""
        if not payload.get("credential"):
            raise ApiError(400, "credential_required",
                           "人工出口离园必须携带凭证 credential（票号/团队凭证/登记号）")
        body = dict(payload)
        body["kind"] = "manual_exit"
        body.setdefault("source", "manual_exit_report")
        body.setdefault("segment", EXIT_SEGMENT)
        result = self.add_observation(body)
        result["reconciliation_hint"] = "已登记有凭证离园事实；若与闸机记录冲突，以对账分类为准"
        return result

    def person_view(self, person_id: str) -> dict:
        self._ensure_person(person_id)
        return self.reconcile_person(person_id)

    def reconcile_person(self, person_id: str) -> dict:
        events = [e for e in self.s["events"] if e["person"] == person_id
                  and e["kind"] != "denied_scan"]
        events.sort(key=lambda e: (parse_ts(e.get("at")) or datetime.min.replace(tzinfo=timezone.utc),
                                   e["id"]))
        exits = [e for e in events if e["kind"] in ("exit", "manual_exit")]
        presences = [e for e in events if e["kind"] in ("enter", "inside", "passage")]
        last_exit = exits[-1] if exits else None
        last_presence = presences[-1] if presences else None

        status = PERSON_NOT_OBSERVED
        reasons: list[str] = []
        possible_segments: list[str] = []
        current_segment = None
        exit_source = None

        le_t = parse_ts(last_exit.get("at")) if last_exit else None
        lp_t = parse_ts(last_presence.get("at")) if last_presence else None

        if last_exit and (not last_presence or le_t >= lp_t):
            if last_exit["kind"] == "exit":
                status = PERSON_EXITED_GATE
                exit_source = "gate"
            else:
                status = PERSON_EXITED_MANUAL
                exit_source = "manual_credentialed"
        elif last_presence and last_exit and lp_t > le_t:
            # 离园事实之后又出现现场记录
            if last_exit["kind"] == "manual_exit" and last_presence.get("source", "").startswith(
                    ("gate", "person_observations", "scan", "observation")):
                status = PERSON_UNKNOWN_SEGMENT
                reasons.append("manual_exit_claim_then_later_presence_record")
                possible_segments = sorted({
                    e.get("segment") for e in presences
                    if parse_ts(e.get("at")) and parse_ts(e.get("at")) > le_t
                    and e.get("segment")
                } | {last_presence.get("segment")} - {None})
                possible_segments = [x for x in possible_segments if x]
            else:
                # 同源有序记录或正常重新入园：按最新现场记录处理
                status = PERSON_INSIDE
                current_segment = last_presence.get("segment")
                reasons.append("ordered_latest_presence_record")
        elif last_presence:
            status = PERSON_INSIDE
            current_segment = last_presence.get("segment")
        else:
            status = PERSON_NOT_OBSERVED

        if status == PERSON_UNKNOWN_SEGMENT and not possible_segments:
            possible_segments = [last_presence.get("segment")] if last_presence.get("segment") else []

        arrival = self.s["arrivals"].get(person_id)
        return {
            "person": person_id,
            "status": status,
            "current_segment": current_segment,
            "possible_segments": possible_segments,
            "exit_source": exit_source,
            "arrived": arrival is not None,
            "arrival": arrival,
            "reasons": reasons,
            "last_exit": self._public_event(last_exit),
            "last_presence": self._public_event(last_presence),
            "event_count": len(events),
        }

    @staticmethod
    def _public_event(e: dict | None) -> dict | None:
        if e is None:
            return None
        return {k: v for k, v in e.items() if not k.startswith("_")}

    def reconciliation(self) -> dict:
        people = sorted(self.s["people"].keys())
        items = [self.reconcile_person(p) for p in people]
        inside = [i for i in items if i["status"] == PERSON_INSIDE]
        unknown = [i for i in items if i["status"] == PERSON_UNKNOWN_SEGMENT]
        out_gate = [i for i in items if i["status"] == PERSON_EXITED_GATE]
        out_manual = [i for i in items if i["status"] == PERSON_EXITED_MANUAL]
        not_seen = [i for i in items if i["status"] == PERSON_NOT_OBSERVED]

        by_segment: dict[str, int] = {}
        for i in inside:
            seg = i.get("current_segment") or "unknown"
            by_segment[seg] = by_segment.get(seg, 0) + 1

        arrived = len(self.s["arrivals"])
        tickets_not_entered = sum(
            1 for t in self.s["tickets"].values()
            if t.get("person") and t["person"] not in self.s["arrivals"]
            and t.get("state", "sold") != "used")
        return {
            "total_known_people": len(items),
            # 实到人数：按游客编号去重，重复扫描同一人只改变一次
            "actual_arrivals": arrived,
            "arrived_distinct": arrived,
            "arrival_count": arrived,
            "tickets_not_entered": tickets_not_entered,
            # 离园
            "exited_total": len(out_gate) + len(out_manual),
            "exited_via_gate": len(out_gate),
            "exited_via_manual_credentialed": len(out_manual),
            # 题目特别要求区分的两本账
            "confirmed_inside": len(inside),
            "still_inside_count": len(inside),
            "inside_count": len(inside),
            "in_park_confirmed": len(inside),
            "segment_unconfirmed": len(unknown),
            "location_unconfirmed_count": len(unknown),
            "unknown_segment_count": len(unknown),
            "unconfirmed_count": len(unknown),
            # 其余知情状态
            "not_observed": len(not_seen),
            "inside_by_segment": by_segment,
            # 未出现无争议出口记录的人，都仍在“在园名册”口径内，不能自动划掉
            "on_park_roster": len(inside) + len(unknown) + len(not_seen),
            "items": items,
            "labels_zh": {
                "actual_arrivals": "实到人数（同一游客重复扫描只计一次）",
                "confirmed_inside": "仍明确在园内的人数",
                "segment_unconfirmed": "与闸机记录冲突、尚不能确认在哪一段的人数",
                "exited_via_manual_credentialed": "凭人工出口凭证离园人数（待与闸机记录核对）",
                "on_park_roster": "在园名册口径：没有无争议出口记录者均保留",
            },
        }

    # -- 团队/票 -----------------------------------------------------------

    def create_pass(self, payload: dict) -> dict:
        pid = payload.get("id") or self.store.next_id("pass")
        members = payload.get("members") or payload.get("people") or []
        if not isinstance(members, list) or not members:
            raise ApiError(400, "members_required", "团队凭证需要 members[] 团员编号")
        with self.store.lock:
            if pid in self.s["passes"]:
                raise ApiError(409, "pass_exists", f"团队凭证 {pid} 已存在")
            for m in members:
                self._ensure_person(m)
            record = {"id": pid, "members": list(members),
                      "leader": payload.get("leader"), "kind": payload.get("kind", "group")}
            self.s["passes"][pid] = record
            self._persist()
            return self.pass_view(pid)

    def pass_view(self, pid: str) -> dict:
        p = self.s["passes"].get(pid)
        if p is None:
            raise ApiError(404, "pass_not_found", f"未知团队凭证 {pid}")
        members = [self.reconcile_person(m) for m in p["members"]]
        arrived = sum(1 for m in members if m["arrived"])
        exited = sum(1 for m in members if m["status"] in
                     (PERSON_EXITED_GATE, PERSON_EXITED_MANUAL))
        return {
            **p,
            "member_count": len(members),
            "arrived_count": arrived,
            "exited_count": exited,
            "still_accounted_inside": len(members) - exited,
            "members_view": members,
            "rule": "领票人/团长一人离园不代表其他团员离园，按每名团员自己的记录计算",
        }

    def pass_exit_batch(self, pid: str, payload: dict) -> dict:
        """团体“分批出园”：只给本批 members[] 逐人记离园，绝不连带其他团员。"""
        p = self.s["passes"].get(pid)
        if p is None:
            raise ApiError(404, "pass_not_found", f"未知团队凭证 {pid}")
        batch = payload.get("members")
        if not isinstance(batch, list) or not batch:
            raise ApiError(400, "members_required",
                            "分批出园必须显式给出本批 members[]；团长一人扫描不代表全团")
        unknown = [m for m in batch if m not in p["members"]]
        if unknown:
            raise ApiError(422, "members_not_in_pass",
                           f"{unknown} 不属于团队凭证 {pid}")
        kind = "manual_exit" if payload.get("credential") or payload.get("manual") else "exit"
        recorded = []
        with self.store.lock:
            for m in batch:
                evt = {
                    "id": self.store.next_id("evt"),
                    "person": m, "kind": kind,
                    "segment": payload.get("segment", EXIT_SEGMENT),
                    "at": payload.get("at"), "gate": payload.get("gate"),
                    "source": payload.get("source", "group_batch_exit"),
                    "credential": payload.get("credential"),
                }
                self._append_event_locked(evt)
                recorded.append(self._public_event(self.s["events"][-1]))
            self._persist()
        return {"pass": pid, "batch_size": len(batch), "events": recorded,
                "pass_view": self.pass_view(pid)}

    def gate_traffic(self, gate_id: str) -> dict:
        """该闸口“此刻”三类流向的放行结论摘要（方向 + 入园安全）。"""
        gate = self._get_gate(gate_id)
        mode = gate.get("reported_mode") or gate.get("seed_mode")
        entry_phys = mode_allows(mode, "entry")
        exit_phys = mode_allows(mode, "exit")
        safety = self.entry_reachability(origin=gate["entry_dir"][0])
        orders = [o for o in self.s["closure_orders"]
                  if o["status"] in ("active", "partially_lifted")]
        closed: set[str] = set()
        for o in orders:
            closed |= self.closed_now(o)
        reaches = sorted(set(safety.get("reachable", [])) & closed)
        entry_admission = entry_phys and not reaches
        return {
            "gate": gate_id,
            "mode": mode,
            "entry_direction": gate["entry_dir"],
            "exit_direction": gate["exit_dir"],
            "physical_entry_open": entry_phys,
            "physical_exit_open": exit_phys,
            "new_entry_admitted_now": entry_admission,
            "exit_released_now": exit_phys,
            "downstream_evacuation_authorized": True,  # 业务上永不因封闭困人
            "entry_would_reach_closed": reaches,
            "flows_zh": {
                "new_entry": "新入园" + ("放行" if entry_admission else "暂不放行"),
                "downstream_evacuation": "下游疏散优先放行（封闭不剥夺疏散权）",
                "leave_park": "离园" + ("闸机方向开" if exit_phys else "需人工/应急释放"),
            },
        }

    def create_ticket(self, payload: dict) -> dict:
        tid = payload.get("id") or self.store.next_id("ticket")
        person = payload.get("person")
        if person:
            self._ensure_person(person)
        with self.store.lock:
            if tid in self.s["tickets"]:
                raise ApiError(409, "ticket_exists", f"票 {tid} 已存在")
            ticket = {
                "id": tid,
                "person": person,
                "pass_id": payload.get("pass_id"),
                "state": payload.get("state", "sold"),  # sold=买过票没进园
                "sold_at": payload.get("at") or self._now_iso(),
            }
            self.s["tickets"][tid] = ticket
            self._persist()
            return ticket

    # -- 闸口方向与通行授权 -------------------------------------------------

    def resolve_direction(self, gate: dict, payload: dict) -> tuple[str, str, str]:
        """返回 (u, v, direction_kind)。"""
        u0, v0 = gate["edge"]
        wanted = payload.get("direction")
        if payload.get("from") and payload.get("to"):
            u, v = payload["from"], payload["to"]
        elif wanted in ("entry", "in"):
            u, v = gate["entry_dir"]
        elif wanted in ("exit", "out"):
            u, v = gate["exit_dir"]
        elif wanted == "forward":
            u, v = u0, v0
        elif wanted == "backward":
            u, v = v0, u0
        else:
            # 依据游客最后已知位置推断其站在边的哪一端
            person_id = payload.get("person")
            view = self.reconcile_person(person_id) if person_id in self.s["people"] else None
            seg = (view or {}).get("current_segment")
            if seg == u0:
                u, v = u0, v0
            elif seg == v0:
                u, v = v0, u0
            else:
                u, v = gate["entry_dir"]
        kind = self._direction_kind(gate, u, v) or "passage"
        return u, v, kind

    def egress_routes(self, person_id: str) -> list[dict]:
        """在不删除封闭路段的疏散图上求到 exit/visitor 的路线。

        封闭不剥夺疏散权：法定正向 path、已开旁路、闸机出园方向都可走；
        屏障只提示需人工释放，不把路线从“授权”里删掉（不能困人）。
        """
        view = self.reconcile_person(person_id)
        start = view.get("current_segment")
        if not start:
            # 冲突导致段不明时，用可能段分别求路
            candidates = view.get("possible_segments") or []
            routes: list[dict] = []
            for seg in candidates:
                routes.extend(self._routes_from(seg))
            return routes
        return self._routes_from(start)

    def _egress_graph(self) -> dict[str, list[dict]]:
        graph: dict[str, list[dict]] = {}
        seen_links: set[tuple[str, str]] = set()
        for e in self.s["edges"]:
            if e["kind"] == "alternate" and not e.get("open", False):
                continue
            key = (e["from"], e["to"])
            seen_links.add(key)
            graph.setdefault(e["from"], []).append(
                {"to": e["to"], "edge": e["id"],
                 "gate": self._gate_on_edge(e["from"], e["to"])})
        # 闸机的 exit_dir 若与法定正向边同向，上面已含；这里只补反向出园边
        # （例如 west-2 的 gorge -> visitor），避免重复路线。
        for gate in self.s["gates"].values():
            u, v = gate["exit_dir"]
            if (u, v) in seen_links:
                continue
            seen_links.add((u, v))
            graph.setdefault(u, []).append({"to": v, "edge": f"gate-exit:{gate['id']}",
                                            "gate": gate, "gate_exit": True})
        return graph

    def _routes_from(self, start: str, limit: int = 20) -> list[dict]:
        goals = {EXIT_SEGMENT, OUTSIDE_SEGMENT}
        graph = self._egress_graph()
        results: list[dict] = []

        def walk(node: str, nodes: list[str], edges: list[str], seen: set[str]):
            if len(results) >= limit:
                return
            if node in goals and node != start:
                results.append({"segments": list(nodes), "edges": list(edges)})
                return
            for link in graph.get(node, []):
                nxt = link["to"]
                if nxt in seen:
                    continue
                gate = link.get("gate")
                edge_name = link["edge"]
                if gate is not None:
                    kind = self._direction_kind(gate, node, nxt)
                    mode = gate.get("reported_mode") or gate.get("seed_mode")
                    if kind == "exit" and not mode_allows(mode, "exit"):
                        edge_name += f"?manual_release_required({gate['id']}={mode})"
                seen.add(nxt)
                walk(nxt, nodes + [nxt], edges + [edge_name], seen)
                seen.discard(nxt)

        walk(start, [start], [], {start})
        return results

    def mandatory_segments(self, person_id: str) -> set[str]:
        """该游客所有疏散路线都必须经过的路段（割点）。"""
        view = self.reconcile_person(person_id)
        start = view.get("current_segment")
        if not start:
            return set()
        routes = self._routes_from(start)
        if not routes:
            return set()
        route_sets = [set(r["segments"]) for r in routes]
        mandatory = set.intersection(*route_sets)
        mandatory.discard(start)
        mandatory.discard(EXIT_SEGMENT)
        mandatory.discard(OUTSIDE_SEGMENT)
        return mandatory

    def authorize_passage(self, payload: dict, gate_id: str | None = None) -> dict:
        person_id = payload.get("person")
        if not person_id:
            raise ApiError(400, "person_required", "授权/扫描必须提供 person")
        self._ensure_person(person_id)

        if gate_id is None and payload.get("gate"):
            gate_id = payload["gate"]
        gate = self._get_gate(gate_id) if gate_id else None
        if gate is None:
            # 允许直接用 from/to（无闸机连接段）做授权判断
            if not (payload.get("from") and payload.get("to")):
                raise ApiError(400, "gate_or_edge_required", "需要 gate 或 from/to 边")
            u, v = payload["from"], payload["to"]
            kind = payload.get("direction_kind", "passage")
            mode = None
            physical_open = True
        else:
            u, v, kind = self.resolve_direction(gate, payload)
            mode = gate.get("reported_mode") or gate.get("seed_mode")
            physical_open = mode_allows(mode, kind)

        orders = [o for o in self.s["closure_orders"]
                  if o["status"] in ("active", "partially_lifted")]
        closed: set[str] = set()
        for o in orders:
            closed |= self.closed_now(o)

        # 流分类
        if u == OUTSIDE_SEGMENT or (kind == "entry" and u == OUTSIDE_SEGMENT):
            flow = FLOW_NEW_ENTRY
        elif v == EXIT_SEGMENT or v == OUTSIDE_SEGMENT or kind == "exit":
            flow = FLOW_LEAVE_PARK
        elif closed & {u, v}:
            flow = FLOW_DOWNSTREAM
        else:
            flow = FLOW_TRAIL

        view = self.reconcile_person(person_id)
        routes = self.egress_routes(person_id) if view["status"] != PERSON_EXITED_GATE else []

        result = {
            "person": person_id,
            "gate": gate["id"] if gate else None,
            "from": u, "to": v, "direction_kind": kind,
            "gate_mode": mode,
            "gate_direction_open": physical_open,
            "flow": flow,
            "passage_zone": {
                FLOW_NEW_ENTRY: "entry_admission_zone",
                FLOW_DENIED: "entry_hold_zone",
                FLOW_DOWNSTREAM: "downstream_evacuation_zone",
                FLOW_LEAVE_PARK: "park_exit_zone",
                FLOW_TRAIL: "open_trail_zone",
            }.get(flow, "other"),
            "zone_zh": {
                FLOW_NEW_ENTRY: "新入园通行区",
                FLOW_DENIED: "入口缓行/劝阻区",
                FLOW_DOWNSTREAM: "下游疏散通道",
                FLOW_LEAVE_PARK: "离园区",
                FLOW_TRAIL: "开放路段通行区",
            }.get(flow, "其他"),
            "classification": view["status"],
            "egress_routes": routes,
            "reasons": [],
        }

        if flow in (FLOW_LEAVE_PARK, FLOW_DOWNSTREAM):
            # 疏散/离园永远业务授权：封闭一段不能困住沿合法路线离开的人
            result["business_allowed"] = True
            result["permitted"] = True
            result["allowed"] = True
            if not physical_open:
                result["enforcement"] = "manual_release_required"
                result["reasons"].append(
                    f"闸机当前模式 {mode} 不放行该方向，需人工/应急释放，业务授权不变")
            else:
                result["enforcement"] = "gate_will_open"
            if flow == FLOW_DOWNSTREAM:
                result["reasons"].append("下游疏散优先：封闭路段保留疏散通行权")
            return result

        if flow == FLOW_NEW_ENTRY:
            safety = self.entry_reachability(
                origin=u if u in self.s["segments"] else OUTSIDE_SEGMENT,
                mode_overlay={gate["id"]: "entry"} if gate else None)
            result["entry_safety"] = safety
            blocked_closed = sorted(set(safety.get("reachable", [])) & closed)
            entry_segment_closed = v in closed
            reasons = []
            if not physical_open:
                reasons.append(f"闸机模式 {mode} 不允许入园方向")
            if entry_segment_closed:
                reasons.append(f"入园目的地段 {v} 仍在封闭范围")
            if blocked_closed:
                reasons.append("新入园者可经开放连接段进入未解除区域: " + ",".join(blocked_closed))
            result["would_reach_closed_segments"] = blocked_closed
            result["reasons"] = reasons
            allowed = physical_open and not blocked_closed and not entry_segment_closed
            result["business_allowed"] = allowed
            result["permitted"] = allowed
            result["allowed"] = allowed
            if not allowed:
                result["flow"] = FLOW_DENIED
            return result

        # 普通通行
        result["business_allowed"] = True
        result["permitted"] = physical_open if gate else True
        result["allowed"] = result["permitted"]
        return result

    def gate_scan(self, gate_id: str, payload: dict) -> dict:
        decision = self.authorize_passage(payload, gate_id)
        person_id = payload["person"]
        with self.store.lock:
            scan_key = payload.get("scan_id") or payload.get("id")
            # 同一扫描幂等号重放
            if scan_key:
                for e in self.s["events"]:
                    if e.get("scan_id") == scan_key or e["id"] == scan_key:
                        return {"decision": decision, "event": self._public_event(e),
                                "duplicate_request": True, "arrival_counted": False,
                                "duplicate_scan": True,
                                "actual_arrivals": len(self.s["arrivals"])}
            applied_event = None
            arrival_changed = False
            if decision["permitted"]:
                if decision["flow"] == FLOW_NEW_ENTRY:
                    evt_payload = {
                        "id": scan_key or self.store.next_id("evt"),
                        "person": person_id, "kind": "enter",
                        "segment": decision["to"], "gate": gate_id,
                        "at": payload.get("at"), "source": "gate_scan",
                        "scan_id": scan_key,
                    }
                    arrival_changed = self._append_event_locked(evt_payload)
                    applied_event = self.s["events"][-1]
                    self._link_ticket_locked(person_id)
                elif decision["flow"] == FLOW_LEAVE_PARK:
                    kind = "exit"
                    evt_payload = {
                        "id": scan_key or self.store.next_id("evt"),
                        "person": person_id, "kind": kind,
                        "segment": EXIT_SEGMENT if decision["to"] == EXIT_SEGMENT else decision["to"],
                        "gate": gate_id, "at": payload.get("at"),
                        "source": "gate_scan", "scan_id": scan_key,
                    }
                    self._append_event_locked(evt_payload)
                    applied_event = self.s["events"][-1]
                else:
                    evt_payload = {
                        "id": scan_key or self.store.next_id("evt"),
                        "person": person_id, "kind": "passage",
                        "segment": decision["to"], "gate": gate_id,
                        "at": payload.get("at"), "source": "gate_scan",
                        "scan_id": scan_key,
                    }
                    self._append_event_locked(evt_payload)
                    applied_event = self.s["events"][-1]
            else:
                evt_payload = {
                    "id": scan_key or self.store.next_id("evt"),
                    "person": person_id, "kind": "denied_scan",
                    "segment": decision.get("from"), "gate": gate_id,
                    "at": payload.get("at"), "source": "gate_scan_denied",
                    "scan_id": scan_key, "decision_reasons": decision["reasons"],
                }
                self._append_event_locked(evt_payload)
                applied_event = self.s["events"][-1]
            self._persist()

            # 同一游客重复扫描：到达去重给出显式 duplicate_scan
            already = self.s["arrivals"].get(person_id)
            duplicate_scan = decision["flow"] == FLOW_NEW_ENTRY and not arrival_changed and bool(already)
            return {
                "decision": decision,
                "event": self._public_event(applied_event),
                "arrival_counted": arrival_changed,
                "duplicate_scan": duplicate_scan,
                "actual_arrivals": len(self.s["arrivals"]),
            }

    def _append_event_locked(self, payload: dict) -> bool:
        eid = payload.get("id") or self.store.next_id("evt")
        event = {
            "id": eid,
            "person": payload["person"],
            "kind": payload["kind"],
            "segment": payload.get("segment"),
            "at": payload.get("at") or self._now_iso(),
            "source": payload.get("source", "event"),
            "gate": payload.get("gate"),
            "credential": payload.get("credential"),
            "credential_provided": bool(payload.get("credential")),
            "scan_id": payload.get("scan_id"),
            "received_at": self._now_iso(),
        }
        self.s["events"].append(event)
        if payload["kind"] == "enter":
            return self._mark_arrival_locked(payload["person"], event)
        return False

    def _link_ticket_locked(self, person_id: str) -> None:
        for t in self.s["tickets"].values():
            if t.get("person") == person_id and t.get("state") == "sold":
                t["state"] = "entered"
                t["entered_at"] = self._now_iso()

    def gate_report(self, gate_id: str, payload: dict) -> dict:
        gate = self._get_gate(gate_id)
        with self.store.lock:
            version = payload.get("gate_version")
            if isinstance(version, int) and isinstance(gate.get("gate_version"), int) \
                    and version < gate["gate_version"]:
                return {"gate": self.gate_view(gate_id), "stale": True,
                        "accepted": False,
                        "reason": "reported_version_older_than_current; 不允许旧回报回滚模式"}
            if payload.get("mode") in GATE_MODES:
                gate["reported_mode"] = payload["mode"]
            if isinstance(version, int):
                gate["gate_version"] = version
            if "healthy" in payload:
                gate["healthy"] = bool(payload["healthy"])
            gate["last_report_at"] = payload.get("at") or self._now_iso()
            self._persist()
            return {"gate": self.gate_view(gate_id), "accepted": True, "stale": False}

    def create_gate(self, payload: dict) -> dict:
        gid = payload.get("id")
        if not gid:
            raise ApiError(400, "gate_id_required", "闸口需要 id")
        if gid in self.s["gates"]:
            raise ApiError(409, "gate_exists", f"闸口 {gid} 已存在")
        edge = payload.get("edge")
        if not edge or len(edge) != 2:
            raise ApiError(400, "edge_required", "闸口需要 edge=[from,to]")
        u, v = edge
        entry_dir = payload.get("entry_dir") or list(self.derive_orientation(u, v)[0])
        exit_dir = [entry_dir[1], entry_dir[0]]
        mode = payload.get("mode", "both")
        with self.store.lock:
            self.s["gates"][gid] = {
                "id": gid, "edge": [u, v],
                "entry_dir": entry_dir, "exit_dir": exit_dir,
                "seed_mode": mode, "reported_mode": mode, "desired_mode": mode,
                "gate_version": payload.get("gate_version"),
                "healthy": payload.get("healthy"),
                "last_report_at": None, "latest_command_id": None,
            }
            self._persist()
            return self.gate_view(gid)

    def gate_view(self, gate_id: str) -> dict:
        gate = dict(self._get_gate(gate_id))
        latest_id = gate.get("latest_command_id")
        latest = None
        if latest_id:
            latest = next((c for c in self.s["commands"] if c["id"] == latest_id), None)
        gate["latest_command"] = self.command_view(latest_id) if latest_id else None
        mode = gate.get("reported_mode")
        if latest:
            gate["currently_usable_for_desired_mode"] = (
                latest["status"] == "confirmed"
                and latest.get("reply_mode") == latest.get("desired_mode")
                and mode == latest.get("desired_mode")
                and gate.get("healthy", True) is not False)
        else:
            gate["currently_usable_for_desired_mode"] = None
        return gate

    # -- 屏障/连接管控 ------------------------------------------------------

    def create_barrier(self, payload: dict) -> dict:
        edge = payload.get("edge")
        u = payload.get("from")
        v = payload.get("to")
        if edge and len(edge) == 2:
            u, v = edge[0], edge[1]
        if not u or not v:
            raise ApiError(400, "edge_required", "管控连接段需要 from/to 或 edge=[u,v]")
        with self.store.lock:
            bid = payload.get("id") or self.store.next_id("barrier")
            barrier = {
                "id": bid, "edge_id": self._edge_id(u, v),
                "edge": [u, v],
                "blocks": payload.get("blocks", "forward"),
                "reason": payload.get("reason", "分段解除期间隔离未解除区域"),
                "active_at": payload.get("at") or self._now_iso(),
                "removed": False,
            }
            self.s["barriers"].append(barrier)
            self._persist()
            return barrier

    def remove_barrier(self, bid: str) -> dict:
        with self.store.lock:
            for b in self.s["barriers"]:
                if b["id"] == bid:
                    b["removed"] = True
                    b["removed_at"] = self._now_iso()
                    self._persist()
                    return b
            raise ApiError(404, "barrier_not_found", f"未知管控点 {bid}")

    # -- 清场确认 -----------------------------------------------------------

    def create_sweep(self, payload: dict) -> dict:
        segments = payload.get("segments")
        if not isinstance(segments, list) or not segments:
            raise ApiError(400, "segments_required", "清场确认必须给出巡查到的 segments[]")
        unknown = [x for x in segments if x not in self.s["segments"]]
        if unknown:
            raise ApiError(422, "unknown_segments", f"未知路段 {unknown}")
        at = payload.get("at") or self._now_iso()
        with self.store.lock:
            sid = payload.get("id") or self.store.next_id("sweep")
            if any(x["id"] == sid for x in self.s["sweeps"]):
                raise ApiError(409, "sweep_id_conflict", f"清场确认 {sid} 已存在（确认不可覆盖）")
            record = {
                "id": sid,
                "segments_inspected": list(dict.fromkeys(segments)),
                "at": at,
                "reported_at": payload.get("reported_at") or self._now_iso(),
                "observed_before_alternate": bool(payload.get("observed_before_alternate")),
                "evidence": payload.get("evidence", ""),
                "source": payload.get("source", "patrol"),
                "officers": payload.get("officers", []),
                "created_at": self._now_iso(),
                # 清场确认针对“检查到的路段 + 当时可达范围”
                "reachable_scope_at_report": self.reachable_from(segments, at=parse_ts(at)),
            }
            self.s["sweeps"].append(record)
            self._persist()
            return self.sweep_view(sid)

    def supplement_sweep(self, sid: str, payload: dict) -> dict:
        if not any(x["id"] == sid for x in self.s["sweeps"]):
            raise ApiError(404, "sweep_not_found", f"未知清场确认 {sid}")
        body = dict(payload)
        body["supplements_sweep"] = sid
        obs = self.add_observation(body)
        return {"added": obs, "sweep": self.sweep_view(sid)}

    def sweep_view(self, sid: str) -> dict:
        record = next((x for x in self.s["sweeps"] if x["id"] == sid), None)
        if record is None:
            raise ApiError(404, "sweep_not_found", f"未知清场确认 {sid}")
        view = dict(record)
        view["validity"] = self.sweep_validity(record)
        # 兼容直接字段
        view["effective"] = view["validity"]["effective"]
        view["reopen_usable"] = view["validity"]["reopen_usable"]
        view["invalidations"] = view["validity"]["invalidations"]
        return view

    def sweep_validity(self, sweep: dict) -> dict:
        """已有确认永远可回查；这里计算它“现在还能不能作为开放依据”。"""
        invalidations: list[dict] = []
        swept_at = parse_ts(sweep.get("at"))
        inspected = set(sweep["segments_inspected"])
        scope = set(sweep.get("reachable_scope_at_report") or []) | inspected

        # 1) 上游旁路在巡查之后临时打开 / 拓扑可达范围变化 → 推翻该次覆盖
        alt_after = [
            ev for ev in self.s["topology_events"]
            if ev.get("kind") == "alternate_opened"
            and (parse_ts(ev.get("at")) is None or swept_at is None
                 or parse_ts(ev.get("at")) > swept_at)
        ]
        if sweep.get("observed_before_alternate") or alt_after:
            invalidations.append({
                "code": "upstream_alternate_opened",
                "message": "上游旁路临时打开，巡查时的可达覆盖已被改变/推翻",
                "events": alt_after,
            })
        current_scope = set(self.reachable_from(list(inspected)))
        new_reach = sorted(current_scope - scope)
        if new_reach:
            invalidations.append({
                "code": "reachability_changed",
                "message": "当前可达范围超出清场确认时的范围",
                "new_reachable": new_reach,
            })

        # 2) 补来的通行记录：巡查时刻之后在检查段/可达范围内出现或经过
        late = []
        for e in self.s["events"]:
            et = parse_ts(e.get("at"))
            if swept_at and et and et <= swept_at:
                continue
            if e["kind"] == "denied_scan":
                continue
            seg = e.get("segment")
            hit = seg in scope
            if not hit and e.get("gate"):
                gate = self.s["gates"].get(e["gate"])
                if gate and (gate["edge"][0] in scope or gate["edge"][1] in scope):
                    hit = True
            if hit and e["kind"] in ("enter", "inside", "passage", "exit", "manual_exit"):
                late.append(self._public_event(e))
        if late:
            invalidations.append({
                "code": "late_passage_record",
                "message": "补来的通行/现场记录晚于清场确认，推翻该次覆盖",
                "records": late,
            })

        effective = not invalidations
        return {
            "effective": effective,
            # 撤离依赖由 reopening 检查结合在园人员计算；这里只给记录本身效力
            "reopen_usable": effective,
            "invalidations": invalidations,
            "retrievable": True,
        }

    # -- 巡查工作清单 -------------------------------------------------------

    def patrol_worklist(self) -> dict:
        rec = self.reconciliation()
        items = {i["person"]: i for i in rec["items"]}
        orders = [o for o in self.s["closure_orders"]
                  if o["status"] in ("active", "partially_lifted")]
        closed: set[str] = set()
        for o in orders:
            closed |= self.closed_now(o)

        segment_rows = []
        rounds = []
        for seg in self.s["segments"]:
            if seg == EXIT_SEGMENT or seg == OUTSIDE_SEGMENT:
                continue
            sweeps_here = [sw for sw in self.s["sweeps"]
                           if seg in sw["segments_inspected"]]
            latest = sweeps_here[-1] if sweeps_here else None
            latest_view = self.sweep_view(latest["id"]) if latest else None
            people_here = [p for p, i in items.items()
                           if i["status"] == PERSON_INSIDE and i.get("current_segment") == seg]
            unknown_here = [p for p, i in items.items()
                            if i["status"] == PERSON_UNKNOWN_SEGMENT
                            and seg in (i.get("possible_segments") or [])]
            reasons = []
            if seg in closed:
                if latest is None:
                    state = "needs_sweep"
                    reasons.append("封闭路段尚无清场确认")
                elif not latest_view["effective"]:
                    state = "overturned_recheck"
                    reasons.extend(x["code"] for x in latest_view["invalidations"])
                elif people_here:
                    state = "people_remain"
                    reasons.append("仍有明确在该段的游客")
                else:
                    state = "swept_hold"
                    reasons.append("已有有效清场确认，但封闭未解除，保持巡查值守")
            else:
                if people_here or unknown_here:
                    state = "follow_up"
                    reasons.append("开放/解除段仍有需要核对的游客")
                else:
                    state = "clear"
            row = {
                "segment": seg,
                "review_state": state,
                "closed_now": seg in closed,
                "latest_sweep_id": latest["id"] if latest else None,
                "sweep_effective": latest_view["effective"] if latest_view else None,
                "reasons": reasons,
                "people_confirmed_here": people_here,
                "people_location_conflict_here": unknown_here,
            }
            segment_rows.append(row)
            if state != "clear":
                rounds.append({
                    "round_for_segment": seg,
                    "assignment": people_here + unknown_here,
                    "review_state": state,
                    "tasks": reasons + ["核对闸机记录/人工凭证/现场观测"],
                })

        unknown_any = [p for p, i in items.items()
                       if i["status"] == PERSON_UNKNOWN_SEGMENT]
        if unknown_any:
            rounds.append({
                "round_for_segment": "__location_unconfirmed__",
                "assignment": unknown_any,
                "review_state": "segment_unknown",
                "tasks": ["凭证离园与闸机记录冲突，先确定人在哪一段或是否已出园"],
            })

        return {
            "segments": segment_rows,
            "segments_needing_review": [r["segment"] for r in segment_rows
                                       if r["review_state"] not in ("clear",)],
            "people_needing_review": [
                {"person": p, "status": i["status"],
                 "current_segment": i.get("current_segment"),
                 "possible_segments": i.get("possible_segments"),
                 "reasons": i["reasons"]}
                for p, i in items.items()
                if i["status"] in (PERSON_UNKNOWN_SEGMENT, PERSON_INSIDE, PERSON_NOT_OBSERVED)
            ],
            "next_rounds": rounds,
            "labels_zh": {
                "segments_needing_review": "需要复核的路段，可据此划分下一轮清查范围",
                "people_needing_review": "需要复核的游客清单",
            },
        }

    # -- 解除封闭前的开放检查 ----------------------------------------------

    def reopening_check(self, order: dict, requested: list[str],
                        gate_id: str | None = None, mode: str | None = None) -> dict:
        closed_after = self.closed_now(order) - set(requested)
        blockers: list[dict] = []
        checks: dict[str, Any] = {}

        # (1) 每一个申请解除的路段都要有仍有效的、亲自检查到该段的清场确认
        sweep_info = {}
        for seg in requested:
            candidates = [sw for sw in self.s["sweeps"]
                          if seg in sw["segments_inspected"]]
            usable = None
            for sw in reversed(candidates):
                view = self.sweep_view(sw["id"])
                if view["effective"]:
                    usable = view
                    break
            sweep_info[seg] = {
                "effective_sweep_id": usable["id"] if usable else None,
                "candidate_ids": [sw["id"] for sw in candidates],
            }
            if usable is None:
                latest = self.sweep_view(candidates[-1]["id"]) if candidates else None
                blockers.append({
                    "code": "no_effective_sweep",
                    "segment": seg,
                    "message": "缺少仍有效的清场确认（旧确认可回查但不能直接作为开放依据）",
                    "latest_validity": latest["validity"] if latest else None,
                })
        checks["sweeps"] = sweep_info

        # (2) 段内仍有明确在园游客 / 位置冲突且可能落在申请段
        rec = self.reconciliation()
        for item in rec["items"]:
            if item["status"] == PERSON_INSIDE and item.get("current_segment") in requested:
                blockers.append({"code": "person_still_in_segment",
                                  "person": item["person"],
                                  "segment": item["current_segment"]})
            if item["status"] == PERSON_UNKNOWN_SEGMENT:
                overlap = set(item.get("possible_segments") or []) & set(requested)
                if overlap:
                    blockers.append({"code": "unconfirmed_location_may_be_in_segment",
                                      "person": item["person"],
                                      "possible_segments": item["possible_segments"]})

        # (3) 仍有人必须经申请段撤离（唯一疏散通道）
        evacuation = []
        for item in rec["items"]:
            if item["status"] != PERSON_INSIDE:
                continue
            mandatory = self.mandatory_segments(item["person"])
            hit = mandatory & set(requested)
            if hit:
                evacuation.append({"person": item["person"],
                                   "current_segment": item["current_segment"],
                                   "mandatory_segments": sorted(mandatory),
                                   "blocking_segments": sorted(hit)})
                blockers.append({
                    "code": "sole_evacuation_channel",
                    "person": item["person"],
                    "segment": sorted(hit)[0],
                    "message": "该段仍是这名游客唯一允许的撤离通道，入口不能重新放人",
                })
        checks["evacuation_dependency"] = evacuation

        # (4) 新入园者不能经开放连接段进入未解除区域
        overlay = {gate_id: mode} if gate_id and mode else None
        if gate_id:
            gate = self._get_gate(gate_id)
            origin = gate["entry_dir"][0]
        else:
            origin = OUTSIDE_SEGMENT
        reach = self.entry_reachability(origin=origin, mode_overlay=overlay)
        reached_closed = sorted(set(reach.get("reachable", [])) & closed_after)
        checks["entry_safety"] = {
            **reach,
            "closed_after_lift": sorted(closed_after),
            "would_reach_unlifted": reached_closed,
            "safe": not reached_closed,
        }
        if reached_closed:
            blockers.append({
                "code": "entry_reaches_unlifted_area",
                "message": "新入园者可经开放连接段进入尚未解除封闭的区域",
                "segments": reached_closed,
                "routes": {k: v for k, v in reach.get("routes", {}).items()
                           if k in reached_closed},
            })

        return {
            "requested_segments": requested,
            "closed_after_lift": sorted(closed_after),
            "approved": not blockers,
            "safe_to_reopen": not blockers,
            "blockers": blockers,
            "checks": checks,
        }

    def lift_closure(self, payload: dict, closure_id: str | None = None) -> dict:
        order = self.active_order(closure_id or payload.get("closure_id"))
        requested = payload.get("segments")
        gate_id = payload.get("gate") or payload.get("entrance_gate")
        mode = payload.get("mode")
        if not requested and gate_id:
            gate = self._get_gate(gate_id)
            requested = [gate["entry_dir"][1]]
        if not isinstance(requested, list) or not requested:
            raise ApiError(400, "segments_required", "需要本次解除的 segments[] 或给出 gate")
        requested = list(dict.fromkeys(requested))
        not_part = [x for x in requested if x not in order["segments"]]
        if not_part:
            raise ApiError(422, "segments_not_in_closure",
                           f"路段 {not_part} 不在封闭令 {order['id']} 中")
        already = [x for x in requested if x in order.get("lifted", [])]
        if already:
            raise ApiError(409, "already_lifted", f"路段 {already} 已解除")
        if mode and mode not in GATE_MODES:
            raise ApiError(400, "invalid_mode", f"未知闸机模式 {mode}")

        report = self.reopening_check(order, requested, gate_id, mode)
        if payload.get("check_only") or payload.get("dry_run"):
            return {"lift": None, "report": report}
        if not report["approved"]:
            raise ApiError(409, "lift_preconditions_failed",
                           "解除封闭的前置安全检查未通过", report)

        with self.store.lock:
            lift_id = payload.get("id") or self.store.next_id("lift")
            lift = {
                "id": lift_id,
                "segments": requested,
                "at": payload.get("at") or self._now_iso(),
                "by": payload.get("by", "duty-desk"),
                "gate": gate_id, "mode": mode,
                "report": report,
                "command_id": None,
            }
            order.setdefault("lifted", []).extend(requested)
            order.setdefault("lifts", []).append(lift)
            if set(order["lifted"]) == set(order["segments"]):
                order["status"] = "lifted"
            else:
                order["status"] = "partially_lifted"
            command = None
            if gate_id and mode:
                command = self._create_command_locked(
                    {"gate": gate_id, "mode": mode,
                     "reason": f"分段解除 {requested} 后恢复入口",
                     "id": payload.get("command_id"),
                     "dispatch": payload.get("dispatch", True)})
                lift["command_id"] = command["id"]
            self._persist()

        if command is not None and payload.get("dispatch", True):
            self.dispatch_command(command["id"])
        return {"lift": lift, "report": report,
                "command": self.command_view(command["id"]) if command else None}

    # -- 闸机指令生命周期 + 对端幂等 ----------------------------------------

    def create_command(self, payload: dict) -> dict:
        with self.store.lock:
            cmd = self._create_command_locked(payload)
            self._persist()
        if payload.get("dispatch", True):
            cmd = self.dispatch_command(cmd["id"])
        return self.command_view(cmd["id"])

    def _create_command_locked(self, payload: dict) -> dict:
        gate_id = payload.get("gate")
        mode = payload.get("mode")
        gate = self._get_gate(gate_id)
        if mode not in GATE_MODES:
            raise ApiError(400, "invalid_mode", f"mode 必须是 {GATE_MODES}")
        cid = payload.get("id") or self.store.next_id("cmd")
        if any(c["id"] == cid for c in self.s["commands"]):
            raise ApiError(409, "command_id_conflict", f"指令 id {cid} 已存在")
        op_id = payload.get("operation_id") or f"op-{uuid.uuid4().hex}"
        cmd = {
            "id": cid,
            "gate": gate_id,
            "desired_mode": mode,
            "reason": payload.get("reason", ""),
            "approved": True,                 # 值班台已批准
            "approval_state": "approved",
            "status": "approved",             # approved -> unconfirmed -> confirmed/rejected
            "created_at": self._now_iso(),
            "approved_by": payload.get("by", "duty-desk"),
            "dispatched_at": None,
            "confirmed_at": None,
            "partner_operation": "set-gate",
            "partner_operation_id": op_id,
            "partner_request": {"gate": gate_id, "mode": mode},  # 严格只含样例两键
            "dispatch_attempts": [],
            "reply_mode": None,
            "gate_version": None,
            "error": None,
            "superseded": False,
        }
        self.s["commands"].append(cmd)
        self.s["partner_ops"][op_id] = {"command_id": cid, "operation": "set-gate",
                                        "request": cmd["partner_request"]}
        gate["desired_mode"] = mode
        gate["latest_command_id"] = cid
        return cmd

    def dispatch_command(self, cid: str) -> dict:
        cmd = self._command_record(cid)
        if self.partner is None:
            with self.store.lock:
                cmd["status"] = "approved"
                cmd["error"] = "no_partner_configured"
                self._persist()
            return self.command_view(cid)

        op_id = cmd["partner_operation_id"]
        # 重试必须复用同一 operation id 与同一请求体（对端据此幂等回放原回报）
        outcome, reply = self.partner.post_operation(
            op_id, cmd["partner_operation"], dict(cmd["partner_request"]))
        with self.store.lock:
            cmd = self._command_record(cid)
            cmd["dispatched_at"] = cmd.get("dispatched_at") or self._now_iso()
            cmd["dispatch_attempts"].append({"at": self._now_iso(), "outcome": outcome})
            if outcome == "reply":
                self._apply_reply_locked(cmd, reply, source="synchronous_reply")
            elif outcome == "disconnected":
                cmd["status"] = "unconfirmed"
                cmd["error"] = "commit_disconnect: 对端可能已提交，但本次无回报，暂不能确认"
            elif outcome == "http_error":
                status = (reply or {}).get("status")
                if status in (409, 422):
                    cmd["status"] = "rejected"
                    cmd["error"] = f"partner_rejected:{reply}"
                else:
                    cmd["status"] = "unconfirmed"
                    cmd["error"] = f"partner_http_{status}"
            else:
                cmd["status"] = "unconfirmed"
                cmd["error"] = "partner_unreachable: 指令已批准，闸口实际状态暂不能确认"
            self._persist()
        return self.command_view(cid)

    def reconcile_command(self, cid: str) -> dict:
        """按 partner operation id 查询回报，消除“暂不能确认”。"""
        cmd = self._command_record(cid)
        if self.partner is None:
            raise ApiError(409, "no_partner_configured", "未配置对端，无法查询回报")
        outcome, reply = self.partner.get_operation(cmd["partner_operation_id"])
        with self.store.lock:
            cmd = self._command_record(cid)
            if outcome == "reply":
                self._apply_reply_locked(cmd, reply, source="polled_operation")
                cmd["error"] = None
            elif outcome == "not_found":
                cmd["status"] = "unconfirmed"
                cmd["error"] = "对端查无此接单记录：闸口是否实际执行仍不能确认"
            else:
                cmd["status"] = "unconfirmed"
                cmd["error"] = "查询对端失败，仍暂不能确认"
            self._persist()
        return self.command_view(cid)

    def reconcile_all(self) -> dict:
        ids = [c["id"] for c in self.s["commands"] if c["status"] == "unconfirmed"]
        results = [self.reconcile_command(cid) for cid in ids]
        return {"reconciled": results, "count": len(results)}

    def retry_command(self, cid: str) -> dict:
        """重试 = 用原 operation id 重发原期望模式。

        绝不重新推导成闸口旧模式；旧指令的迟到回报也受 gate_version 单调保护，
        不能把已经更新的出口模式改回去。
        """
        view = self.dispatch_command(cid)
        cmd = self.command_view(cid)
        if cmd["status"] == "confirmed" and not cmd.get("superseded"):
            view["retry_note"] = "idempotent_replay_of_same_desired_mode"
        return view

    def _apply_reply_locked(self, cmd: dict, reply: Any, source: str) -> None:
        if not isinstance(reply, dict):
            cmd["status"] = "unconfirmed"
            cmd["error"] = "回报格式无法识别"
            return
        version = reply.get("gate_version")
        mode = reply.get("mode")
        cmd["reply_mode"] = mode
        cmd["gate_version"] = version
        cmd["confirmed_at"] = self._now_iso()
        cmd["partner_last_reply"] = reply
        cmd["reply_source"] = source

        gate = self.s["gates"][cmd["gate"]]
        current_version = gate.get("gate_version")
        stale = isinstance(version, int) and isinstance(current_version, int) \
            and version < current_version
        if stale:
            # 迟到的旧版本回报：只归档到该指令，绝不回滚闸口当前模式
            cmd["status"] = "confirmed"
            cmd["superseded"] = True
            cmd["stale_reply_blocked_rollback"] = True
            return
        cmd["status"] = "confirmed"
        if mode in GATE_MODES:
            gate["reported_mode"] = mode
        if isinstance(version, int):
            gate["gate_version"] = version
        gate["last_report_at"] = self._now_iso()

    def _command_record(self, cid: str) -> dict:
        cmd = next((c for c in self.s["commands"] if c["id"] == cid), None)
        if cmd is None:
            raise ApiError(404, "command_not_found", f"未知闸机指令 {cid}")
        return cmd

    def command_view(self, cid: str | None) -> dict | None:
        if not cid:
            return None
        cmd = self._command_record(cid)
        gate = self.s["gates"].get(cmd["gate"])
        latest_id = gate.get("latest_command_id") if gate else None
        is_latest = latest_id == cid
        usable = (
            cmd["status"] == "confirmed"
            and not cmd.get("superseded")
            and is_latest
            and cmd.get("reply_mode") == cmd["desired_mode"]
            and gate is not None
            and gate.get("reported_mode") == cmd["desired_mode"]
            and gate.get("healthy", True) is not False
        )
        if cmd["status"] == "confirmed" and cmd.get("superseded"):
            desk_state = "superseded"
        elif usable:
            desk_state = "usable"          # 闸口实际可用（模式/版本一致）
        elif cmd["status"] == "unconfirmed":
            desk_state = "unconfirmed"    # 已批准已发出，但暂不能确认
        elif cmd["status"] == "rejected":
            desk_state = "rejected"
        elif cmd["status"] == "approved":
            desk_state = "approved"       # 仅批准，尚未确认下发
        else:
            desk_state = cmd["status"]
        return {
            **{k: v for k, v in cmd.items() if not k.startswith("_")},
            "is_latest_for_gate": is_latest,
            "gate_usable": usable,
            "desk_state": desk_state,
            "distinction_zh": {
                "approved": "值班台已批准该模式",
                "usable": "闸口已回报且模式/版本一致，实际可用",
                "unconfirmed": "指令已发出但闸口无确定回报，暂不能确认",
            },
        }

    # -- 值班台/主管/票务视图 ----------------------------------------------

    def duty_board(self) -> dict:
        commands = [self.command_view(c["id"]) for c in self.s["commands"]]
        return {
            "closure_orders": list(reversed(self.s["closure_orders"])),
            "commands": list(reversed(commands)),
            # 三态区分（一个已确认可用的指令当然也属于“已批准”）
            "approved": [c["id"] for c in commands if c["approved"]],
            "approved_only": [c["id"] for c in commands if c["desk_state"] == "approved"],
            "usable": [c["id"] for c in commands if c["desk_state"] == "usable"],
            "unconfirmed": [c["id"] for c in commands if c["desk_state"] == "unconfirmed"],
            "rejected": [c["id"] for c in commands if c["desk_state"] == "rejected"],
            "superseded": [c["id"] for c in commands if c["desk_state"] == "superseded"],
            "state_counts": {
                "approved_only": sum(c["desk_state"] == "approved" for c in commands),
                "usable": sum(c["desk_state"] == "usable" for c in commands),
                "unconfirmed": sum(c["desk_state"] == "unconfirmed" for c in commands),
                "rejected": sum(c["desk_state"] == "rejected" for c in commands),
                "superseded": sum(c["desk_state"] == "superseded" for c in commands),
            },
            "gates": {gid: self.gate_view(gid) for gid in self.s["gates"]},
            "distinction_zh": {
                "approved": "值班台已批准的全部指令",
                "approved_only": "仅完成批准、尚未确认下发/回报",
                "usable": "闸口已回报且模式/版本一致，实际可用",
                "unconfirmed": "新放行指令已发出但闸口没回报，暂不能确认",
            },
        }

    def overview(self) -> dict:
        rec = self.reconciliation()
        worklist = self.patrol_worklist()

        sweeping = [r["segment"] for r in worklist["segments"]
                    if r["review_state"] in ("needs_sweep", "overturned_recheck",
                                             "people_remain", "swept_hold")]
        exit_only = []
        entry_restored = []
        for gid in self.s["gates"]:
            view = self.gate_view(gid)
            mode = view.get("reported_mode")
            if mode == "exit-only":
                exit_only.append({"gate": gid, "edge": view["edge"],
                                  "gate_version": view.get("gate_version"),
                                  "confirmed": bool(view.get("latest_command")
                                                    and view["latest_command"]["status"] == "confirmed")})
            if mode in ("entry", "both"):
                latest = view.get("latest_command")
                physically_restored = bool(
                    latest and latest["status"] == "confirmed"
                    and latest.get("reply_mode") == mode) or (
                    latest is None and view.get("seed_mode") in ("entry", "both"))
                # 现在是否真能放人，还要再过一次入园安全检查
                safety = self.entry_reachability(origin=view["entry_dir"][0])
                orders = [o for o in self.s["closure_orders"]
                          if o["status"] in ("active", "partially_lifted")]
                closed: set[str] = set()
                for o in orders:
                    closed |= self.closed_now(o)
                reaches = sorted(set(safety.get("reachable", [])) & closed)
                admitting = physically_restored and not reaches
                entry_restored.append({
                    "gate": gid, "edge": view["edge"], "mode": mode,
                    "gate_version": view.get("gate_version"),
                    "physically_restored": physically_restored,
                    "admitting_now": admitting,
                    "blocked_by_reach_to_closed": reaches,
                })

        ticketing = self.ticketing_status()
        return {
            "closure": {
                "active_orders": [
                    {"id": o["id"], "closed_active": sorted(self.closed_now(o)),
                     "lifted": o.get("lifted", []), "status": o["status"]}
                    for o in self.s["closure_orders"]
                    if o["status"] in ("active", "partially_lifted")],
            },
            "sweeping_segments": sweeping,
            "where_sweeping_zh": "正在清查/值守、尚未完全恢复的路段",
            "exit_only_gates": exit_only,
            "exit_only": exit_only,
            "where_exit_only_zh": "只允许出园/疏散方向的闸口",
            "entry_restored_gates": entry_restored,
            "reopened_entrances": [g["gate"] for g in entry_restored if g["admitting_now"]],
            "restored_entrances_detail": entry_restored,
            "which_entries_really_restored_zh": "只有闸口回报确认且当前入园安全检查通过，才算真正恢复",
            "counts": {k: rec[k] for k in (
                "actual_arrivals", "confirmed_inside", "segment_unconfirmed",
                "exited_total", "exited_via_gate", "exited_via_manual_credentialed",
                "on_park_roster")},
            "ticketing": ticketing,
        }

    def ticketing_status(self) -> dict:
        ov_entries = []
        for gid in self.s["gates"]:
            view = self.gate_view(gid)
            if view.get("reported_mode") not in ("entry", "both"):
                continue
            safety = self.entry_reachability(origin=view["entry_dir"][0])
            orders = [o for o in self.s["closure_orders"]
                      if o["status"] in ("active", "partially_lifted")]
            closed: set[str] = set()
            for o in orders:
                closed |= self.closed_now(o)
            reaches = sorted(set(safety.get("reachable", [])) & closed)
            latest = view.get("latest_command")
            confirmed = bool(latest and latest["status"] == "confirmed"
                             and latest.get("reply_mode") == view["reported_mode"])
            if confirmed and not reaches:
                ov_entries.append(gid)
        waiting = [t for t in self.s["tickets"].values() if t.get("state") == "sold"]
        return {
            "admitting_gates": ov_entries,
            "can_receive_next_batch": bool(ov_entries),
            "ticket_holders_not_entered": len(waiting),
            "waiting_tickets": waiting,
            "instruction_zh": "仅可在 admitting_gates 对应的真正恢复入口接待下一批游客",
        }


# 避免顶部 HTTPError 未使用告警（保留给未来细分）
_ = HTTPError
