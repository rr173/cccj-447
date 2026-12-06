#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
印染试验间 · 色浆管路调度后端
==============================
纯 Python 标准库实现（http.server + sqlite3），全程本地数据，不接真实设备。

两个各自持久化、互不共享可写状态的端：

  开单端  <数据目录>/orders.db
      已核实台账：管段内容、各罐已收/余量、订单、拒单记录。
      只按“当前已核实状态”审单；现场结果须经“核清”才落账，且核清幂等。

  现场端  <数据目录>/field.db  （模拟现场）
      真实管段内容、各罐实收、执行指令及其结果。
      指令一旦确定实送量（取消相当于 0）即不可更改：
      同一指令重送、并发提交不同结果都不能改变已经确定的实送量。

管段模型：有向、始终装满、体积为整数单位；每段记录从出口到入口的色浆顺序，
相邻单位不混合。每注入一单位，沿途各段出口最前一单位依次进入下一段或最终
出口，段内未出去的色浆留在原段（即使下次改走其他路线）。汇合口无额外存量，
未经过的管段不动。供料量充足，废液口不限容量。
"""
from __future__ import annotations

import argparse
import json
import os
import sqlite3
import threading
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

from scheduling import SchedError, SchedulingStore
from batchweigh import BwError, BwReplayHit, BatchWeighStore

# ---------------------------------------------------------------- 基础工具


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def canon(obj) -> str:
    """内容的规范 JSON 串，用于“同一内容”比对。"""
    return json.dumps(obj, ensure_ascii=False, sort_keys=True)


def is_int(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool)


def push_route(seg_units, route_segments, color, n):
    """沿有向路线注入 n 单位 color。

    seg_units: {管段id: [出口端, ..., 入口端]}，管段始终装满。
    每注入一单位：各段出口最前一单位流出并进入下一段入口，本段入口补入上一段来料。
    返回 (末端出口逐单位流出的颜色序列, 新管段状态)。不改动传入的 seg_units。
    """
    state = {sid: list(units) for sid, units in seg_units.items()}
    out = []
    for _ in range(n):
        c = color
        for sid in route_segments:
            seg = state[sid]
            head = seg.pop(0)   # 出口最前一单位流出
            seg.append(c)       # 入口补入上一段（或供料）来的一单位
            c = head
        out.append(c)
    return out, state


class ApiError(Exception):
    def __init__(self, code, reason, detail=""):
        super().__init__(detail or reason)
        self.code, self.reason, self.detail = code, reason, detail


class Reject(Exception):
    """开单被拒（会记入 rejections 台账）。"""
    def __init__(self, reason, detail):
        super().__init__(detail)
        self.reason, self.detail = reason, detail


# ---------------------------------------------------------------- 持久化

COMMON_SCHEMA = """
CREATE TABLE IF NOT EXISTS nodes(id TEXT PRIMARY KEY, kind TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS segments(id TEXT PRIMARY KEY,
    from_node TEXT NOT NULL, to_node TEXT NOT NULL, units TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS batches(id TEXT PRIMARY KEY, color TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tanks(node_id TEXT PRIMARY KEY,
    accept TEXT NOT NULL, capacity INTEGER NOT NULL, received TEXT NOT NULL);
"""

ORDERS_SCHEMA = COMMON_SCHEMA + """
CREATE TABLE IF NOT EXISTS orders(
    order_id TEXT PRIMARY KEY,
    content TEXT NOT NULL,            -- 开单内容（规范 JSON），用于重送比对
    batch_id TEXT NOT NULL, color TEXT NOT NULL,
    route_nodes TEXT NOT NULL, route_segments TEXT NOT NULL,
    dest_node TEXT NOT NULL, dest_kind TEXT NOT NULL,   -- tank | waste
    max_units INTEGER NOT NULL,
    status TEXT NOT NULL,             -- PENDING 待核清 | SETTLED 已落账
    actual_units INTEGER,             -- 核清后回填的实送量
    created_ts TEXT NOT NULL, settled_ts TEXT);
CREATE TABLE IF NOT EXISTS rejections(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT, reason TEXT NOT NULL, detail TEXT, content TEXT,
    ts TEXT NOT NULL);

-- 装桶后的仓库台账（质检放行 / 补签对应 / 出库锁定 / 召回分析）
CREATE TABLE IF NOT EXISTS wh_labels(
    label_id TEXT PRIMARY KEY,          -- 桶签号（全局唯一，登记后即占用）
    kind TEXT NOT NULL,                 -- ORIG=装桶时登记的原签；REPL=补签产生的新签
    unit_qty INTEGER NOT NULL,         -- 该桶单位量；补签组装量相同，新签继承组装量
    source_order TEXT,                  -- ORIG 签对应的已核清正品罐入罐单；REPL 为 NULL
    status TEXT NOT NULL,               -- ACTIVE=在库；RETIRED=补签旧签退出在库；DELIVERED=已出库
    birth_event TEXT,                   -- REPL 签由哪次补签事件产生
    ts TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS wh_qc(
    source_order TEXT PRIMARY KEY,      -- 质检结论按来源入罐单登记
    conclusion TEXT NOT NULL,          -- PENDING 待检(默认) | PASSED 通过 | QUARANTINED 隔离
    note TEXT, updated_ts TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS wh_qc_history(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_order TEXT NOT NULL, conclusion TEXT NOT NULL, note TEXT, ts TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS wh_relabels(
    event_id TEXT PRIMARY KEY,          -- 补签事件号（可由调用方指定）
    content TEXT NOT NULL,              -- 规范内容（事件号/旧签/新签/候选），重送比对
    old_labels TEXT NOT NULL,           -- JSON 数组：一组在库旧签
    new_labels TEXT NOT NULL,           -- JSON 数组：等量全新桶签
    candidates TEXT NOT NULL,            -- JSON 对象：{新签: [可能对应的旧签...]}
    ts TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS wh_clues(
    clue_id TEXT PRIMARY KEY,
    clue_type TEXT NOT NULL,            -- PAIR=某对签相符/不符；GROUP_COUNT=选定新签中来自某来源单的桶数
    event_id TEXT NOT NULL,             -- 线索所针对的补签事件
    payload TEXT NOT NULL,              -- JSON 具体内容
    ts TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS wh_outbound(
    outbound_id TEXT PRIMARY KEY,       -- 出库单号
    content TEXT NOT NULL,              -- 规范内容（单号+桶签集合），同单号同批取回原结果
    labels TEXT NOT NULL,               -- JSON 数组：当时提交的在库桶签（按提交顺序锁定）
    lines TEXT NOT NULL,                -- JSON 数组：[{label, unit_qty}] 锁定的签与数量
    total_units INTEGER NOT NULL,
    ts TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS wh_rejections(
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    scope TEXT, ref_id TEXT, reason TEXT NOT NULL, detail TEXT, ts TEXT NOT NULL);
"""

FIELD_SCHEMA = COMMON_SCHEMA + """
CREATE TABLE IF NOT EXISTS instructions(
    order_id TEXT PRIMARY KEY,
    content TEXT NOT NULL,
    batch_id TEXT NOT NULL, color TEXT NOT NULL,
    route_segments TEXT NOT NULL,
    dest_node TEXT NOT NULL, dest_kind TEXT NOT NULL,
    max_units INTEGER NOT NULL,
    status TEXT NOT NULL,             -- PENDING | DONE | CANCELED
    actual_units INTEGER,             -- 一旦写入不再改变
    updated_ts TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS receipts(  -- 现场实际入罐记录（查账用）
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL, tank_node TEXT NOT NULL, batch_id TEXT NOT NULL,
    units INTEGER NOT NULL, ts TEXT NOT NULL);
"""

ORDER_TABLES = ("nodes", "segments", "batches", "tanks", "orders", "rejections",
                "wh_labels", "wh_qc", "wh_qc_history", "wh_relabels",
                "wh_clues", "wh_outbound", "wh_rejections")
FIELD_TABLES = ("nodes", "segments", "batches", "tanks", "instructions", "receipts")


class Store:
    def __init__(self, path, schema):
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        self.conn = sqlite3.connect(path, check_same_thread=False)
        self.conn.row_factory = sqlite3.Row
        with self.conn:
            self.conn.executescript(schema)


def _nodes(conn):
    return {r["id"]: r["kind"] for r in conn.execute("SELECT * FROM nodes")}


def _segments(conn):
    return {r["id"]: {"from": r["from_node"], "to": r["to_node"],
                      "units": json.loads(r["units"])}
            for r in conn.execute("SELECT * FROM segments")}


def _batches(conn):
    return {r["id"]: r["color"] for r in conn.execute("SELECT * FROM batches")}


def _tanks(conn):
    return {r["node_id"]: {"accept": json.loads(r["accept"]),
                           "capacity": r["capacity"],
                           "received": json.loads(r["received"])}
            for r in conn.execute("SELECT * FROM tanks")}


# ---------------------------------------------------------------- 应用

class App:
    def __init__(self, data_dir):
        self.lock = threading.RLock()   # 串行化所有读写，保证并发下结果唯一确定
        self.orders = Store(os.path.join(data_dir, "orders.db"), ORDERS_SCHEMA)
        self.field = Store(os.path.join(data_dir, "field.db"), FIELD_SCHEMA)
        # 一班试样排程：表落在 orders.db，共用同一连接与同一把锁
        self.sched = SchedulingStore(self.orders.conn)
        # 小批色浆称量与补配：bw_* 表同样落在 orders.db，自带可重入锁
        self.bw = BatchWeighStore(self.orders.conn)

    # ---------------- 注册（两端写入相同的初始台账） ----------------

    def reset(self):
        with self.lock:
            for store, tables in ((self.orders, ORDER_TABLES), (self.field, FIELD_TABLES)):
                with store.conn:
                    for t in tables:
                        store.conn.execute(f"DELETE FROM {t}")
            # 排程表在 sched 初始化后才存在，单独清理（含 meta，恢复未开班状态）
            self.sched.reset()
            # 称量补配台账同样单独清理
            self.bw.reset()
        return {"ok": True}

    def _write_both(self, sql, params, dup_msg):
        try:
            with self.orders.conn:
                self.orders.conn.execute(sql, params)
            with self.field.conn:
                self.field.conn.execute(sql, params)
        except sqlite3.IntegrityError:
            raise ApiError(409, "DUPLICATE", dup_msg)

    def register_node(self, body):
        nid, kind = body.get("id"), body.get("kind")
        if not isinstance(nid, str) or not nid:
            raise ApiError(400, "BAD_NODE", "需要非空字符串 id")
        if kind not in ("supply", "junction", "tank", "waste"):
            raise ApiError(400, "BAD_NODE_KIND",
                           "kind 须为 supply/junction/tank/waste")
        with self.lock:
            self._write_both("INSERT INTO nodes(id,kind) VALUES(?,?)",
                             (nid, kind), f"节点 {nid!r} 已存在")
        return {"id": nid, "kind": kind}

    def register_segment(self, body):
        sid, frm, to = body.get("id"), body.get("from"), body.get("to")
        units = body.get("units")
        if not isinstance(sid, str) or not sid:
            raise ApiError(400, "BAD_SEGMENT", "需要非空字符串 id")
        if (not isinstance(units, list) or not units
                or not all(isinstance(c, str) for c in units)):
            raise ApiError(400, "BAD_SEGMENT_UNITS",
                           "units 需为非空颜色数组（从出口到入口，长度即体积）")
        with self.lock:
            nodes = _nodes(self.orders.conn)
            for n in (frm, to):
                if n not in nodes:
                    raise ApiError(400, "BAD_SEGMENT", f"节点 {n!r} 未登记")
            if nodes[frm] not in ("supply", "junction"):
                raise ApiError(400, "BAD_SEGMENT", f"起点 {frm!r} 须为供料点或汇合口")
            if nodes[to] not in ("junction", "tank", "waste"):
                raise ApiError(400, "BAD_SEGMENT", f"终点 {to!r} 须为汇合口/正品罐/废液口")
            for r in self.orders.conn.execute(
                    "SELECT id FROM segments WHERE from_node=? AND to_node=?", (frm, to)):
                raise ApiError(409, "DUPLICATE",
                               f"{frm!r}→{to!r} 已有管段 {r['id']!r}")
            self._write_both(
                "INSERT INTO segments(id,from_node,to_node,units) VALUES(?,?,?,?)",
                (sid, frm, to, json.dumps(units, ensure_ascii=False)),
                f"管段 {sid!r} 已存在")
        return {"id": sid, "from": frm, "to": to,
                "volume": len(units), "units_outlet_to_inlet": units}

    def register_batch(self, body):
        bid, color = body.get("id"), body.get("color")
        if not isinstance(bid, str) or not bid or not isinstance(color, str) or not color:
            raise ApiError(400, "BAD_BATCH", "需要非空 id 与 color")
        with self.lock:
            self._write_both("INSERT INTO batches(id,color) VALUES(?,?)",
                             (bid, color), f"批号 {bid!r} 已存在")
        return {"id": bid, "color": color}

    def register_tank(self, body):
        node_id = body.get("node_id")
        accept, capacity = body.get("accept"), body.get("capacity")
        if not isinstance(accept, list) or not accept \
                or not all(isinstance(c, str) for c in accept):
            raise ApiError(400, "BAD_TANK", "accept 需为非空颜色数组")
        if not is_int(capacity) or capacity < 0:
            raise ApiError(400, "BAD_TANK", "capacity 需为非负整数")
        with self.lock:
            nodes = _nodes(self.orders.conn)
            if nodes.get(node_id) != "tank":
                raise ApiError(400, "BAD_TANK", f"节点 {node_id!r} 不是已登记的正品罐")
            self._write_both(
                "INSERT INTO tanks(node_id,accept,capacity,received) VALUES(?,?,?,?)",
                (node_id, json.dumps(accept, ensure_ascii=False), capacity, "{}"),
                f"罐 {node_id!r} 已登记")
        return {"node_id": node_id, "accept": accept,
                "capacity": capacity, "remaining": capacity}

    # ---------------- 开单 ----------------

    def create_order(self, body):
        with self.lock:
            if not isinstance(body, dict):
                return self._reject(400, None, "BAD_BODY", "请求体需为 JSON 对象", None)
            content = {"order_id": body.get("order_id"),
                       "batch_id": body.get("batch_id"),
                       "route_nodes": body.get("route_nodes"),
                       "max_units": body.get("max_units")}
            order_id = content["order_id"]
            if not isinstance(order_id, str) or not order_id:
                return self._reject(400, None, "BAD_ORDER_ID",
                                    "order_id 需为非空字符串", content)
            row = self.orders.conn.execute(
                "SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
            if row:
                if row["content"] == canon(content):
                    # 值班员按单号重送同一内容 → 取回原单及当前进度
                    return 200, self._order_view(row)
                return self._reject(409, order_id, "ORDER_ID_REUSED",
                                    "单号已存在且内容不同，拒绝改内容重用", content)
            try:
                ctx = self._check_new_order(content)
            except Reject as r:
                return self._reject(422, order_id, r.reason, r.detail, content)
            ts = now_iso()
            with self.orders.conn:
                self.orders.conn.execute(
                    "INSERT INTO orders(order_id,content,batch_id,color,route_nodes,"
                    "route_segments,dest_node,dest_kind,max_units,status,created_ts)"
                    " VALUES(?,?,?,?,?,?,?,?,?,'PENDING',?)",
                    (order_id, canon(content), ctx["batch_id"], ctx["color"],
                     json.dumps(ctx["route_nodes"], ensure_ascii=False),
                     json.dumps(ctx["route_segments"], ensure_ascii=False),
                     ctx["dest_node"], ctx["dest_kind"], ctx["max_units"], ts))
            with self.field.conn:   # 向现场发放执行指令
                self.field.conn.execute(
                    "INSERT INTO instructions(order_id,content,batch_id,color,"
                    "route_segments,dest_node,dest_kind,max_units,status,updated_ts)"
                    " VALUES(?,?,?,?,?,?,?,?,'PENDING',?)",
                    (order_id, canon(content), ctx["batch_id"], ctx["color"],
                     json.dumps(ctx["route_segments"], ensure_ascii=False),
                     ctx["dest_node"], ctx["dest_kind"], ctx["max_units"], ts))
            return 201, self._order_view_by_id(order_id)

    def _check_new_order(self, c):
        oc = self.orders.conn
        batch_id, route_nodes, max_units = c["batch_id"], c["route_nodes"], c["max_units"]
        batches = _batches(oc)
        if batch_id not in batches:
            raise Reject("UNKNOWN_BATCH", f"供料批号 {batch_id!r} 未登记")
        color = batches[batch_id]
        if (not isinstance(route_nodes, list) or len(route_nodes) < 2
                or not all(isinstance(n, str) for n in route_nodes)):
            raise Reject("INVALID_ROUTE", "route_nodes 需为至少两个节点的数组")
        if len(set(route_nodes)) != len(route_nodes):
            raise Reject("INVALID_ROUTE", "路线重复经过节点")
        if not is_int(max_units) or max_units < 1:
            raise Reject("BAD_MAX_UNITS", "max_units 需为正整数")
        nodes = _nodes(oc)
        for n in route_nodes:
            if n not in nodes:
                raise Reject("INVALID_ROUTE", f"节点 {n!r} 未登记")
        if nodes[route_nodes[0]] != "supply":
            raise Reject("INVALID_ROUTE", f"起点 {route_nodes[0]!r} 不是供料点")
        for n in route_nodes[1:-1]:
            if nodes[n] != "junction":
                raise Reject("INVALID_ROUTE", f"途经节点 {n!r} 不是汇合口")
        if nodes[route_nodes[-1]] not in ("tank", "waste"):
            raise Reject("INVALID_ROUTE", "终点必须是正品罐或废液口")
        segs = _segments(oc)
        by_pair = {(s["from"], s["to"]): sid for sid, s in segs.items()}
        route_segments = []
        for a, b in zip(route_nodes, route_nodes[1:]):
            sid = by_pair.get((a, b))
            if not sid:
                raise Reject("INVALID_ROUTE", f"{a!r}→{b!r} 之间无管段")
            route_segments.append(sid)
        dest_node, dest_kind = route_nodes[-1], nodes[route_nodes[-1]]
        # 冲突：结果未核清的单据所涉管段、同一正品罐（共用废液口不算冲突）
        for p in oc.execute("SELECT * FROM orders WHERE status='PENDING'"):
            shared = sorted(set(json.loads(p["route_segments"])) & set(route_segments))
            if shared:
                raise Reject("UNVERIFIED_ORDER_CONFLICT",
                             f"订单 {p['order_id']} 结果未核清，路线共用管段 {shared}，"
                             "暂不能发放执行指令")
            if (dest_kind == "tank" and p["dest_kind"] == "tank"
                    and p["dest_node"] == dest_node):
                raise Reject("UNVERIFIED_ORDER_CONFLICT",
                             f"订单 {p['order_id']} 结果未核清，同一正品罐 {dest_node}，"
                             "暂不能发放执行指令")
        # 正品罐：按当前已核实状态推算，该单允许的每种实送量(0..max)都必须合法
        if dest_kind == "tank":
            tanks = _tanks(oc)
            if dest_node not in tanks:
                raise Reject("INVALID_ROUTE", f"罐 {dest_node} 未登记接收规则")
            tank = tanks[dest_node]
            seg_units = {sid: segs[sid]["units"] for sid in route_segments}
            out, _ = push_route(seg_units, route_segments, color, max_units)
            for i, cu in enumerate(out, 1):
                if cu not in tank["accept"]:
                    raise Reject(
                        "COLOR_NOT_ACCEPTED",
                        f"按已核实状态推算，送入第 {i} 单位时进入 {dest_node} 的色浆为 "
                        f"{cu!r}，该罐只接受 {tank['accept']}；请先向废液口冲洗或降低 max_units")
            remaining = tank["capacity"] - sum(tank["received"].values())
            if max_units > remaining:
                raise Reject("CAPACITY_EXCEEDED",
                             f"罐 {dest_node} 剩余容量 {remaining}，小于 max_units={max_units}")
        return {"batch_id": batch_id, "color": color, "route_nodes": route_nodes,
                "route_segments": route_segments, "dest_node": dest_node,
                "dest_kind": dest_kind, "max_units": max_units}

    def _reject(self, code, order_id, reason, detail, content):
        with self.orders.conn:
            self.orders.conn.execute(
                "INSERT INTO rejections(order_id,reason,detail,content,ts)"
                " VALUES(?,?,?,?,?)",
                (order_id, reason, detail,
                 canon(content) if content is not None else None, now_iso()))
        return code, {"order_id": order_id, "error": reason, "detail": detail}

    # ---------------- 核清（把现场结果按实送量落账，幂等） ----------------

    def reconcile(self, order_id):
        with self.lock:
            row = self.orders.conn.execute(
                "SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
            if not row:
                raise ApiError(404, "NO_SUCH_ORDER", f"无订单 {order_id!r}")
            if row["status"] == "SETTLED":
                # 同一结果来回传送只落账一次
                return 200, self._order_view(row)
            instr = self.field.conn.execute(
                "SELECT * FROM instructions WHERE order_id=?", (order_id,)).fetchone()
            if instr is None or instr["status"] == "PENDING":
                raise ApiError(409, "RESULT_PENDING",
                               "现场尚未确定实送量，无法核清")
            k = instr["actual_units"]
            route_segments = json.loads(row["route_segments"])
            segs = _segments(self.orders.conn)
            seg_units = {sid: segs[sid]["units"] for sid in route_segments}
            _, new_state = push_route(seg_units, route_segments, row["color"], k)
            with self.orders.conn:
                for sid, units in new_state.items():
                    self.orders.conn.execute(
                        "UPDATE segments SET units=? WHERE id=?",
                        (json.dumps(units, ensure_ascii=False), sid))
                if row["dest_kind"] == "tank" and k:
                    trow = self.orders.conn.execute(
                        "SELECT * FROM tanks WHERE node_id=?",
                        (row["dest_node"],)).fetchone()
                    received = json.loads(trow["received"])
                    received[row["batch_id"]] = received.get(row["batch_id"], 0) + k
                    self.orders.conn.execute(
                        "UPDATE tanks SET received=? WHERE node_id=?",
                        (json.dumps(received, ensure_ascii=False), row["dest_node"]))
                self.orders.conn.execute(
                    "UPDATE orders SET status='SETTLED', actual_units=?, settled_ts=?"
                    " WHERE order_id=?", (k, now_iso(), order_id))
            return 200, self._order_view_by_id(order_id)

    def reconcile_all(self):
        """查回所有未决结果并按实际送入量落账（重启后恢复用）。"""
        with self.lock:
            out = []
            rows = self.orders.conn.execute(
                "SELECT order_id FROM orders WHERE status='PENDING'"
                " ORDER BY created_ts").fetchall()
            for r in rows:
                instr = self.field.conn.execute(
                    "SELECT status FROM instructions WHERE order_id=?",
                    (r["order_id"],)).fetchone()
                if instr and instr["status"] != "PENDING":
                    _, view = self.reconcile(r["order_id"])
                    out.append(view)
                else:
                    out.append({"order_id": r["order_id"],
                                "skipped": "现场尚未确定实送量"})
            return 200, {"results": out}

    # ---------------- 模拟现场 ----------------

    def field_execute(self, order_id, body):
        units = (body or {}).get("units") if isinstance(body, dict) else None
        with self.lock:
            instr = self.field.conn.execute(
                "SELECT * FROM instructions WHERE order_id=?", (order_id,)).fetchone()
            if not instr:
                raise ApiError(404, "NO_SUCH_INSTRUCTION", "无此执行指令")
            if instr["status"] != "PENDING":
                # 实送量已确定：重送/并发提交不同结果都不能改变
                return 200, {"order_id": order_id, "status": instr["status"],
                             "actual_units": instr["actual_units"],
                             "note": "实送量已确定，本次提交未改变结果"}
            if not is_int(units) or not (0 <= units <= instr["max_units"]):
                raise ApiError(400, "BAD_UNITS",
                               f"units 须为 0..{instr['max_units']} 的整数")
            route_segments = json.loads(instr["route_segments"])
            segs = _segments(self.field.conn)
            seg_units = {sid: segs[sid]["units"] for sid in route_segments}
            _, new_state = push_route(seg_units, route_segments, instr["color"], units)
            ts = now_iso()
            with self.field.conn:
                for sid, u in new_state.items():
                    self.field.conn.execute(
                        "UPDATE segments SET units=? WHERE id=?",
                        (json.dumps(u, ensure_ascii=False), sid))
                if instr["dest_kind"] == "tank" and units:
                    trow = self.field.conn.execute(
                        "SELECT * FROM tanks WHERE node_id=?",
                        (instr["dest_node"],)).fetchone()
                    received = json.loads(trow["received"])
                    received[instr["batch_id"]] = received.get(instr["batch_id"], 0) + units
                    self.field.conn.execute(
                        "UPDATE tanks SET received=? WHERE node_id=?",
                        (json.dumps(received, ensure_ascii=False), instr["dest_node"]))
                    self.field.conn.execute(
                        "INSERT INTO receipts(order_id,tank_node,batch_id,units,ts)"
                        " VALUES(?,?,?,?,?)",
                        (order_id, instr["dest_node"], instr["batch_id"], units, ts))
                self.field.conn.execute(
                    "UPDATE instructions SET status='DONE', actual_units=?, updated_ts=?"
                    " WHERE order_id=?", (units, ts, order_id))
            return 200, {"order_id": order_id, "status": "DONE",
                         "actual_units": units}

    def field_cancel(self, order_id):
        with self.lock:
            instr = self.field.conn.execute(
                "SELECT * FROM instructions WHERE order_id=?", (order_id,)).fetchone()
            if not instr:
                raise ApiError(404, "NO_SUCH_INSTRUCTION", "无此执行指令")
            if instr["status"] != "PENDING":
                raise ApiError(409, "ALREADY_EXECUTED",
                               f"指令已执行（实送 {instr['actual_units']}），不能取消")
            with self.field.conn:
                self.field.conn.execute(
                    "UPDATE instructions SET status='CANCELED', actual_units=0,"
                    " updated_ts=? WHERE order_id=?", (now_iso(), order_id))
            return 200, {"order_id": order_id, "status": "CANCELED", "actual_units": 0}

    # ---------------- 查询 / 查账 ----------------

    def _order_view(self, row):
        o = dict(row)
        instr = self.field.conn.execute(
            "SELECT status, actual_units FROM instructions WHERE order_id=?",
            (o["order_id"],)).fetchone()
        return {
            "order_id": o["order_id"],
            "content": json.loads(o["content"]),
            "batch_id": o["batch_id"], "color": o["color"],
            "route_nodes": json.loads(o["route_nodes"]),
            "route_segments": json.loads(o["route_segments"]),
            "dest_node": o["dest_node"], "dest_kind": o["dest_kind"],
            "max_units": o["max_units"],
            "status": o["status"],            # PENDING 待核清 / SETTLED 已落账
            "actual_units": o["actual_units"],
            "field": ({"status": instr["status"],
                       "actual_units": instr["actual_units"]} if instr else None),
            "created_ts": o["created_ts"], "settled_ts": o["settled_ts"],
        }

    def _order_view_by_id(self, order_id):
        row = self.orders.conn.execute(
            "SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
        return self._order_view(row)

    def get_order(self, order_id):
        with self.lock:
            row = self.orders.conn.execute(
                "SELECT * FROM orders WHERE order_id=?", (order_id,)).fetchone()
            if not row:
                raise ApiError(404, "NO_SUCH_ORDER", f"无订单 {order_id!r}")
            return self._order_view(row)

    def list_orders(self):
        with self.lock:
            rows = self.orders.conn.execute(
                "SELECT * FROM orders ORDER BY created_ts, order_id").fetchall()
            return [self._order_view(r) for r in rows]

    def list_rejections(self):
        with self.lock:
            out = []
            for r in self.orders.conn.execute("SELECT * FROM rejections ORDER BY id"):
                d = dict(r)
                if d["content"]:
                    d["content"] = json.loads(d["content"])
                out.append(d)
            return out

    def _instr_view(self, r):
        return {"order_id": r["order_id"], "batch_id": r["batch_id"],
                "color": r["color"],
                "route_segments": json.loads(r["route_segments"]),
                "dest_node": r["dest_node"], "dest_kind": r["dest_kind"],
                "max_units": r["max_units"], "status": r["status"],
                "actual_units": r["actual_units"], "updated_ts": r["updated_ts"]}

    def get_instruction(self, order_id):
        with self.lock:
            r = self.field.conn.execute(
                "SELECT * FROM instructions WHERE order_id=?", (order_id,)).fetchone()
            if not r:
                raise ApiError(404, "NO_SUCH_INSTRUCTION", "无此执行指令")
            return self._instr_view(r)

    def list_instructions(self):
        with self.lock:
            return [self._instr_view(r) for r in self.field.conn.execute(
                "SELECT * FROM instructions ORDER BY updated_ts, order_id")]

    def list_receipts(self):
        with self.lock:
            return [dict(r) for r in self.field.conn.execute(
                "SELECT * FROM receipts ORDER BY id")]

    def audit_tanks(self):
        """每个正品罐实际收到的各供料批号和数量（actual=现场真值，verified=已核实台账）。"""
        with self.lock:
            verified, actual = _tanks(self.orders.conn), _tanks(self.field.conn)
            out = []
            for node, t in verified.items():
                a = actual.get(node, {"received": {}, "capacity": t["capacity"]})
                out.append({
                    "tank": node, "accept": t["accept"], "capacity": t["capacity"],
                    "verified": {"received": t["received"],
                                 "remaining": t["capacity"] - sum(t["received"].values())},
                    "actual": {"received": a["received"],
                               "remaining": a["capacity"] - sum(a["received"].values())},
                })
            return out

    def state(self, side):
        with self.lock:
            if side not in ("verified", "actual"):
                raise ApiError(400, "BAD_SIDE", "side 须为 verified 或 actual")
            conn = self.field.conn if side == "actual" else self.orders.conn
            segs, tanks = _segments(conn), _tanks(conn)
            return {
                "side": side,
                "nodes": _nodes(conn),
                "segments": {sid: {"from": s["from"], "to": s["to"],
                                   "volume": len(s["units"]),
                                   "units_outlet_to_inlet": s["units"]}
                             for sid, s in segs.items()},
                "batches": _batches(conn),
                "tanks": {t: {"accept": v["accept"], "capacity": v["capacity"],
                              "received": v["received"],
                              "remaining": v["capacity"] - sum(v["received"].values())}
                          for t, v in tanks.items()},
            }

    # ---------------- 装桶后的仓库台账：装桶登记 / 质检 / 补签 / 线索 / 出库 / 召回 ----

    def _wh_log_reject(self, scope, ref_id, reason, detail):
        try:
            with self.orders.conn:
                self.orders.conn.execute(
                    "INSERT INTO wh_rejections(scope,ref_id,reason,detail,ts)"
                    " VALUES(?,?,?,?,?)",
                    (scope, ref_id, reason, detail, now_iso()))
        except sqlite3.Error:
            pass

    def _source_order_row(self, source_order):
        """取已核清的正品罐入罐单；不存在/不合格抛 ApiError。"""
        if not isinstance(source_order, str) or not source_order:
            raise ApiError(400, "BAD_SOURCE_ORDER", "source_order 需为非空字符串")
        row = self.orders.conn.execute(
            "SELECT * FROM orders WHERE order_id=?", (source_order,)).fetchone()
        if row is None:
            raise ApiError(404, "SOURCE_ORDER_NOT_FOUND",
                           f"入罐单 {source_order!r} 不存在；装桶只能对应已核清正品罐入罐单")
        if row["status"] != "SETTLED" or row["dest_kind"] != "tank":
            raise ApiError(422, "SOURCE_NOT_VERIFIED_TANK",
                           f"入罐单 {source_order!r} 尚非已核清的正品罐入罐单"
                           f"（status={row['status']}, dest_kind={row['dest_kind']}）")
        return row

    def wh_bottle(self, body):
        """装桶登记：一张从未使用的桶签 + 正整数单位量 + 一张已核清正品罐入罐单。"""
        if not isinstance(body, dict):
            raise ApiError(400, "BAD_BODY", "请求体需为 JSON 对象")
        label_id, qty, source_order = (body.get("label_id"), body.get("unit_qty"),
                                       body.get("source_order"))
        if not isinstance(label_id, str) or not label_id:
            raise ApiError(400, "BAD_LABEL_ID", "label_id 需为非空字符串")
        if not is_int(qty) or qty < 1:
            raise ApiError(400, "BAD_UNIT_QTY", "unit_qty 需为正整数")
        with self.lock:
            src = self._source_order_row(source_order)
            if self.orders.conn.execute(
                    "SELECT 1 FROM wh_labels WHERE label_id=?", (label_id,)).fetchone():
                raise ApiError(409, "LABEL_EXISTS", f"桶签 {label_id!r} 已登记，不能重复使用")
            used = self.orders.conn.execute(
                "SELECT COALESCE(SUM(unit_qty),0) AS s FROM wh_labels"
                " WHERE kind='ORIG' AND source_order=?", (source_order,)).fetchone()["s"]
            limit = src["actual_units"] or 0
            if used + qty > limit:
                detail = (f"入罐单 {source_order} 核清实送 {limit} 单位，已登记装桶 "
                          f"{used}，本次 {qty}，合计 {used + qty} 超过核清实送量")
                self._wh_log_reject("bottling", label_id, "BOTTLING_CAP_EXCEEDED", detail)
                raise ApiError(422, "BOTTLING_CAP_EXCEEDED", detail)
            ts = now_iso()
            with self.orders.conn:
                self.orders.conn.execute(
                    "INSERT INTO wh_labels(label_id,kind,unit_qty,source_order,status,"
                    "birth_event,ts) VALUES(?,?,?,?,?,?,?)",
                    (label_id, "ORIG", qty, source_order, LABEL_ACTIVE, None, ts))
            return 201, {"label_id": label_id, "kind": "ORIG", "unit_qty": qty,
                         "source_order": source_order, "status": LABEL_ACTIVE,
                         "birth_event": None, "ts": ts,
                         "source_actual_units": limit,
                         "bottled_total_after": used + qty}

    def wh_set_qc(self, body):
        """质检结论按来源单登记；默认待检，复验可改为通过/隔离/待检。"""
        if not isinstance(body, dict):
            raise ApiError(400, "BAD_BODY", "请求体需为 JSON 对象")
        source_order, conclusion = body.get("source_order"), body.get("conclusion")
        note = body.get("note")
        if note is not None and not isinstance(note, str):
            raise ApiError(400, "BAD_NOTE", "note 需为字符串")
        if conclusion not in QC_VALUES:
            raise ApiError(400, "BAD_QC_CONCLUSION",
                           f"conclusion 须为 {'/'.join(QC_VALUES)}")
        with self.lock:
            self._source_order_row(source_order)
            ts = now_iso()
            with self.orders.conn:
                self.orders.conn.execute(
                    "INSERT INTO wh_qc(source_order,conclusion,note,updated_ts)"
                    " VALUES(?,?,?,?) ON CONFLICT(source_order) DO UPDATE SET"
                    " conclusion=excluded.conclusion, note=excluded.note,"
                    " updated_ts=excluded.updated_ts",
                    (source_order, conclusion, note, ts))
                self.orders.conn.execute(
                    "INSERT INTO wh_qc_history(source_order,conclusion,note,ts)"
                    " VALUES(?,?,?,?)", (source_order, conclusion, note, ts))
            return 200, self._qc_view(source_order)

    def _qc_view(self, source_order):
        row = self.orders.conn.execute(
            "SELECT * FROM wh_qc WHERE source_order=?", (source_order,)).fetchone()
        history = [dict(r) for r in self.orders.conn.execute(
            "SELECT conclusion,note,ts FROM wh_qc_history WHERE source_order=?"
            " ORDER BY id", (source_order,))]
        return {"source_order": source_order,
                "conclusion": row["conclusion"] if row else QC_PENDING,
                "note": row["note"] if row else None,
                "updated_ts": row["updated_ts"] if row else None,
                "history": history}

    def wh_get_qc(self, source_order):
        with self.lock:
            self._source_order_row(source_order)
            return self._qc_view(source_order)

    def wh_list_qc(self):
        with self.lock:
            src_rows = self.orders.conn.execute(
                "SELECT order_id, actual_units FROM orders"
                " WHERE status='SETTLED' AND dest_kind='tank' ORDER BY created_ts").fetchall()
            out = []
            for r in src_rows:
                v = self._qc_view(r["order_id"])
                bottled = self.orders.conn.execute(
                    "SELECT COALESCE(SUM(unit_qty),0) AS s FROM wh_labels"
                    " WHERE kind='ORIG' AND source_order=?", (r["order_id"],)).fetchone()["s"]
                v["actual_units"] = r["actual_units"]
                v["bottled_units"] = bottled
                out.append(v)
            return {"qc": out}

    def _clue_view(self, r):
        return {"clue_id": r["clue_id"], "clue_type": r["clue_type"],
                "event_id": r["event_id"], "payload": json.loads(r["payload"]),
                "ts": r["ts"]}

    def _relabel_view(self, r):
        d = {"event_id": r["event_id"],
             "old_labels": json.loads(r["old_labels"]),
             "new_labels": json.loads(r["new_labels"]),
             "candidates": json.loads(r["candidates"]), "ts": r["ts"]}
        d["clues"] = [self._clue_view(c) for c in self.orders.conn.execute(
            "SELECT * FROM wh_clues WHERE event_id=? ORDER BY rowid", (r["event_id"],))]
        return d

    def wh_list_relabels(self):
        with self.lock:
            return {"relabels": [self._relabel_view(r) for r in self.orders.conn.execute(
                "SELECT * FROM wh_relabels ORDER BY rowid")]}

    def wh_list_clues(self):
        with self.lock:
            return {"clues": [self._clue_view(r) for r in self.orders.conn.execute(
                "SELECT * FROM wh_clues ORDER BY rowid")]}

    def wh_list_labels(self):
        with self.lock:
            return {"labels": [dict(r) for r in self.orders.conn.execute(
                "SELECT label_id,kind,unit_qty,source_order,status,birth_event,ts"
                " FROM wh_labels ORDER BY rowid")]}

    def wh_sources(self):
        """可装桶/可质检的来源入罐单及装桶占用、当前质检结论。"""
        with self.lock:
            rows = self.orders.conn.execute(
                "SELECT order_id,batch_id,color,actual_units,settled_ts FROM orders"
                " WHERE status='SETTLED' AND dest_kind='tank' ORDER BY settled_ts,order_id"
            ).fetchall()
            out = []
            for r in rows:
                bottled = self.orders.conn.execute(
                    "SELECT COALESCE(SUM(unit_qty),0) AS s, COUNT(*) AS n FROM wh_labels"
                    " WHERE kind='ORIG' AND source_order=?", (r["order_id"],)).fetchone()
                qc = self.orders.conn.execute(
                    "SELECT conclusion FROM wh_qc WHERE source_order=?",
                    (r["order_id"],)).fetchone()
                out.append({"source_order": r["order_id"], "batch_id": r["batch_id"],
                             "color": r["color"], "verified_units": r["actual_units"],
                             "bottled_units": bottled["s"], "bucket_count": bottled["n"],
                             "remaining_to_bottle": (r["actual_units"] or 0) - bottled["s"],
                             "qc": qc["conclusion"] if qc else QC_PENDING})
            return {"sources": out}

    def wh_relabel(self, body):
        """补签登记：一组在库旧签 + 等量全新签 + 每张新签的候选旧签。

        登记后全部历史必须仍存在至少一种同时满足所有记录的实物对应，否则拒收且不落库。
        """
        if not isinstance(body, dict):
            raise ApiError(400, "BAD_BODY", "请求体需为 JSON 对象")
        event_id = body.get("event_id")
        old_labels = body.get("old_labels")
        new_labels = body.get("new_labels")
        candidates = body.get("candidates")
        if event_id is not None and (not isinstance(event_id, str) or not event_id):
            raise ApiError(400, "BAD_EVENT_ID", "event_id 需为非空字符串")
        if (not isinstance(old_labels, list) or not old_labels
                or not all(isinstance(x, str) and x for x in old_labels)):
            raise ApiError(400, "BAD_OLD_LABELS", "old_labels 需为非空字符串数组")
        if (not isinstance(new_labels, list) or not new_labels
                or not all(isinstance(x, str) and x for x in new_labels)):
            raise ApiError(400, "BAD_NEW_LABELS", "new_labels 需为非空字符串数组")
        if len(old_labels) != len(new_labels):
            raise ApiError(400, "LABEL_COUNT_MISMATCH",
                           f"旧签 {len(old_labels)} 张与新签 {len(new_labels)} 张必须等量")
        if len(set(old_labels)) != len(old_labels):
            raise ApiError(400, "DUP_OLD_LABEL", "同一补签组内旧签不得重复")
        if len(set(new_labels)) != len(new_labels):
            raise ApiError(400, "DUP_NEW_LABEL", "同一补签组内新签不得重复")
        if set(old_labels) & set(new_labels):
            raise ApiError(400, "LABEL_OVERLAP", "新签须为全新签，不得与旧签同号")
        if not isinstance(candidates, dict) or not candidates:
            raise ApiError(400, "BAD_CANDIDATES", "candidates 需为 {新签: [可能旧签...]} 对象")
        with self.lock:
            existing = None
            if event_id:
                existing = self.orders.conn.execute(
                    "SELECT * FROM wh_relabels WHERE event_id=?", (event_id,)).fetchone()
                content = canon({"event_id": event_id, "old_labels": old_labels,
                                 "new_labels": new_labels, "candidates": candidates})
                if existing:
                    if existing["content"] == content:
                        return 200, self._relabel_view(existing)
                    detail = f"补签事件 {event_id!r} 已存在且内容不同，拒绝重用"
                    self._wh_log_reject("relabel", event_id,
                                        "RELABEL_ID_REUSED", detail)
                    raise ApiError(409, "RELABEL_ID_REUSED", detail)
            # 结构校验：旧签都存在且在库；新签都未使用；候选合法；组装量相同
            label_rows = {r["label_id"]: r for r in self.orders.conn.execute(
                "SELECT * FROM wh_labels")}
            group_qty = None
            for o in old_labels:
                row = label_rows.get(o)
                if row is None:
                    raise ApiError(404, "UNKNOWN_LABEL", f"旧签 {o!r} 未登记")
                if row["status"] != LABEL_ACTIVE:
                    raise ApiError(409, "LABEL_NOT_IN_STOCK",
                                   f"旧签 {o!r} 当前状态为 {row['status']}，不在库，不能参与补签")
                if group_qty is None:
                    group_qty = row["unit_qty"]
                elif row["unit_qty"] != group_qty:
                    raise ApiError(422, "GROUP_FILL_MISMATCH",
                                   f"补签组桶装量须相同：{old_labels[0]} 为 {group_qty}，"
                                   f"{o} 为 {row['unit_qty']}")
            for n in new_labels:
                if n in label_rows:
                    raise ApiError(409, "NEW_LABEL_NOT_FRESH",
                                   f"新签 {n!r} 已登记过，补签须使用全新桶签")
            old_set = set(old_labels)
            for n in new_labels:
                dom = candidates.get(n)
                if not isinstance(dom, list) or not dom \
                        or not all(isinstance(o, str) and o for o in dom):
                    raise ApiError(400, "BAD_CANDIDATES",
                                   f"新签 {n!r} 的候选旧签需为非空字符串数组")
                if len(set(dom)) != len(dom):
                    raise ApiError(400, "BAD_CANDIDATES", f"新签 {n!r} 候选旧签重复")
                bad = [o for o in dom if o not in old_set]
                if bad:
                    raise ApiError(400, "BAD_CANDIDATES",
                                   f"新签 {n!r} 的候选 {bad} 不在本次旧签组内")
            # 预判：叠加本次事件后全部历史仍须可满足
            if not event_id:
                event_id = "RL-" + now_iso().replace("-", "").replace(":", "").replace(
                    "+", "") + "-" + str(self.orders.conn.execute(
                        "SELECT COUNT(*) AS c FROM wh_relabels").fetchone()["c"] + 1)
            extra_event = {"event_id": event_id, "old": list(old_labels),
                           "new": list(new_labels),
                           "candidates": {n: list(candidates[n]) for n in new_labels}}
            extra_labels = {n: {"kind": "REPL", "qty": group_qty, "source": None,
                                 "birth": event_id} for n in new_labels}
            model = model_from_db(self.orders.conn, extra_event=extra_event,
                                  extra_labels=extra_labels)
            ok, bad_comp = model_feasible(model)
            if not ok:
                detail = (f"补签 {event_id} 的候选/对应关系与全部既有记录冲突："
                          f"分量 {bad_comp} 不存在同时满足所有记录的实物对应")
                self._wh_log_reject("relabel", event_id,
                                    "CORRESPONDENCE_INCONSISTENT", detail)
                raise ApiError(422, "CORRESPONDENCE_INCONSISTENT", detail)
            ts = now_iso()
            content = canon({"event_id": event_id, "old_labels": old_labels,
                             "new_labels": new_labels, "candidates": candidates})
            with self.orders.conn:
                self.orders.conn.execute(
                    "INSERT INTO wh_relabels(event_id,content,old_labels,new_labels,"
                    "candidates,ts) VALUES(?,?,?,?,?,?)",
                    (event_id, content, json.dumps(old_labels, ensure_ascii=False),
                     json.dumps(new_labels, ensure_ascii=False),
                     json.dumps(candidates, ensure_ascii=False), ts))
                for n in new_labels:
                    self.orders.conn.execute(
                        "INSERT INTO wh_labels(label_id,kind,unit_qty,source_order,status,"
                        "birth_event,ts) VALUES(?,?,?,?,?,?,?)",
                        (n, "REPL", group_qty, None, LABEL_ACTIVE, event_id, ts))
                for o in old_labels:
                    self.orders.conn.execute(
                        "UPDATE wh_labels SET status=? WHERE label_id=?",
                        (LABEL_RETIRED, o))
            view = self._relabel_view(self.orders.conn.execute(
                "SELECT * FROM wh_relabels WHERE event_id=?", (event_id,)).fetchone())
            view["group_unit_qty"] = group_qty
            view["consistent"] = True
            return 201, view

    def wh_add_clue(self, body):
        """补记线索：PAIR（某对签确定相符/不符）或 GROUP_COUNT（选定新签中来自某来源单的桶数）。

        线索可针对已换签甚至已出库的历史；加入后若全部历史无任一可行对应则拒收。
        """
        if not isinstance(body, dict):
            raise ApiError(400, "BAD_BODY", "请求体需为 JSON 对象")
        clue_type = body.get("clue_type")
        event_id = body.get("event_id")
        clue_id = body.get("clue_id")
        if clue_id is not None and (not isinstance(clue_id, str) or not clue_id):
            raise ApiError(400, "BAD_CLUE_ID", "clue_id 需为非空字符串")
        if not isinstance(event_id, str) or not event_id:
            raise ApiError(400, "BAD_EVENT_ID", "event_id 需为非空字符串")
        with self.lock:
            ev_row = self.orders.conn.execute(
                "SELECT * FROM wh_relabels WHERE event_id=?", (event_id,)).fetchone()
            if ev_row is None:
                raise ApiError(404, "NO_SUCH_RELABEL", f"无补签事件 {event_id!r}")
            ev = {"old": json.loads(ev_row["old_labels"]),
                  "new": json.loads(ev_row["new_labels"])}
            if clue_id and self.orders.conn.execute(
                    "SELECT 1 FROM wh_clues WHERE clue_id=?", (clue_id,)).fetchone():
                row = self.orders.conn.execute(
                    "SELECT * FROM wh_clues WHERE clue_id=?", (clue_id,)).fetchone()
                return 200, self._clue_view(row)
            if clue_type == "PAIR":
                n, o, relation = (body.get("new_label"), body.get("old_label"),
                                  body.get("relation"))
                if relation not in ("MATCH", "MISMATCH"):
                    raise ApiError(400, "BAD_PAIR_RELATION",
                                   "PAIR 线索的 relation 须为 MATCH 或 MISMATCH")
                if not isinstance(n, str) or n not in ev["new"]:
                    raise ApiError(400, "BAD_PAIR_LABEL",
                                   f"new_label {n!r} 必须是事件 {event_id} 的新签")
                if not isinstance(o, str) or o not in ev["old"]:
                    raise ApiError(400, "BAD_PAIR_LABEL",
                                   f"old_label {o!r} 必须是事件 {event_id} 的旧签")
                payload = {"new_label": n, "old_label": o, "relation": relation}
                semantic = canon({"clue_type": "PAIR", "event_id": event_id, **payload})
            elif clue_type == "GROUP_COUNT":
                selected = body.get("selected_new_labels")
                source_order, count = body.get("source_order"), body.get("count")
                if (not isinstance(selected, list) or not selected
                        or not all(isinstance(x, str) for x in selected)):
                    raise ApiError(400, "BAD_SELECTED",
                                   "selected_new_labels 需为非空字符串数组")
                if len(set(selected)) != len(selected):
                    raise ApiError(400, "BAD_SELECTED", "选定新签不得重复")
                bad = [n for n in selected if n not in ev["new"]]
                if bad:
                    raise ApiError(400, "BAD_SELECTED",
                                   f"选定签 {bad} 不是事件 {event_id} 的新签")
                if not is_int(count) or not (0 <= count <= len(selected)):
                    raise ApiError(400, "BAD_COUNT",
                                   f"count 须为 0..{len(selected)} 的整数")
                self._source_order_row(source_order)
                payload = {"selected_new_labels": list(selected),
                           "source_order": source_order, "count": count}
                semantic = canon({"clue_type": "GROUP_COUNT", "event_id": event_id,
                                 **payload})
            else:
                raise ApiError(400, "BAD_CLUE_TYPE",
                               "clue_type 须为 PAIR 或 GROUP_COUNT")
            # 语义完全相同的线索重复提交 → 幂等取回
            for r in self.orders.conn.execute("SELECT * FROM wh_clues WHERE event_id=?",
                                             (event_id,)):
                if canon({"clue_type": r["clue_type"], "event_id": r["event_id"],
                          **json.loads(r["payload"])}) == semantic:
                    return 200, self._clue_view(r)
            if not clue_id:
                clue_id = "CL-" + str(self.orders.conn.execute(
                    "SELECT COUNT(*) AS c FROM wh_clues").fetchone()["c"] + 1)
            clue = {"clue_id": clue_id, "clue_type": clue_type,
                    "event_id": event_id, "payload": payload}
            model = model_from_db(self.orders.conn, extra_clue=clue)
            ok, bad_comp = model_feasible(model)
            if not ok:
                detail = (f"线索 {clue_id} 与全部既有记录不相容：分量 {bad_comp} "
                          "不存在同时满足所有记录的实物对应，本次登记拒收")
                self._wh_log_reject("clue", clue_id,
                                    "CORRESPONDENCE_INCONSISTENT", detail)
                raise ApiError(422, "CORRESPONDENCE_INCONSISTENT", detail)
            ts = now_iso()
            with self.orders.conn:
                self.orders.conn.execute(
                    "INSERT INTO wh_clues(clue_id,clue_type,event_id,payload,ts)"
                    " VALUES(?,?,?,?,?)",
                    (clue_id, clue_type, event_id,
                     json.dumps(payload, ensure_ascii=False), ts))
            clue["ts"] = ts
            return 201, clue

    def wh_outbound(self, body):
        """按出库单号一次提交一组在库桶签；全部可行对应中来源均已通过质检才整单出库。

        同单号同批桶 → 取回原结果；同单号换批 → 409；已交付桶签不得重复交付。
        """
        if not isinstance(body, dict):
            raise ApiError(400, "BAD_BODY", "请求体需为 JSON 对象")
        outbound_id, labels = body.get("outbound_id"), body.get("labels")
        if not isinstance(outbound_id, str) or not outbound_id:
            raise ApiError(400, "BAD_OUTBOUND_ID", "outbound_id 需为非空字符串")
        if (not isinstance(labels, list) or not labels
                or not all(isinstance(x, str) and x for x in labels)):
            raise ApiError(400, "BAD_LABELS", "labels 需为非空字符串数组")
        if len(set(labels)) != len(labels):
            raise ApiError(400, "DUP_LABEL_IN_ORDER", "同一出库单内桶签不得重复")
        content = canon({"outbound_id": outbound_id,
                         "labels": sorted(labels)})
        with self.lock:
            old = self.orders.conn.execute(
                "SELECT * FROM wh_outbound WHERE outbound_id=?", (outbound_id,)).fetchone()
            if old:
                if old["content"] == content:
                    return 200, self._outbound_view(old)
                detail = f"出库单号 {outbound_id!r} 已交付且桶批不同，拒绝换批重用"
                self._wh_log_reject("outbound", outbound_id,
                                    "OUTBOUND_ID_REUSED", detail)
                raise ApiError(409, "OUTBOUND_ID_REUSED", detail)
            label_rows = {r["label_id"]: r for r in self.orders.conn.execute(
                "SELECT * FROM wh_labels")}
            lines = []
            for lid in labels:
                row = label_rows.get(lid)
                if row is None:
                    raise ApiError(404, "UNKNOWN_LABEL", f"桶签 {lid!r} 未登记")
                if row["status"] != LABEL_ACTIVE:
                    reason = ("BUCKET_ALREADY_DELIVERED"
                              if row["status"] == LABEL_DELIVERED else "LABEL_NOT_IN_STOCK")
                    detail = (f"桶签 {lid!r} 当前状态 {row['status']}，"
                              + ("已在之前的出库单交付，同一桶不得重复交付"
                                 if reason == "BUCKET_ALREADY_DELIVERED"
                                 else "已作为旧签退出在库使用"))
                    self._wh_log_reject("outbound", outbound_id, reason, detail)
                    raise ApiError(409, reason, detail)
                lines.append({"label": lid, "unit_qty": row["unit_qty"]})
            # 放行判定：遍历当前全部记录下的所有可行对应
            model = model_from_db(self.orders.conn)
            ok, bad = outbound_release_check(model, labels)
            if not ok:
                detail = (f"出库单 {outbound_id} 中桶 {bad['label']} 在某种符合当前记录的"
                          f"对应方式下来源为 {bad['source_order']!r}，质检结论为 "
                          f"{bad['conclusion']}（须全部为 PASSED 才能放行）")
                self._wh_log_reject("outbound", outbound_id,
                                    "QC_NOT_RELEASED", detail)
                raise ApiError(422, "QC_NOT_RELEASED", detail +
                               "；请先完成质检放行或补记线索消除不确定性")
            ts = now_iso()
            total = sum(ln["unit_qty"] for ln in lines)
            with self.orders.conn:
                self.orders.conn.execute(
                    "INSERT INTO wh_outbound(outbound_id,content,labels,lines,"
                    "total_units,ts) VALUES(?,?,?,?,?,?)",
                    (outbound_id, content,
                     json.dumps(labels, ensure_ascii=False),
                     json.dumps(lines, ensure_ascii=False), total, ts))
                for lid in labels:
                    self.orders.conn.execute(
                        "UPDATE wh_labels SET status=? WHERE label_id=?",
                        (LABEL_DELIVERED, lid))
            row = self.orders.conn.execute(
                "SELECT * FROM wh_outbound WHERE outbound_id=?", (outbound_id,)).fetchone()
            view = self._outbound_view(row)
            view["release_check"] = {"passed": True,
                                     "evaluated_under": "all_consistent_correspondences"}
            return 201, view

    def _outbound_view(self, row):
        return {"outbound_id": row["outbound_id"],
                "labels": json.loads(row["labels"]),
                "lines": json.loads(row["lines"]),
                "total_units": row["total_units"], "status": "SHIPPED",
                "ts": row["ts"]}

    def wh_list_outbound(self):
        with self.lock:
            return {"outbound": [self._outbound_view(r) for r in self.orders.conn.execute(
                "SELECT * FROM wh_outbound ORDER BY rowid")]}

    def wh_get_outbound(self, outbound_id):
        with self.lock:
            row = self.orders.conn.execute(
                "SELECT * FROM wh_outbound WHERE outbound_id=?", (outbound_id,)).fetchone()
            if row is None:
                raise ApiError(404, "NO_SUCH_OUTBOUND", f"无出库单 {outbound_id!r}")
            return self._outbound_view(row)

    def wh_recall(self, outbound_id):
        """按一张已出库单计算当前记录下可能受隔离影响的桶签与受影响量上下界。"""
        with self.lock:
            row = self.orders.conn.execute(
                "SELECT * FROM wh_outbound WHERE outbound_id=?", (outbound_id,)).fetchone()
            if row is None:
                raise ApiError(404, "NO_SUCH_OUTBOUND", f"无出库单 {outbound_id!r}")
            lines = json.loads(row["lines"])   # 出库时锁定的签与数量，不随后续记录改变
            model = model_from_db(self.orders.conn)
            feasible, bad_comp = model_feasible(model)
            if not feasible:  # 不变量：每次登记都保证过可满足性
                raise ApiError(500, "MODEL_INCONSISTENT",
                               f"历史记录出现不可满足分量 {bad_comp}")
            analysis = recall_analysis(model, lines)
            qc_map = {r["source_order"]: r["conclusion"] for r in self.orders.conn.execute(
                "SELECT source_order,conclusion FROM wh_qc")}
            return {**self._outbound_view(row),
                    "qc_conclusions": qc_map,
                    "recall": analysis,
                    "note": "min/max 均由至少一种同时满足全部记录的实物对应方式取得；"
                            "后补线索或复验只改变本分析，不改变出库锁定的交付事实"}

    def wh_recall_all(self):
        with self.lock:
            ids = [r["outbound_id"] for r in self.orders.conn.execute(
                "SELECT outbound_id FROM wh_outbound ORDER BY rowid")]
            return {"recalls": [self.wh_recall(oid) for oid in ids]}

    def wh_list_rejections(self):
        with self.lock:
            return {"rejections": [dict(r) for r in self.orders.conn.execute(
                "SELECT * FROM wh_rejections ORDER BY id")]}

    def wh_state(self):
        with self.lock:
            return {
                "labels": [dict(r) for r in self.orders.conn.execute(
                    "SELECT label_id,kind,unit_qty,source_order,status,birth_event,ts"
                    " FROM wh_labels ORDER BY rowid")],
                "qc": {r["source_order"]: r["conclusion"] for r in self.orders.conn.execute(
                    "SELECT source_order,conclusion FROM wh_qc")},
                "relabels": [self._relabel_view(r) for r in self.orders.conn.execute(
                    "SELECT * FROM wh_relabels ORDER BY rowid")],
                "clues": [self._clue_view(r) for r in self.orders.conn.execute(
                    "SELECT * FROM wh_clues ORDER BY rowid")],
                "outbound": [self._outbound_view(r) for r in self.orders.conn.execute(
                    "SELECT * FROM wh_outbound ORDER BY rowid")],
            }


# ---------------------------------------------------------------- 桶签对应关系求解
#
# 实物对应模型：
#   每张装桶原签 ORIG 固定指向一只物理桶，带来源入罐单与单位量；
#   每次补签事件 E 给出旧签集合 O_E（当时在库、各自贴在一只桶上）与等量新签 N_E，
#   真实对应是一个双射 m_E: N_E -> O_E（新签 n 贴到原贴 m_E(n) 的桶上），
#   且 m_E(n) 必须落在候选集合内；PAIR 线索追加“确定相符(强制边)/确定不符(禁边)”，
#   GROUP_COUNT 线索约束“选定新签集合中，恰有 k 只桶的根源是某张原入罐单”。
#   旧签被后续补签消费后退出在库；新签可成为后续事件的旧签，故事件按登记先后构成
#   以补签事件为节点的血缘 DAG。各连通分量独立求解，全局可行 = 各分量均存在完整对应。
#
# 单位量是桶的固定属性：同一补签组规格装量相同，登记时校验旧签单位量一致，
#   新签继承该组单位量；因此召回的“单位量”权重是每个签上的已知整数，
#   不确定性只来自来源单（及其质检结论）。

QC_PENDING = "PENDING"
QC_PASSED = "PASSED"
QC_QUARANTINED = "QUARANTINED"
QC_VALUES = (QC_PENDING, QC_PASSED, QC_QUARANTINED)

LABEL_ACTIVE = "ACTIVE"
LABEL_RETIRED = "RETIRED"
LABEL_DELIVERED = "DELIVERED"


class WhModel:
    """求解用的纯数据模型（可由数据库构建，也可叠加一次拟登记的事件/线索）。"""

    def __init__(self):
        self.labels = {}   # label_id -> {"kind": "ORIG"/"REPL", "qty": int,
                           #            "source": str|None, "birth": event_id|None}
        self.events = []   # 按登记顺序：{"event_id","old":[...],"new":[...],"candidates":{n:[o]}}
        self.clues = []    # {"clue_id","clue_type":"PAIR"/"GROUP_COUNT","event_id","payload"}
        self.qc = {}       # source_order -> conclusion（缺省视为 PENDING）

    def qc_of(self, source_order):
        return self.qc.get(source_order, QC_PENDING)


def model_from_db(conn, extra_event=None, extra_clue=None, extra_labels=None):
    """从 orders.db 中的仓库台账构建模型；extra_* 用于登记前的可行性预判（不落库）。"""
    m = WhModel()
    for r in conn.execute("SELECT label_id,kind,unit_qty,source_order,birth_event"
                          " FROM wh_labels"):
        m.labels[r["label_id"]] = {"kind": r["kind"], "qty": r["unit_qty"],
                                   "source": r["source_order"], "birth": r["birth_event"]}
    for r in conn.execute("SELECT event_id,old_labels,new_labels,candidates"
                          " FROM wh_relabels ORDER BY rowid"):
        m.events.append({"event_id": r["event_id"],
                        "old": json.loads(r["old_labels"]),
                        "new": json.loads(r["new_labels"]),
                        "candidates": json.loads(r["candidates"])})
    for r in conn.execute("SELECT clue_id,clue_type,event_id,payload FROM wh_clues"
                          " ORDER BY rowid"):
        m.clues.append({"clue_id": r["clue_id"], "clue_type": r["clue_type"],
                        "event_id": r["event_id"], "payload": json.loads(r["payload"])})
    for r in conn.execute("SELECT source_order,conclusion FROM wh_qc"):
        m.qc[r["source_order"]] = r["conclusion"]
    if extra_labels:
        for lid, info in extra_labels.items():
            m.labels[lid] = info
    if extra_event is not None:
        m.events.append(extra_event)
    if extra_clue is not None:
        m.clues.append(extra_clue)
    return m


def _event_constraints(model, event_id):
    """汇总某事件上的 PAIR / GROUP_COUNT 线索。"""
    pair_match = {}     # new_label -> forced old_label
    pair_mismatch = {}  # new_label -> set(old_label)
    counts = []         # [(selected_new_tuple, source_order, k)]
    for c in model.clues:
        if c["event_id"] != event_id:
            continue
        p = c["payload"]
        if c["clue_type"] == "PAIR":
            n, o, rel = p["new_label"], p["old_label"], p["relation"]
            if rel == "MATCH":
                pair_match[n] = o
            else:
                pair_mismatch.setdefault(n, set()).add(o)
        elif c["clue_type"] == "GROUP_COUNT":
            counts.append((tuple(p["selected_new_labels"]), p["source_order"],
                           p["count"]))
    return pair_match, pair_mismatch, counts


def enumerate_matchings(ev, pair_match, pair_mismatch, counts, src_of_old):
    """枚举一次补签事件的全部合法双射 m: 新签 -> 旧签。

    src_of_old: {旧签: 该旧签物理桶的根源入罐单}（由更早事件的赋值确定）。
    候选边、相符/不符线索、组来源计数线索全部作为硬约束。
    """
    news, old_set = ev["new"], set(ev["old"])
    domains = {}
    for n in news:
        dom, seen = [], set()
        for o in ev["candidates"].get(n, []):
            if o in old_set and o not in seen:
                dom.append(o)
                seen.add(o)
        if n in pair_match:
            forced = pair_match[n]
            dom = [o for o in dom if o == forced]
            if not dom and forced in old_set:
                dom = [forced]   # 相符线索可把候选之外的边强制为唯一边（仍需双射可行）
        dom = [o for o in dom if o not in pair_mismatch.get(n, ())]
        domains[n] = dom
    order = sorted(news, key=lambda n: (len(domains[n]), news.index(n)))
    m, used = {}, set()

    def bt(i):
        if i == len(order):
            for sel, src, k in counts:
                cnt = sum(1 for n in sel if src_of_old.get(m[n]) == src)
                if cnt != k:
                    return
            yield dict(m)
            return
        n = order[i]
        for o in domains[n]:
            if o in used:
                continue
            m[n] = o
            used.add(o)
            yield from bt(i + 1)
            used.discard(o)
            del m[n]

    yield from bt(0)


def lineage_components(model):
    """把通过“旧签由更早事件产生”相连的补签事件并入同一连通分量。

    返回事件 id 列表的列表（每个分量内按登记先后排序）。
    """
    parent = {e["event_id"]: e["event_id"] for e in model.events}

    def find(x):
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def union(a, b):
        ra, rb = find(a), find(b)
        if ra != rb:
            parent[rb] = ra

    for e in model.events:
        for o in e["old"]:
            info = model.labels.get(o)
            if info and info["kind"] == "REPL" and info.get("birth") in parent:
                union(e["event_id"], info["birth"])
    groups = {}
    for e in model.events:
        groups.setdefault(find(e["event_id"]), []).append(e["event_id"])
    order_index = {e["event_id"]: i for i, e in enumerate(model.events)}
    return [sorted(ids, key=lambda x: order_index[x]) for ids in groups.values()]


def enumerate_component_worlds(model, comp_ids):
    """枚举一个连通分量内全部同时满足记录的实物对应（完整赋值）。

    每个世界 yield:
      {"matchings": {event_id: {新签: 旧签}}, "src": {label_id: 根源入罐单}}
    src 覆盖所有 ORIG 签与本分量产生的 REPL 签。
    """
    ev_by_id = {e["event_id"]: e for e in model.events}
    constraints = {eid: _event_constraints(model, eid) for eid in comp_ids}
    src = {lid: info["source"] for lid, info in model.labels.items()
           if info["kind"] == "ORIG"}
    matchings_all = {}

    def dfs(i):
        if i == len(comp_ids):
            yield {"matchings": {k: dict(v) for k, v in matchings_all.items()},
                   "src": dict(src)}
            return
        eid = comp_ids[i]
        ev = ev_by_id[eid]
        pair_match, pair_mismatch, counts = constraints[eid]
        old_src = {o: src.get(o) for o in ev["old"]}
        for m in enumerate_matchings(ev, pair_match, pair_mismatch, counts, old_src):
            matchings_all[eid] = m
            added = {}
            for n, o in m.items():
                s = src.get(o)
                added[n] = s
                src[n] = s
            yield from dfs(i + 1)
            for n in added:
                del src[n]
            del matchings_all[eid]

    yield from dfs(0)


def model_feasible(model):
    """全部历史是否存在至少一种同时满足所有记录的实物对应。返回 (ok, bad_component)。"""
    for comp in lineage_components(model):
        if not any(enumerate_component_worlds(model, comp)):
            return False, comp
    return True, None


def _label_component(model, label_id):
    """返回签所属的事件分量 id 列表；ORIG 签返回 None（来源固定）。"""
    info = model.labels.get(label_id)
    if info is None or info["kind"] == "ORIG":
        return None
    birth = info.get("birth")
    for comp in lineage_components(model):
        if birth in comp:
            return comp
    return [birth] if birth else None


def outbound_release_check(model, labels):
    """出库放行判定：在所有可行对应方式中，每个拟出库桶的来源都必须已通过质检。

    返回 (ok, bad)；bad 为首个找到的反例世界描述（用于拒绝详情）。
    """
    comps = {}
    fixed = []
    for lid in labels:
        comp = _label_component(model, lid)
        if comp is None:
            fixed.append(lid)
        else:
            comps.setdefault(tuple(comp), []).append(lid)
    for lid in fixed:
        s = model.labels[lid]["source"]
        if model.qc_of(s) != QC_PASSED:
            return False, {"label": lid, "source_order": s,
                           "conclusion": model.qc_of(s), "world": None}
    for comp_tuple, targets in comps.items():
        for w in enumerate_component_worlds(model, list(comp_tuple)):
            for lid in targets:
                s = w["src"].get(lid)
                if model.qc_of(s) != QC_PASSED:
                    return False, {"label": lid, "source_order": s,
                                    "conclusion": model.qc_of(s),
                                    "world": _world_brief(w, labels)}
    return True, None


def _world_brief(w, target_labels):
    """把一个完整对应方式压缩成可展示/可核对的证据。"""
    return {
        "label_sources": {l: w["src"].get(l) for l in target_labels},
        "matchings": w["matchings"],
    }


def recall_analysis(model, lines):
    """按一张已出库单的锁定签与数量，计算当前记录下的召回分析。

    lines: [{"label": lid, "unit_qty": q}]（出库时锁定）。
    返回可能受隔离影响的签集合、受影响单位量 min/max 及各自的可达世界见证。
    """
    qc = model.qc_of
    per_label = []
    affected_labels = []
    min_total = max_total = 0
    min_witness = {"label_sources": {}, "matchings": {}}
    max_witness = {"label_sources": {}, "matchings": {}}

    # 按分量归组目标签；ORIG 签来源固定，直接计入。
    comp_targets = {}
    fixed_lines = []
    for line in lines:
        lid, q = line["label"], line["unit_qty"]
        comp = _label_component(model, lid)
        if comp is None:
            fixed_lines.append(line)
        else:
            comp_targets.setdefault(tuple(comp), []).append(line)

    for line in fixed_lines:
        lid, q = line["label"], line["unit_qty"]
        s = model.labels[lid]["source"]
        concl = qc(s)
        may = concl == QC_QUARANTINED
        per_label.append({"label": lid, "unit_qty": q,
                          "possible_sources": [{"source_order": s, "conclusion": concl}],
                          "may_be_affected": may})
        # 极值见证需要能重算整单受影响量，故锁定签的来源一律写入见证
        min_witness["label_sources"][lid] = s
        max_witness["label_sources"][lid] = s
        if may:
            affected_labels.append(lid)
            min_total += q
            max_total += q

    for comp_tuple, clines in comp_targets.items():
        targets = [ln["label"] for ln in clines]
        qty = {ln["label"]: ln["unit_qty"] for ln in clines}
        possible = {lid: {} for lid in targets}   # lid -> source -> conclusion
        best_min = None
        best_max = None
        wmin = wmax = None
        for w in enumerate_component_worlds(model, list(comp_tuple)):
            fc = 0
            for lid in targets:
                s = w["src"].get(lid)
                possible[lid][s] = qc(s)
                if qc(s) == QC_QUARANTINED:
                    fc += qty[lid]
            if best_min is None or fc < best_min:
                best_min, wmin = fc, w
            if best_max is None or fc > best_max:
                best_max, wmax = fc, w
        min_total += best_min
        max_total += best_max
        for lid in targets:
            may = any(c == QC_QUARANTINED for c in possible[lid].values())
            if may:
                affected_labels.append(lid)
            per_label.append({
                "label": lid, "unit_qty": qty[lid],
                "possible_sources": [{"source_order": s, "conclusion": c}
                                     for s, c in sorted(possible[lid].items())],
                "may_be_affected": may})
        # 合并极值见证（同一分量内取得极值的世界；跨分量独立，可自由组合）
        for lid in targets:
            min_witness["label_sources"][lid] = wmin["src"].get(lid)
            max_witness["label_sources"][lid] = wmax["src"].get(lid)
        min_witness["matchings"].update(wmin["matchings"])
        max_witness["matchings"].update(wmax["matchings"])

    # 保持出库提交顺序输出
    order = [ln["label"] for ln in lines]
    per_label.sort(key=lambda d: order.index(d["label"]))
    affected_labels.sort(key=lambda l: order.index(l))
    return {
        "affected_labels": affected_labels,
        "affected_units_min": min_total,
        "affected_units_max": max_total,
        "min_witness": min_witness,
        "max_witness": max_witness,
        "per_label": per_label,
    }


# ---------------------------------------------------------------- HTTP 层

HELP = {
    "service": "印染试验间 · 色浆管路调度",
    "endpoints": [
        "POST /register/nodes|segments|batches|tanks   初始登记（两端同步写入）",
        "POST /reset                                   清空两端台账（演示用）",
        "GET  /state?side=verified|actual              查看开单端/现场端当前状态",
        "POST /orders                                  开单（同单号同内容=取回原单及进度）",
        "GET  /orders  /orders/{id}                    查每张单的办理和实送结果",
        "POST /orders/{id}/reconcile                   核清该单（按实送量落账，幂等）",
        "POST /reconcile-all                           查回全部未决结果并落账",
        "GET  /rejections                              新单被拒的原因",
        "POST /field/instructions/{id}/execute {units} 现场执行（0..max，首达为准）",
        "POST /field/instructions/{id}/cancel          未执行时取消（相当于 0）",
        "GET  /field/instructions[/{id}]               现场指令及已确定结果",
        "GET  /audit/tanks                             各正品罐实收的批号与数量",
        "GET  /audit/receipts                          现场入罐流水",
        "POST /warehouse/bottlings {label_id,unit_qty,source_order}"
        "                     装桶登记（未用签+正整数量+已核清罐入罐单，累计不超实送量）",
        "POST /warehouse/qc {source_order,conclusion,note?}"
        "                     按来源单登记质检 PENDING/PASSED/QUARANTINED（默认待检，可复验）",
        "GET  /warehouse/qc[/{source_order}]           质检结论与复验历史",
        "POST /warehouse/relabels {event_id?,old_labels,new_labels,candidates}"
        "                     补签：在库旧签↔等量全新签↔每张新签的候选旧签（须仍存在可行对应）",
        "POST /warehouse/clues {clue_type:PAIR|GROUP_COUNT,...}"
        "                     补记签对相符/不符，或选定新签中来自某来源单的恰有桶数",
        "GET  /warehouse/labels|relabels|clues|sources|state   仓库台账与来源单占用",
        "POST /warehouse/outbound {outbound_id,labels} 整单出库（全部可行对应中来源均须通过质检）",
        "GET  /warehouse/outbound[/{id}]               出库单（锁定签与数量；同单号同批取回原结果）",
        "GET  /warehouse/recall[/{outbound_id}]        召回：可能受隔离影响的签 + 受影响量 min/max（含见证）",
        "GET  /warehouse/rejections                     仓库环节被拒原因",
        "----- 一班试样作业排程 -----",
        "POST /sched/shift {horizon?}                   开班（默认 180 分钟，最长 180）",
        "POST /sched/tick {now}                        推进班次业务时钟（只进不退）",
        "POST /sched/mixers {id,color}|{mixers:[...]}  登记/更新搅拌机初始颜色",
        "POST /sched/washes {from_color,to_color,minutes}  登记有向清洗时长",
        "POST /sched/samples {sample_id,batch_id,mix_times,test_minutes,max_gap,latest_finish}",
        "                     登记试样单（颜色取自已登记供料批号，一班最多 6 张）",
        "POST /sched/downtimes {id,resource,start_min,end_min}  登记/更新停用区间（左闭右开）",
        "DELETE /sched/downtimes/{id}                  删除停用区间（变更即令现行作业表失效）",
        "POST /sched/publish {now}                     按当前时刻发布一版作业表（含排不进清单）",
        "POST /sched/operations/{id}/start {now}       开工（引用有效作业表，按所排时刻/设备/前序校验）",
        "POST /sched/operations/{id}/complete {now}    完工（偏离安排即失效；检测超期标明 overdue）",
        "GET  /sched/state|versions[/{v}]|operations[/{id}]  排程台账与作业表",
        "----- 小批色浆称量与补配（前缀 /batchweigh）-----",
        "POST /batchweigh/batches {batch_id,initial_g,request_id?}",
        "                     批料登记一次初始配料库存（整克）",
        "POST /batchweigh/batches/{id}/assays {usable,content_a_mg_per_g,content_b_mg_per_g,note?,request_id?}",
        "                     登记/复验化验；复验不可用即永久隔离（含量整数毫克/克）",
        "GET  /batchweigh/batches[/{id}] 批料库存、化验状态与历史、公共可领量",
        "POST /batchweigh/orders {order_id,target_g(1..200),conc_a_lo/hi,conc_b_lo/hi,allowed_batches(1..8),request_id?}",
        "                     开配料工单；同单号同内容取回原单，改内容 409",
        "POST /batchweigh/orders/{id}/weigh {batch_id,grams,request_id?}    公共库存→工位",
        "POST /batchweigh/orders/{id}/returns {batch_id,grams,request_id?}  工位余料→公共库存",
        "POST /batchweigh/orders/{id}/charges {batch_id,grams,request_id?}  工位→调配杯（记当时化验快照）",
        "GET  /batchweigh/orders[/{id}]  实投明细、工位余料、杯中实况与办理状态",
        "GET  /batchweigh/orders/{id}/replenish  补配方案（补称总克数最少；受阻/无方案显式标注，只读）",
        "POST /batchweigh/orders/{id}/complete {request_id?}  凭实投记录验收完工（冻结配料凭据）",
        "GET  /batchweigh/events[?order_id=...] 称量/退料/投料/完工全流水",
    ],
}


def dispatch(app, method, parts, body, query):
    if method == "GET" and parts == []:
        return 200, HELP
    if method == "POST" and parts == ["reset"]:
        return 200, app.reset()
    if method == "POST" and len(parts) == 2 and parts[0] == "register":
        kind = parts[1]
        if kind == "nodes":
            return 201, app.register_node(body)
        if kind == "segments":
            return 201, app.register_segment(body)
        if kind == "batches":
            return 201, app.register_batch(body)
        if kind == "tanks":
            return 201, app.register_tank(body)
    if method == "GET" and parts == ["state"]:
        return 200, app.state((query.get("side") or ["verified"])[0])
    if method == "POST" and parts == ["orders"]:
        return app.create_order(body)
    if method == "GET" and parts == ["orders"]:
        return 200, {"orders": app.list_orders()}
    if method == "GET" and len(parts) == 2 and parts[0] == "orders":
        return 200, app.get_order(parts[1])
    if method == "POST" and len(parts) == 3 and parts[0] == "orders" and parts[2] == "reconcile":
        return app.reconcile(parts[1])
    if method == "POST" and parts == ["reconcile-all"]:
        return app.reconcile_all()
    if method == "GET" and parts == ["rejections"]:
        return 200, {"rejections": app.list_rejections()}
    if method == "GET" and parts == ["field", "instructions"]:
        return 200, {"instructions": app.list_instructions()}
    if method == "GET" and len(parts) == 3 and parts[:2] == ["field", "instructions"]:
        return 200, app.get_instruction(parts[2])
    if (method == "POST" and len(parts) == 4
            and parts[:2] == ["field", "instructions"] and parts[3] == "execute"):
        return app.field_execute(parts[2], body)
    if (method == "POST" and len(parts) == 4
            and parts[:2] == ["field", "instructions"] and parts[3] == "cancel"):
        return app.field_cancel(parts[2])
    if method == "GET" and parts == ["audit", "tanks"]:
        return 200, {"tanks": app.audit_tanks()}
    if method == "GET" and parts == ["audit", "receipts"]:
        return 200, {"receipts": app.list_receipts()}
    # ---------------- 装桶后质检放行 / 补签对应 / 出库 / 召回 ----------------
    if method == "POST" and parts == ["warehouse", "bottlings"]:
        return app.wh_bottle(body)
    if method == "POST" and parts == ["warehouse", "qc"]:
        return app.wh_set_qc(body)
    if method == "POST" and len(parts) == 3 and parts[:2] == ["warehouse", "qc"]:
        body = dict(body or {})
        body["source_order"] = parts[2]
        return app.wh_set_qc(body)
    if method == "GET" and parts == ["warehouse", "qc"]:
        return 200, app.wh_list_qc()
    if method == "GET" and len(parts) == 3 and parts[:2] == ["warehouse", "qc"]:
        return 200, app.wh_get_qc(parts[2])
    if method == "POST" and parts == ["warehouse", "relabels"]:
        return app.wh_relabel(body)
    if method == "GET" and parts == ["warehouse", "relabels"]:
        return 200, app.wh_list_relabels()
    if method == "POST" and parts == ["warehouse", "clues"]:
        return app.wh_add_clue(body)
    if method == "GET" and parts == ["warehouse", "clues"]:
        return 200, app.wh_list_clues()
    if method == "GET" and parts == ["warehouse", "labels"]:
        return 200, app.wh_list_labels()
    if method == "GET" and parts == ["warehouse", "sources"]:
        return 200, app.wh_sources()
    if method == "GET" and parts == ["warehouse", "state"]:
        return 200, app.wh_state()
    if method == "POST" and parts == ["warehouse", "outbound"]:
        return app.wh_outbound(body)
    if method == "GET" and parts == ["warehouse", "outbound"]:
        return 200, app.wh_list_outbound()
    if method == "GET" and len(parts) == 3 and parts[:2] == ["warehouse", "outbound"]:
        return 200, app.wh_get_outbound(parts[2])
    if method == "GET" and parts == ["warehouse", "recall"]:
        return 200, app.wh_recall_all()
    if method == "GET" and parts == ["warehouse", "recalls"]:
        return 200, app.wh_recall_all()
    if method == "GET" and len(parts) == 3 and parts[:2] == ["warehouse", "recall"]:
        return 200, app.wh_recall(parts[2])
    if method == "GET" and len(parts) == 3 and parts[:2] == ["warehouse", "recalls"]:
        return 200, app.wh_recall(parts[2])
    if method == "GET" and parts == ["warehouse", "rejections"]:
        return 200, app.wh_list_rejections()
    # ---------------- 一班试样作业排程 ----------------
    if method == "POST" and parts == ["sched", "shift"]:
        return 201, app.sched.open_shift(body)
    if method == "POST" and parts == ["sched", "tick"]:
        return 200, app.sched.tick(body)
    if method == "POST" and parts == ["sched", "mixers"]:
        return 201, app.sched.register_mixer(body)
    if method == "POST" and parts == ["sched", "washes"]:
        return 201, app.sched.register_wash(body)
    if method == "POST" and parts == ["sched", "samples"]:
        return 201, app.sched.register_sample(body)
    if method == "POST" and parts == ["sched", "downtimes"]:
        return 201, app.sched.upsert_downtime(body)
    if method == "DELETE" and len(parts) == 3 and parts[:2] == ["sched", "downtimes"]:
        return 200, app.sched.delete_downtime(parts[2])
    if method == "POST" and parts == ["sched", "publish"]:
        return app.sched.publish(body)
    if method == "POST" and len(parts) == 4 and parts[:2] == ["sched", "operations"] \
            and parts[3] == "start":
        return 200, app.sched.start_operation(parts[2], body)
    if method == "POST" and len(parts) == 4 and parts[:2] == ["sched", "operations"] \
            and parts[3] == "complete":
        return 200, app.sched.complete_operation(parts[2], body)
    if method == "GET" and parts == ["sched", "state"]:
        return 200, app.sched.state()
    if method == "GET" and parts == ["sched", "versions"]:
        return 200, {"versions": app.sched.list_versions()}
    if method == "GET" and len(parts) == 3 and parts[:2] == ["sched", "versions"]:
        return 200, app.sched.get_version(parts[2])
    if method == "GET" and parts == ["sched", "operations"]:
        return 200, {"operations": app.sched.list_operations()}
    if method == "GET" and len(parts) == 3 and parts[:2] == ["sched", "operations"]:
        return 200, app.sched.get_operation(parts[2])
    # ---------------- 小批色浆称量与补配 ----------------
    if method == "POST" and parts == ["batchweigh", "batches"]:
        return app.bw.register_batch(body)
    if method == "GET" and parts == ["batchweigh", "batches"]:
        return 200, app.bw.list_batches()
    if method == "GET" and len(parts) == 3 and parts[:2] == ["batchweigh", "batches"]:
        return 200, app.bw.get_batch(parts[2])
    if (method == "POST" and len(parts) == 4
            and parts[:2] == ["batchweigh", "batches"] and parts[3] == "assays"):
        return app.bw.record_assay(parts[2], body)
    if method == "POST" and parts == ["batchweigh", "orders"]:
        return app.bw.create_order(body)
    if method == "GET" and parts == ["batchweigh", "orders"]:
        return 200, app.bw.list_orders()
    if method == "GET" and len(parts) == 3 and parts[:2] == ["batchweigh", "orders"]:
        return 200, app.bw.get_order(parts[2])
    if method == "GET" and len(parts) == 4 \
            and parts[:2] == ["batchweigh", "orders"] and parts[3] == "replenish":
        return 200, app.bw.replenish(parts[2])
    if method == "POST" and len(parts) == 4 \
            and parts[:2] == ["batchweigh", "orders"] and parts[3] == "weigh":
        return app.bw.weigh(parts[2], body)
    if method == "POST" and len(parts) == 4 \
            and parts[:2] == ["batchweigh", "orders"] and parts[3] == "returns":
        return app.bw.return_material(parts[2], body)
    if method == "POST" and len(parts) == 4 \
            and parts[:2] == ["batchweigh", "orders"] and parts[3] == "charges":
        return app.bw.charge(parts[2], body)
    if method == "POST" and len(parts) == 4 \
            and parts[:2] == ["batchweigh", "orders"] and parts[3] == "complete":
        return app.bw.complete(parts[2], body)
    if method == "GET" and parts == ["batchweigh", "events"]:
        return 200, app.bw.list_events((query.get("order_id") or [None])[0])
    raise ApiError(404, "NOT_FOUND", "无此入口")


def make_handler(app):
    class Handler(BaseHTTPRequestHandler):
        server_version = "DyeLine/1.0"

        def log_message(self, *args):   # 保持安静
            pass

        def _send(self, code, obj):
            data = json.dumps(obj, ensure_ascii=False, indent=2).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def _read(self):
            n = int(self.headers.get("Content-Length") or 0)
            if not n:
                return {}
            try:
                return json.loads(self.rfile.read(n).decode("utf-8"))
            except json.JSONDecodeError:
                raise ApiError(400, "BAD_JSON", "请求体不是合法 JSON")

        def do_GET(self):
            self._go("GET")

        def do_POST(self):
            self._go("POST")

        def do_DELETE(self):
            self._go("DELETE")

        def _go(self, method):
            try:
                u = urlparse(self.path)
                parts = [p for p in u.path.split("/") if p]
                body = self._read() if method in ("POST", "DELETE") else None
                code, obj = dispatch(app, method, parts, body, parse_qs(u.query))
            except ApiError as e:
                code, obj = e.code, {"error": e.reason, "detail": e.detail}
            except SchedError as e:
                code, obj = e.code, {"error": e.reason, "detail": e.detail}
            except BwError as e:
                code, obj = e.code, {"error": e.reason, "detail": e.detail}
            except BwReplayHit as e:
                code, obj = e.status, e.response
            except Exception as e:  # noqa: BLE001
                code, obj = 500, {"error": "INTERNAL", "detail": repr(e)}
            self._send(code, obj)

    return Handler


def main():
    ap = argparse.ArgumentParser(description="印染试验间 · 色浆管路调度后端")
    ap.add_argument("--port", type=int, default=8070)
    ap.add_argument("--data-dir", default="data")
    args = ap.parse_args()
    app = App(args.data_dir)
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(app))
    print(f"listening on http://127.0.0.1:{args.port}  data-dir={os.path.abspath(args.data_dir)}")
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
