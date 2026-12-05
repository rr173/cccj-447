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

ORDER_TABLES = ("nodes", "segments", "batches", "tanks", "orders", "rejections")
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

    # ---------------- 注册（两端写入相同的初始台账） ----------------

    def reset(self):
        with self.lock:
            for store, tables in ((self.orders, ORDER_TABLES), (self.field, FIELD_TABLES)):
                with store.conn:
                    for t in tables:
                        store.conn.execute(f"DELETE FROM {t}")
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

        def _go(self, method):
            try:
                u = urlparse(self.path)
                parts = [p for p in u.path.split("/") if p]
                body = self._read() if method == "POST" else None
                code, obj = dispatch(app, method, parts, body, parse_qs(u.query))
            except ApiError as e:
                code, obj = e.code, {"error": e.reason, "detail": e.detail}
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
