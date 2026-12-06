#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
印染试验间 · 小批色浆称量与补配
==============================

纯标准库实现，复用主后端 orders.db 的 sqlite 连接（表名统一 ``bw_`` 前缀），
自带一把可重入锁串行化全部读写，因此并发领料/退料/投料/复验/完工不会超领、
重复入账或按旧化验放行新操作；事务提交即持久，重启后可接着办。

物料模型
--------
- **批料（公共库存）**：沿用供料批号登记，每批登记一次初始配料库存（整克）。
  化验给出该批是否可用（USABLE）与两项成分含量（整数毫克/克）；未出化验前
  不可领用。复验可更新可用批的含量；一旦复验为不可用（QUARANTINED）即永久
  隔离：禁止再称量、投料，工位余料仍可退库，但该批库存不可再领用。
- **配料工单**：目标重量 1..200 克、两项成品浓度各自的闭区间（毫克/克）、
  允许领用的批号（1..8 个）。
- **称量 WEIGH**：把料从公共库存移到该工单工位（整克）。公共库存按
  ``初始库存 − 全员工位占用 − 全员已投量`` 实时推算，别的工单先领走余量后
  本工单能称到的量随之下降。
- **退料 RETURN**：把工位余料退回公共库存（即使该批已隔离也允许退）。
- **投料 CHARGE**：把工位的料投进调配杯，无法取回。投料瞬间把当时的化验
  含量快照记入实投流水；只要批料当时可用且工位足量即按实记账，即使超重或
  已不存在达标的补配方案。
- **补配查询 REPLENISH（只读指导，不落账）**：按杯中实际重量/成分总量、
  本工单工位未投余量与当时可领用库存，求让总重正好达标且两项浓度都合格的
  整数投料方案，优先使“还须从库补称”的总克数最少，同样好任选。

幂等
----
每个写操作可带 ``request_id``：同号同内容（路径+请求体规范化比对）重放返回
原结果；同号改内容 → 409 ``BW_REQUEST_ID_REUSED``。成功操作的响应原样持久化。
"""
from __future__ import annotations

import json
import threading
from datetime import datetime, timezone

# ---------------------------------------------------------------- 常量

TARGET_MIN, TARGET_MAX = 1, 200
MAX_ALLOWED_BATCHES = 8

NONE, USABLE, QUARANTINED = "NONE", "USABLE", "QUARANTINED"
OPEN, COMPLETED = "OPEN", "COMPLETED"

(E_REGISTER_BATCH, E_ASSAY, E_ORDER, E_WEIGH,
 E_RETURN, E_CHARGE, E_COMPLETE) = (
    "REGISTER_BATCH", "ASSAY", "ORDER", "WEIGH",
    "RETURN", "CHARGE", "COMPLETE")


class BwError(Exception):
    def __init__(self, code, reason, detail=""):
        super().__init__(detail or reason)
        self.code, self.reason, self.detail = code, reason, detail


class BwReplayHit(Exception):
    """同 request_id 同内容重放：携带首次成功的响应。"""
    def __init__(self, status, response):
        super().__init__("replay")
        self.status, self.response = status, response


def is_int(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool)


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def canon(obj) -> str:
    return json.dumps(obj, ensure_ascii=False, sort_keys=True)


def trunc3(num, den):
    """不四舍五入的三位小数展示（合格判定从不使用浮点，始终用整数比较）。"""
    scaled = num * 1000 // den
    return f"{scaled // 1000}.{scaled % 1000:03d}"


# ---------------------------------------------------------------- 持久化结构

BW_SCHEMA = """
CREATE TABLE IF NOT EXISTS bw_batches(
    batch_id TEXT PRIMARY KEY,
    initial_g INTEGER NOT NULL,             -- 一次登记的初始配料库存（克）
    assay_status TEXT NOT NULL,             -- NONE | USABLE | QUARANTINED
    content_a INTEGER,                      -- 最近一次化验的成分甲（毫克/克）
    content_b INTEGER,                      -- 最近一次化验的成分乙（毫克/克）
    assay_ts TEXT,
    created_ts TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS bw_assays(
    assay_id INTEGER PRIMARY KEY AUTOINCREMENT,
    batch_id TEXT NOT NULL,
    usable INTEGER NOT NULL,                -- 1=可用 0=不可用
    content_a INTEGER NOT NULL,
    content_b INTEGER NOT NULL,
    note TEXT,
    ts TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS bw_orders(
    order_id TEXT PRIMARY KEY,
    content TEXT NOT NULL,                  -- 开单内容规范 JSON，重送比对用
    target_g INTEGER NOT NULL,
    conc_a_lo INTEGER NOT NULL, conc_a_hi INTEGER NOT NULL,
    conc_b_lo INTEGER NOT NULL, conc_b_hi INTEGER NOT NULL,
    allowed_batches TEXT NOT NULL,          -- JSON 数组
    status TEXT NOT NULL,                   -- OPEN | COMPLETED
    completion_evidence TEXT,               -- 完工时冻结的验收凭据 JSON
    created_ts TEXT NOT NULL,
    completed_ts TEXT);
CREATE TABLE IF NOT EXISTS bw_station(
    order_id TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    held_g INTEGER NOT NULL,                -- 该工单工位上该批号的未投余量
    PRIMARY KEY(order_id, batch_id));
CREATE TABLE IF NOT EXISTS bw_events(
    event_id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT,                          -- 批料级操作（登记/化验）为 NULL
    kind TEXT NOT NULL,
    batch_id TEXT,
    grams INTEGER,                          -- WEIGH/RETURN/CHARGE 的整克数
    snap_a INTEGER,                         -- CHARGE 投料当时的化验成分快照
    snap_b INTEGER,
    request_id TEXT,
    detail TEXT,                            -- 附加 JSON
    ts TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS bw_requests(
    request_id TEXT PRIMARY KEY,
    fingerprint TEXT NOT NULL,              -- 路径+去 request_id 请求体的规范串
    http_status INTEGER NOT NULL,
    response TEXT NOT NULL,
    ts TEXT NOT NULL);
"""

BW_TABLES = ("bw_requests", "bw_events", "bw_station",
             "bw_orders", "bw_assays", "bw_batches")


# ---------------------------------------------------------------- 补配求解

def solve_replenish(candidates, remaining_g, cup_a, cup_b, target_g,
                    a_lo, a_hi, b_lo, b_hi):
    """在候选批号上求整数投料方案。

    candidates: [{batch_id, held(工位现料), public(公共可领), ca, cb}, ...]
    每个批号 i 可投 x_i ∈ [0, held+public]，其中工位现料优先抵扣
    （from_station=min(x, held)，from_public=x-from_station）。
    约束：Σx = remaining_g；成品两项成分总量落在目标重量对应闭区间内。
    目标：补称总量 Σ from_public 最小；同样好任选。
    返回 (plan_entries, weigh_total) 或 None。
    """
    n = len(candidates)
    # 工位料多的批号排前面，便于尽快找到“补称少”的 incumbent
    order = sorted(range(n), key=lambda i: (-candidates[i]["held"],
                                            candidates[i]["batch_id"]))
    caps = [candidates[i]["held"] + candidates[i]["public"] for i in order]
    # 后缀：最多还能投多少克、每克成分含量的最小/最大值（松弛剪枝用）
    suffix_w = [0] * (n + 1)
    suffix_min_a = [0] * (n + 1)
    suffix_max_a = [0] * (n + 1)
    suffix_min_b = [0] * (n + 1)
    suffix_max_b = [0] * (n + 1)
    for k in range(n - 1, -1, -1):
        c = candidates[order[k]]
        suffix_w[k] = suffix_w[k + 1] + caps[k]
        suffix_min_a[k] = min(suffix_min_a[k + 1], c["ca"]) if suffix_w[k + 1] else c["ca"]
        suffix_max_a[k] = max(suffix_max_a[k + 1], c["ca"])
        suffix_min_b[k] = min(suffix_min_b[k + 1], c["cb"]) if suffix_w[k + 1] else c["cb"]
        suffix_max_b[k] = max(suffix_max_b[k + 1], c["cb"])

    A_lo, A_hi = target_g * a_lo, target_g * a_hi
    B_lo, B_hi = target_g * b_lo, target_g * b_hi

    best = {"cost": None, "xs": None}
    memo = {}          # (i,w,a,b) -> 到达该状态见过的最小补称成本
    xs = [0] * n

    def dfs(i, w, a, b, cost):
        if w > remaining_g:
            return
        if best["cost"] is not None and cost >= best["cost"]:
            return  # 不可能更优；相等时保留先找到的方案（同样好任选）
        key = (i, w, a, b)
        prev = memo.get(key)
        if prev is not None and prev <= cost:
            return  # 未来只取决于 (i,w,a,b) 与固定余量，贵的路径无价值
        memo[key] = cost
        remg = remaining_g - w
        if remg < 0 or remg > suffix_w[i]:
            return
        # 成分松弛：剩余 remg 克即使全取极值也无法落入闭区间 → 剪枝
        if remg:
            if not (a + remg * suffix_min_a[i] <= A_hi
                    and a + remg * suffix_max_a[i] >= A_lo):
                return
            if not (b + remg * suffix_min_b[i] <= B_hi
                    and b + remg * suffix_max_b[i] >= B_lo):
                return
        if i == n:
            if (w == remaining_g and A_lo <= a <= A_hi
                    and B_lo <= b <= B_hi):
                best["cost"] = cost
                best["xs"] = list(xs)
            return
        c = candidates[order[i]]
        for x in range(min(caps[i], remaining_g - w) + 1):
            xs[i] = x
            extra = max(0, x - c["held"])
            dfs(i + 1, w + x, a + x * c["ca"], b + x * c["cb"], cost + extra)
        xs[i] = 0

    dfs(0, 0, cup_a, cup_b, 0)
    if best["xs"] is None:
        return None
    entries, weigh_total = [], 0
    for k, idx in enumerate(order):
        x = best["xs"][k]
        if x <= 0:
            continue
        c = candidates[idx]
        from_station = min(x, c["held"])
        from_public = x - from_station
        weigh_total += from_public
        entries.append({
            "batch_id": c["batch_id"],
            "invest_g": x,
            "from_station_g": from_station,
            "from_public_g": from_public,
            "content_a_mg_per_g": c["ca"],
            "content_b_mg_per_g": c["cb"],
        })
    entries.sort(key=lambda e: e["batch_id"])
    return entries, weigh_total


# ---------------------------------------------------------------- 存储/服务

class BatchWeighStore:
    def __init__(self, conn):
        self.conn = conn
        self.lock = threading.RLock()
        with self.conn:
            self.conn.executescript(BW_SCHEMA)

    def reset(self):
        with self.lock, self.conn:
            for t in BW_TABLES:
                self.conn.execute(f"DELETE FROM {t}")

    # ---------------- 基础工具 ----------------

    def _run(self, body, route, fn):
        """request_id 幂等外壳：同号同内容重放原结果，同号改内容拒绝。"""
        body = body or {}
        rid = body.get("request_id")
        if rid is not None and not isinstance(rid, str):
            raise BwError(400, "BAD_REQUEST_ID", "request_id 须为字符串")
        fp = canon({"path": route, "body": {k: v for k, v in body.items()
                                            if k != "request_id"}})
        with self.lock:
            if rid:
                row = self.conn.execute(
                    "SELECT * FROM bw_requests WHERE request_id=?",
                    (rid,)).fetchone()
                if row is not None:
                    if row["fingerprint"] != fp:
                        raise BwError(409, "BW_REQUEST_ID_REUSED",
                                      f"请求号 {rid!r} 已用于别的内容")
                    raise BwReplayHit(row["http_status"],
                                      json.loads(row["response"]))
            status, resp = fn()
            if rid:
                with self.conn:
                    self.conn.execute(
                        "INSERT INTO bw_requests(request_id,fingerprint,"
                        "http_status,response,ts) VALUES(?,?,?,?,?)",
                        (rid, fp, status,
                         json.dumps(resp, ensure_ascii=False), now_iso()))
            return status, resp

    def _event(self, conn, order_id, kind, batch_id, grams, request_id,
               detail=None, snap_a=None, snap_b=None):
        cur = conn.execute(
            "INSERT INTO bw_events(order_id,kind,batch_id,grams,snap_a,snap_b,"
            "request_id,detail,ts) VALUES(?,?,?,?,?,?,?,?,?)",
            (order_id, kind, batch_id, grams, snap_a, snap_b, request_id,
             canon(detail) if detail is not None else None, now_iso()))
        return cur.lastrowid

    def _get_batch(self, batch_id):
        row = self.conn.execute(
            "SELECT * FROM bw_batches WHERE batch_id=?", (batch_id,)).fetchone()
        if row is None:
            raise BwError(404, "BW_BATCH_NOT_FOUND", f"批号 {batch_id!r} 未登记")
        return row

    def _get_order(self, order_id):
        row = self.conn.execute(
            "SELECT * FROM bw_orders WHERE order_id=?", (order_id,)).fetchone()
        if row is None:
            raise BwError(404, "BW_ORDER_NOT_FOUND", f"工单 {order_id!r} 不存在")
        return row

    def _open_order(self, order_id):
        row = self._get_order(order_id)
        if row["status"] != OPEN:
            raise BwError(409, "BW_ORDER_CLOSED",
                          f"工单 {order_id!r} 已完工，不能再称投")
        return row

    def _held(self, order_id, batch_id):
        row = self.conn.execute(
            "SELECT held_g FROM bw_station WHERE order_id=? AND batch_id=?",
            (order_id, batch_id)).fetchone()
        return row["held_g"] if row else 0

    def _public_stock(self, batch_id):
        """公共库存 = 初始库存 − 全员工位占用 − 全员已投（整克）。"""
        brow = self._get_batch(batch_id)
        held = self.conn.execute(
            "SELECT COALESCE(SUM(held_g),0) s FROM bw_station WHERE batch_id=?",
            (batch_id,)).fetchone()["s"]
        charged = self.conn.execute(
            "SELECT COALESCE(SUM(grams),0) s FROM bw_events "
            "WHERE kind=? AND batch_id=?", (E_CHARGE, batch_id)).fetchone()["s"]
        return brow["initial_g"] - held - charged

    def _cup_totals(self, order_id):
        rows = self.conn.execute(
            "SELECT grams,snap_a,snap_b FROM bw_events "
            "WHERE order_id=? AND kind=? ORDER BY event_id",
            (order_id, E_CHARGE)).fetchall()
        w = sum(r["grams"] for r in rows)
        a = sum(r["grams"] * r["snap_a"] for r in rows)
        b = sum(r["grams"] * r["snap_b"] for r in rows)
        return w, a, b

    def _blocked_batches(self, order_id):
        """已投批号当前是否仍全部可用；返回当前不可用的已投批号清单。"""
        rows = self.conn.execute(
            "SELECT DISTINCT batch_id FROM bw_events "
            "WHERE order_id=? AND kind=?", (order_id, E_CHARGE)).fetchall()
        blocked = []
        for r in rows:
            brow = self._get_batch(r["batch_id"])
            if brow["assay_status"] != USABLE:
                blocked.append({"batch_id": r["batch_id"],
                                "assay_status": brow["assay_status"]})
        return blocked

    def _batch_view(self, row):
        bid = row["batch_id"]
        held = self.conn.execute(
            "SELECT COALESCE(SUM(held_g),0) s FROM bw_station WHERE batch_id=?",
            (bid,)).fetchone()["s"]
        charged = self.conn.execute(
            "SELECT COALESCE(SUM(grams),0) s FROM bw_events "
            "WHERE kind=? AND batch_id=?", (E_CHARGE, bid)).fetchone()["s"]
        return {
            "batch_id": bid,
            "initial_g": row["initial_g"],
            "assay_status": row["assay_status"],
            "content_a_mg_per_g": row["content_a"],
            "content_b_mg_per_g": row["content_b"],
            "assay_ts": row["assay_ts"],
            "weighed_out_g": held + charged,          # 已离开公共库存的量
            "public_available_g": row["initial_g"] - held - charged,
        }

    # ---------------- 批料：登记初始库存与化验 ----------------

    def register_batch(self, body):
        def fn():
            bid = body.get("batch_id")
            initial = body.get("initial_g")
            if not isinstance(bid, str) or not bid:
                raise BwError(400, "BAD_BATCH_ID", "需要非空字符串 batch_id")
            if not is_int(initial) or initial <= 0:
                raise BwError(400, "BAD_INITIAL_G", "initial_g 须为正整数克")
            with self.conn:
                if self.conn.execute(
                        "SELECT 1 FROM bw_batches WHERE batch_id=?",
                        (bid,)).fetchone() is not None:
                    raise BwError(409, "BW_BATCH_EXISTS",
                                  f"批号 {bid!r} 已登记，初始库存只登记一次")
                self.conn.execute(
                    "INSERT INTO bw_batches(batch_id,initial_g,assay_status,"
                    "created_ts) VALUES(?,?,?,?)",
                    (bid, initial, NONE, now_iso()))
                self._event(self.conn, None, E_REGISTER_BATCH, bid, initial,
                            body.get("request_id"), {"initial_g": initial})
            return 201, self._batch_view(self._get_batch(bid))
        return self._run(body, "/batchweigh/batches", fn)

    def record_assay(self, batch_id, body):
        def fn():
            usable = body.get("usable")
            ca, cb = body.get("content_a_mg_per_g"), body.get("content_b_mg_per_g")
            if not isinstance(usable, bool):
                raise BwError(400, "BAD_ASSAY_USABLE", "usable 须为布尔值")
            if not is_int(ca) or ca < 0 or not is_int(cb) or cb < 0:
                raise BwError(400, "BAD_ASSAY_CONTENT",
                               "两项含量须为非负整数（毫克/克）")
            note = body.get("note")
            if note is not None and not isinstance(note, str):
                raise BwError(400, "BAD_ASSAY_NOTE", "note 须为字符串")
            with self.conn:
                row = self._get_batch(batch_id)
                if row["assay_status"] == QUARANTINED:
                    # 隔离不可撤销：这批库存不可再领用，化验登记也一并拒绝
                    raise BwError(409, "BW_BATCH_QUARANTINED",
                                  f"批号 {batch_id!r} 已复验为不可用，"
                                  "隔离状态不可撤销")
                status = USABLE if usable else QUARANTINED
                ts = now_iso()
                self.conn.execute(
                    "INSERT INTO bw_assays(batch_id,usable,content_a,content_b,"
                    "note,ts) VALUES(?,?,?,?,?,?)",
                    (batch_id, 1 if usable else 0, ca, cb, note, ts))
                self.conn.execute(
                    "UPDATE bw_batches SET assay_status=?,content_a=?,content_b=?,"
                    "assay_ts=? WHERE batch_id=?",
                    (status, ca, cb, ts, batch_id))
                self._event(self.conn, None, E_ASSAY, batch_id, None,
                            body.get("request_id"),
                            {"usable": usable, "content_a": ca,
                             "content_b": cb, "note": note})
            return 200, self._batch_view(self._get_batch(batch_id))
        return self._run(body, f"/batchweigh/batches/{batch_id}/assays", fn)

    def list_batches(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT * FROM bw_batches ORDER BY batch_id").fetchall()
            return {"batches": [self._batch_view(r) for r in rows]}

    def get_batch(self, batch_id):
        with self.lock:
            row = self._get_batch(batch_id)
            view = self._batch_view(row)
            view["assays"] = [
                {"assay_id": r["assay_id"], "usable": bool(r["usable"]),
                 "content_a_mg_per_g": r["content_a"],
                 "content_b_mg_per_g": r["content_b"],
                 "note": r["note"], "ts": r["ts"]}
                for r in self.conn.execute(
                    "SELECT * FROM bw_assays WHERE batch_id=? ORDER BY assay_id",
                    (batch_id,)).fetchall()]
            return view

    # ---------------- 工单 ----------------

    def create_order(self, body):
        def fn():
            oid = body.get("order_id")
            target = body.get("target_g")
            alo, ahi = body.get("conc_a_lo"), body.get("conc_a_hi")
            blo, bhi = body.get("conc_b_lo"), body.get("conc_b_hi")
            allowed = body.get("allowed_batches")
            if not isinstance(oid, str) or not oid:
                raise BwError(400, "BAD_ORDER_ID", "需要非空字符串 order_id")
            if not is_int(target) or not (TARGET_MIN <= target <= TARGET_MAX):
                raise BwError(400, "BAD_TARGET_G",
                              f"target_g 须为 {TARGET_MIN}..{TARGET_MAX} 的整数克")
            bounds = (alo, ahi, blo, bhi)
            if not all(is_int(v) and v >= 0 for v in bounds):
                raise BwError(400, "BAD_CONC_BOUND",
                               "四项浓度界值须为非负整数（毫克/克）")
            if alo > ahi or blo > bhi:
                raise BwError(400, "BAD_CONC_BOUND", "浓度区间下界不得大于上界")
            if not isinstance(allowed, list) or not (1 <= len(allowed) <= MAX_ALLOWED_BATCHES):
                raise BwError(400, "BAD_ALLOWED_BATCHES",
                              f"allowed_batches 须为 1..{MAX_ALLOWED_BATCHES} 个批号")
            if any(not isinstance(x, str) for x in allowed) \
                    or len(set(allowed)) != len(allowed):
                raise BwError(400, "BAD_ALLOWED_BATCHES",
                               "allowed_batches 须为非空且不重复的字符串批号")
            content = {k: body[k] for k in
                       ("order_id", "target_g", "conc_a_lo", "conc_a_hi",
                        "conc_b_lo", "conc_b_hi", "allowed_batches")}
            with self.conn:
                existing = self.conn.execute(
                    "SELECT * FROM bw_orders WHERE order_id=?", (oid,)).fetchone()
                if existing is not None:
                    # 同单号同内容取回原单；改内容重用拒绝（与主后端单号语义一致）
                    if existing["content"] != canon(content):
                        raise BwError(409, "BW_ORDER_ID_REUSED",
                                      f"工单号 {oid!r} 已用于不同内容")
                    return 200, self.get_order(oid)
                for bid in allowed:
                    if self.conn.execute(
                            "SELECT 1 FROM bw_batches WHERE batch_id=?",
                            (bid,)).fetchone() is None:
                        raise BwError(400, "BW_BATCH_NOT_FOUND",
                                      f"允许批号 {bid!r} 未登记")
                self.conn.execute(
                    "INSERT INTO bw_orders(order_id,content,target_g,conc_a_lo,"
                    "conc_a_hi,conc_b_lo,conc_b_hi,allowed_batches,status,"
                    "created_ts) VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (oid, canon(content), target, alo, ahi, blo, bhi,
                     canon(allowed), OPEN, now_iso()))
                self._event(self.conn, oid, E_ORDER, None, None,
                            body.get("request_id"), content)
            return 201, self.get_order(oid)
        return self._run(body, "/batchweigh/orders", fn)

    def _check_move_input(self, order_row, batch_id, grams):
        if not isinstance(batch_id, str) or not batch_id:
            raise BwError(400, "BAD_BATCH_ID", "需要非空字符串 batch_id")
        if not is_int(grams) or grams <= 0:
            raise BwError(400, "BAD_GRAMS", "克数须为正整数")
        allowed = json.loads(order_row["allowed_batches"])
        if batch_id not in allowed:
            raise BwError(409, "BW_BATCH_NOT_ALLOWED",
                          f"批号 {batch_id!r} 不在工单允许领用清单内")
        return self._get_batch(batch_id)

    def weigh(self, order_id, body):
        def fn():
            order_row = self._open_order(order_id)
            batch_id, grams = body.get("batch_id"), body.get("grams")
            # 仅做与状态无关的入参/允许清单校验；批料状态在事务内按最新数据读取
            self._check_move_input(order_row, batch_id, grams)
            with self.conn:
                brow = self._get_batch(batch_id)
                # 复验为不可用后禁止继续称量；未出化验也不能领
                if brow["assay_status"] == NONE:
                    raise BwError(409, "BW_BATCH_NOT_ASSAYED",
                                  f"批号 {batch_id!r} 尚无化验结果，不能领用")
                if brow["assay_status"] == QUARANTINED:
                    raise BwError(409, "BW_BATCH_QUARANTINED",
                                  f"批号 {batch_id!r} 已隔离，禁止称量")
                public = self._public_stock(batch_id)
                if grams > public:
                    raise BwError(409, "BW_INSUFFICIENT_PUBLIC_STOCK",
                                  f"公共库存仅 {public} 克，无法称 {grams} 克"
                                  "（可能被别的工单先领走）")
                self.conn.execute(
                    "INSERT INTO bw_station(order_id,batch_id,held_g) VALUES(?,?,?)"
                    " ON CONFLICT(order_id,batch_id) DO UPDATE SET "
                    "held_g=held_g+excluded.held_g",
                    (order_id, batch_id, grams))
                seq = self._event(self.conn, order_id, E_WEIGH, batch_id,
                                  grams, body.get("request_id"))
                view = {"event_seq": seq, "order_id": order_id,
                        "batch_id": batch_id, "grams": grams,
                        "station_held_g": self._held(order_id, batch_id),
                        "public_available_g": self._public_stock(batch_id)}
            return 200, view
        return self._run(body, f"/batchweigh/orders/{order_id}/weigh", fn)

    def return_material(self, order_id, body):
        def fn():
            order_row = self._open_order(order_id)
            batch_id, grams = body.get("batch_id"), body.get("grams")
            self._check_move_input(order_row, batch_id, grams)
            with self.conn:
                held = self._held(order_id, batch_id)
                if grams > held:
                    raise BwError(409, "BW_INSUFFICIENT_STATION_STOCK",
                                  f"工位仅有 {held} 克，无法退 {grams} 克")
                new_held = held - grams
                if new_held == 0:
                    self.conn.execute(
                        "DELETE FROM bw_station WHERE order_id=? AND batch_id=?",
                        (order_id, batch_id))
                else:
                    self.conn.execute(
                        "UPDATE bw_station SET held_g=? WHERE order_id=? AND batch_id=?",
                        (new_held, order_id, batch_id))
                seq = self._event(self.conn, order_id, E_RETURN, batch_id,
                                  grams, body.get("request_id"))
                view = {"event_seq": seq, "order_id": order_id,
                        "batch_id": batch_id, "grams": grams,
                        "station_held_g": self._held(order_id, batch_id),
                        "public_available_g": self._public_stock(batch_id)}
            return 200, view
        return self._run(body, f"/batchweigh/orders/{order_id}/returns", fn)

    def charge(self, order_id, body):
        def fn():
            order_row = self._open_order(order_id)
            batch_id, grams = body.get("batch_id"), body.get("grams")
            self._check_move_input(order_row, batch_id, grams)
            with self.conn:
                # 投料按“当时”的化验放行：状态与含量在事务内读取最新已提交值
                brow = self._get_batch(batch_id)
                if brow["assay_status"] != USABLE:
                    raise BwError(409, "BW_BATCH_NOT_USABLE",
                                  f"批号 {batch_id!r} 当前状态 "
                                  f"{brow['assay_status']}，禁止投料")
                held = self._held(order_id, batch_id)
                if grams > held:
                    raise BwError(409, "BW_INSUFFICIENT_STATION_STOCK",
                                  f"工位仅有 {held} 克，无法投 {grams} 克")
                snap_a, snap_b = brow["content_a"], brow["content_b"]
                new_held = held - grams
                if new_held == 0:
                    self.conn.execute(
                        "DELETE FROM bw_station WHERE order_id=? AND batch_id=?",
                        (order_id, batch_id))
                else:
                    self.conn.execute(
                        "UPDATE bw_station SET held_g=? WHERE order_id=? AND batch_id=?",
                        (new_held, order_id, batch_id))
                seq = self._event(self.conn, order_id, E_CHARGE, batch_id,
                                  grams, body.get("request_id"),
                                  {"assay_ts": brow["assay_ts"]},
                                  snap_a=snap_a, snap_b=snap_b)
                w, a, b = self._cup_totals(order_id)
                view = {"event_seq": seq, "order_id": order_id,
                        "batch_id": batch_id, "grams": grams,
                        "assay_snapshot": {"content_a_mg_per_g": snap_a,
                                           "content_b_mg_per_g": snap_b,
                                           "assay_ts": brow["assay_ts"]},
                        "station_held_g": new_held,
                        "cup": self._cup_view(order_row, w, a, b)}
            return 200, view
        return self._run(body, f"/batchweigh/orders/{order_id}/charges", fn)

    # ---------------- 查询视图 ----------------

    def _conc_view(self, total_mg, target_g):
        """浓度合格判定只用整数乘法比较，展示值截断不四舍五入。"""
        return {"total_mg": total_mg,
                "per_g_fraction": f"{total_mg}/{target_g}",
                "per_g_display_trunc3": trunc3(total_mg, target_g)}

    def _cup_view(self, order_row, w=None, a=None, b=None):
        if w is None:
            w, a, b = self._cup_totals(order_row["order_id"])
        t = order_row["target_g"]
        return {
            "actual_weight_g": w,
            "content_a_total_mg": a,
            "content_b_total_mg": b,
            "concentration_a": self._conc_view(a, t),
            "concentration_b": self._conc_view(b, t),
            "concentration_qualified": (
                t * order_row["conc_a_lo"] <= a <= t * order_row["conc_a_hi"]
                and t * order_row["conc_b_lo"] <= b <= t * order_row["conc_b_hi"]),
            "target_weight_met": w == t,
        }

    def _charges(self, order_id):
        return [{
            "event_seq": r["event_id"],
            "batch_id": r["batch_id"],
            "grams": r["grams"],
            "content_a_mg_per_g_at_charge": r["snap_a"],
            "content_b_mg_per_g_at_charge": r["snap_b"],
            "request_id": r["request_id"],
            "ts": r["ts"],
        } for r in self.conn.execute(
            "SELECT * FROM bw_events WHERE order_id=? AND kind=? ORDER BY event_id",
            (order_id, E_CHARGE)).fetchall()]

    def _station_view(self, order_id):
        return [{
            "batch_id": r["batch_id"],
            "held_g": r["held_g"],
            "assay_status": self._get_batch(r["batch_id"])["assay_status"],
        } for r in self.conn.execute(
            "SELECT * FROM bw_station WHERE order_id=? ORDER BY batch_id",
            (order_id,)).fetchall()]

    def get_order(self, order_id):
        with self.lock:
            row = self._get_order(order_id)
            allowed = json.loads(row["allowed_batches"])
            w, a, b = self._cup_totals(order_id)
            blocked = self._blocked_batches(order_id)
            station = self._station_view(order_id)
            view = {
                "order_id": order_id,
                "status": row["status"],
                "target_g": row["target_g"],
                "conc_a_mg_per_g": [row["conc_a_lo"], row["conc_a_hi"]],
                "conc_b_mg_per_g": [row["conc_b_lo"], row["conc_b_hi"]],
                "allowed_batches": allowed,
                "created_ts": row["created_ts"],
                "completed_ts": row["completed_ts"],
                "blocked_batches": blocked,
                "blocked": bool(blocked),
                "cup": self._cup_view(row, w, a, b),
                "station": station,
                "station_total_g": sum(s["held_g"] for s in station),
                "charges": self._charges(order_id),
            }
            if row["completion_evidence"]:
                view["completion_evidence"] = json.loads(row["completion_evidence"])
            return view

    def list_orders(self):
        with self.lock:
            rows = self.conn.execute(
                "SELECT order_id FROM bw_orders ORDER BY order_id").fetchall()
            return {"orders": [self.get_order(r["order_id"]) for r in rows]}

    def replenish(self, order_id):
        """只读：按当前实投/工位/库存给出补配指导，不改变任何台账。"""
        with self.lock:
            row = self._get_order(order_id)
            t = row["target_g"]
            w, a, b = self._cup_totals(order_id)
            blocked = self._blocked_batches(order_id)
            base = {
                "order_id": order_id,
                "status": row["status"],
                "target_g": t,
                "cup_now": self._cup_view(row, w, a, b),
                "remaining_g": t - w,
                "station": self._station_view(order_id),
                "blocked": bool(blocked),
                "blocked_batches": blocked,
                "feasible": None,
                "reason": None,
                "plan": None,
            }
            # 已投批号当前不可用 → 工单受阻（已入杯的料取不回），优先于一切方案
            if blocked:
                base["reason"] = "BLOCKED_BY_QUARANTINED_CHARGE"
                return base
            if w > t:
                base["feasible"] = False
                base["reason"] = "OVERWEIGHT"
                return base
            candidates = []
            for bid in json.loads(row["allowed_batches"]):
                brow = self._get_batch(bid)
                if brow["assay_status"] != USABLE:
                    continue   # 不可领用批号不参与；别的工单工位的料也不在本单工位内
                candidates.append({
                    "batch_id": bid,
                    "held": self._held(order_id, bid),
                    "public": self._public_stock(bid),
                    "ca": brow["content_a"],
                    "cb": brow["content_b"],
                })
            base["candidates"] = [{
                "batch_id": c["batch_id"],
                "station_available_g": c["held"],
                "public_available_g": c["public"],
                "content_a_mg_per_g": c["ca"],
                "content_b_mg_per_g": c["cb"],
            } for c in candidates]
            solved = solve_replenish(
                candidates, t - w, a, b, t,
                row["conc_a_lo"], row["conc_a_hi"],
                row["conc_b_lo"], row["conc_b_hi"])
            if solved is None:
                base["feasible"] = False
                base["reason"] = "NO_REPLENISH_PLAN"
                return base
            entries, weigh_total = solved
            proj_a = a + sum(e["invest_g"] * e["content_a_mg_per_g"] for e in entries)
            proj_b = b + sum(e["invest_g"] * e["content_b_mg_per_g"] for e in entries)
            base.update({
                "feasible": True,
                "reason": None,
                "plan": entries,
                "weigh_total_g": weigh_total,
                "projected_cup": {
                    "weight_g": t,
                    "content_a_total_mg": proj_a,
                    "content_b_total_mg": proj_b,
                    "concentration_a": self._conc_view(proj_a, t),
                    "concentration_b": self._conc_view(proj_b, t),
                },
            })
            return base

    # ---------------- 完工验收 ----------------

    def complete(self, order_id, body):
        def fn():
            row = self._get_order(order_id)
            if row["status"] == COMPLETED:
                # 完工不可撤销；重复完工请求幂等返回冻结凭据
                return 200, {"order_id": order_id, "already_completed": True,
                             "completion_evidence":
                                 json.loads(row["completion_evidence"])}
            with self.conn:
                blocked = self._blocked_batches(order_id)
                if blocked:
                    raise BwError(422, "BW_COMPLETION_BATCH_UNUSABLE",
                                  f"实投批号当前不可用: {[x['batch_id'] for x in blocked]}")
                w, a, b = self._cup_totals(order_id)
                if w != row["target_g"]:
                    raise BwError(422, "BW_TARGET_WEIGHT_NOT_MET",
                                  f"实投 {w} 克，目标 {row['target_g']} 克")
                t = row["target_g"]
                if not (t * row["conc_a_lo"] <= a <= t * row["conc_a_hi"]
                        and t * row["conc_b_lo"] <= b <= t * row["conc_b_hi"]):
                    raise BwError(422, "BW_CONCENTRATION_OUT_OF_RANGE",
                                  "两项成品浓度未同时落入闭区间（整数判定，未四舍五入）")
                station = self._station_view(order_id)
                if sum(s["held_g"] for s in station) != 0:
                    raise BwError(422, "BW_STATION_NOT_EMPTY",
                                  "工位仍有余料，须退库或投尽后才能完工")
                evidence = {
                    "order_id": order_id,
                    "completed_ts": now_iso(),
                    "target_g": t,
                    "cup": self._cup_view(row, w, a, b),
                    "allowed_batches": json.loads(row["allowed_batches"]),
                    "charges": self._charges(order_id),
                }
                self.conn.execute(
                    "UPDATE bw_orders SET status=?,completed_ts=?,"
                    "completion_evidence=? WHERE order_id=?",
                    (COMPLETED, evidence["completed_ts"],
                     canon(evidence), order_id))
                self._event(self.conn, order_id, E_COMPLETE, None, None,
                            body.get("request_id"))
            return 200, {"order_id": order_id, "already_completed": False,
                         "completion_evidence": evidence}
        return self._run(body, f"/batchweigh/orders/{order_id}/complete", fn)

    # ---------------- 流水 ----------------

    def list_events(self, order_id=None):
        with self.lock:
            if order_id is not None:
                self._get_order(order_id)
                rows = self.conn.execute(
                    "SELECT * FROM bw_events WHERE order_id=? ORDER BY event_id",
                    (order_id,)).fetchall()
            else:
                rows = self.conn.execute(
                    "SELECT * FROM bw_events ORDER BY event_id").fetchall()
            return {"events": [{
                "event_seq": r["event_id"],
                "order_id": r["order_id"],
                "kind": r["kind"],
                "batch_id": r["batch_id"],
                "grams": r["grams"],
                "snap_a": r["snap_a"],
                "snap_b": r["snap_b"],
                "request_id": r["request_id"],
                "detail": json.loads(r["detail"]) if r["detail"] else None,
                "ts": r["ts"],
            } for r in rows]}
