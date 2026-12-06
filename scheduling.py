#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
印染试验间 · 一班试样作业排程
============================

纯标准库实现，复用主后端 orders.db 的 sqlite 连接（表名统一 ``sc_`` 前缀），
与主后端共用同一把全局锁，因此开工/完工/排班/停用变更在并发下串行化、结果确定。

资源模型
--------
- 搅拌机 MIXER：多台，各有“当前颜色”；连续同色直接混，换色须先在该机上做一次
  有向清洗（当前色 → 目标色），清洗同时独占该机与唯一的清洗组 CREW。
- 清洗组 CREW、检测台 BENCH 各一个。
- 三类资源都可登记左闭右开的停用区间。
- 作业不可拆分；混样一结束即释放搅拌机；检测须落在
  ``[混样结束, 混样结束+max_gap]`` 内且不晚于单据 ``latest_finish``。

排班目标（按班次当前时刻 now 发布）
------------------------------------
1. 先让最多的“已开始/已完成混样、尚未开始检测”的在制试样拿到合规检测时段；
2. 再让最多的未开工试样在班内排下完整两道工序（清洗→混样→检测）。
同样好任选；排不进去的试样连同原因列出。

重排语义
--------
- 已发生的清洗/混样/检测沿用；STARTED 在做工序继续占用设备，暂按原计划完工
  时刻排后续；到点仍未报告完工时，相关资源视为本班剩余时间均被占用。
- 停用变更或完工偏离会把当前作业表置 INVALID：未开工指令失效，可重新排班；
  实际历史（含超期检测）原样保留。
"""
from __future__ import annotations

import json
import sqlite3

HORIZON_MAX = 180
MAX_SAMPLES = 6
CREW = "CREW"
BENCH = "BENCH"
RESERVED_RESOURCES = (CREW, BENCH)

# 作业/版本状态
PENDING = "PENDING"
STARTED = "STARTED"
DONE = "DONE"
ACTIVE = "ACTIVE"
SUPERSEDED = "SUPERSEDED"
INVALID = "INVALID"

WASH = "WASH"
MIX = "MIX"
TEST = "TEST"


class SchedError(Exception):
    def __init__(self, code, reason, detail=""):
        super().__init__(detail or reason)
        self.code, self.reason, self.detail = code, reason, detail


def is_int(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool)


# ---------------------------------------------------------------- 持久化结构

SCHED_SCHEMA = """
CREATE TABLE IF NOT EXISTS sc_meta(
    key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sc_mixers(
    id TEXT PRIMARY KEY, color TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS sc_samples(
    sample_id TEXT PRIMARY KEY,
    batch_id TEXT, color TEXT NOT NULL,
    mix_times TEXT NOT NULL,          -- JSON {搅拌机id: 混样分钟}
    test_minutes INTEGER NOT NULL,
    max_gap INTEGER NOT NULL,
    latest_finish INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS sc_washes(
    from_color TEXT NOT NULL, to_color TEXT NOT NULL,
    minutes INTEGER NOT NULL,
    PRIMARY KEY(from_color, to_color));
CREATE TABLE IF NOT EXISTS sc_downtime(
    id TEXT PRIMARY KEY, resource TEXT NOT NULL,
    start_min INTEGER NOT NULL, end_min INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS sc_operations(
    id TEXT PRIMARY KEY,
    sample_id TEXT NOT NULL,
    op_type TEXT NOT NULL,            -- WASH | MIX | TEST
    resource TEXT NOT NULL,
    planned_start INTEGER NOT NULL,
    planned_end INTEGER NOT NULL,
    actual_start INTEGER, actual_end INTEGER,
    status TEXT NOT NULL,             -- PENDING | STARTED | DONE
    overdue INTEGER NOT NULL DEFAULT 0,
    payload TEXT NOT NULL);           -- JSON：颜色、关联工序等
CREATE TABLE IF NOT EXISTS sc_versions(
    version TEXT PRIMARY KEY,
    published_at INTEGER NOT NULL,
    status TEXT NOT NULL,             -- ACTIVE | SUPERSEDED | INVALID
    payload TEXT NOT NULL);           -- JSON：完整作业表
"""

SCHED_TABLES = ("sc_meta", "sc_mixers", "sc_samples", "sc_washes",
                "sc_downtime", "sc_operations", "sc_versions")


# ---------------------------------------------------------------- 纯排程引擎

def _intersects(busy, resource, start, end):
    for a, b in busy.get(resource, ()):
        if a < end and start < b:
            return True
    return False


def _latest_test_start(sample, release, horizon):
    return min(release + sample["max_gap"],
               sample["latest_finish"] - sample["test_minutes"],
               horizon - sample["test_minutes"])


def solve(now, horizon, mixer_ids, samples, washes, busy, colors,
          inflight, fresh_ids):
    """两阶段优先目标的回溯求解。

    阶段一（检测台区间调度）：枚举每个在制试样检测在窗口内的全部可行起点与
            “放弃”分支，求最大可放置数 P1，并保留全部达到 P1 的检测台布局。
    阶段二（多资源：搅拌机+清洗组+检测台）：对每个 P1 布局，回溯枚举未开工试样
            在各搅拌机上的整块安排（清洗?→混样→检测），全部整数起点都考虑，
            求最大新单数 P2。多资源链式约束下“只取最早空档/事件点”会次优，
            必须枚举起点；靠上界剪枝、全排即停与 6 单规模上限控制开销。
    字典序目标 (P1, P2) 取最大；同样好任选。

    inflight: [{"sample": <sample dict>, "release": 混样结束时刻}]
    fresh_ids: 从未混样的试样 id（按登记顺序）
    busy: {resource: [(s,e), ...]}，已含停用区间、历史与在做工序占用
    colors: {mixer: 当前颜色}

    返回 (if_test_ops, fresh_ops, placed_fresh_ids, unscheduled_reasons)
    """
    sample_by_id = {s["sample_id"]: s for s in samples}
    busy.setdefault(BENCH, [])
    if_order = sorted(
        inflight,
        key=lambda c: (c["sample"]["latest_finish"], c["release"],
                       c["sample"]["sample_id"]))

    # ---------------- 阶段一：最大化在制检测数，收集全部最优布局 ----------------
    max_if = {"value": -1}
    best_if_layouts = []   # [(bench_busy_snapshot, [test_op,...]), ...]

    def dfs_inflight(idx, bench_busy, plan):
        remaining = len(if_order) - idx
        if len(plan) + remaining < max_if["value"]:
            return
        if idx == len(if_order):
            if len(plan) > max_if["value"]:
                max_if["value"] = len(plan)
                best_if_layouts.clear()
            if len(plan) == max_if["value"]:
                best_if_layouts.append((list(bench_busy), [dict(o) for o in plan]))
            return
        cand = if_order[idx]
        sample, release = cand["sample"], cand["release"]
        duration = sample["test_minutes"]
        latest_start = _latest_test_start(sample, release, horizon)
        hard_end = min(sample["latest_finish"], horizon)
        # 枚举窗口内每个可行起点：多资源链式约束下事件点不完备，最多 6 个在制试样。
        for start in range(release, latest_start + 1):
            if start + duration > hard_end:
                break
            if _intersects({BENCH: bench_busy}, BENCH, start, start + duration):
                continue
            interval = (start, start + duration)
            bench_busy.append(interval)
            plan.append({
                "sample_id": sample["sample_id"], "op_type": TEST,
                "resource": BENCH, "start": start,
                "end": start + duration, "mix_end": release})
            dfs_inflight(idx + 1, bench_busy, plan)
            plan.pop()
            bench_busy.remove(interval)
        dfs_inflight(idx + 1, bench_busy, plan)  # 放弃，让位给后面的在制试样

    dfs_inflight(0, busy[BENCH], [])

    # ---------------- 阶段二：固定 P1 布局，最大化新单数 ----------------
    best_fresh = {"count": -1, "ops": None, "ids": None}

    def dfs_fresh(idx, busy_view, color_view, plan, count):
        if count + (len(fresh_ids) - idx) <= best_fresh["count"]:
            return  # 上界不足
        if best_fresh["count"] == len(fresh_ids):
            return  # 已全排，立即收束
        if idx == len(fresh_ids):
            if count > best_fresh["count"]:
                best_fresh["count"] = count
                best_fresh["ops"] = [dict(o) for o in plan]
                best_fresh["ids"] = [o["sample_id"] for o in plan
                                     if o["op_type"] == MIX]
            return
        sample = sample_by_id[fresh_ids[idx]]
        dfs_fresh(idx + 1, busy_view, color_view, plan, count)  # 放弃本单

        for mixer in mixer_ids:
            if best_fresh["count"] == len(fresh_ids):
                return
            duration = sample["mix_times"].get(mixer)
            if duration is None:
                continue
            target = sample["color"]
            current = color_view.get(mixer)
            wash_minutes = None
            if current != target:
                wash_minutes = washes.get((current, target))
                if wash_minutes is None:
                    continue

            def recurse(ws):
                added = []
                cursor = now
                wash_op = None
                old_color = color_view[mixer]
                if ws is not None:
                    wash_op = {
                        "sample_id": sample["sample_id"], "op_type": WASH,
                        "resource": mixer, "resource_also": CREW,
                        "start": ws, "end": ws + wash_minutes,
                        "from_color": current, "to_color": target}
                    busy_view[mixer].append((ws, ws + wash_minutes))
                    busy_view[CREW].append((ws, ws + wash_minutes))
                    added.append((mixer, (ws, ws + wash_minutes)))
                    added.append((CREW, (ws, ws + wash_minutes)))
                    color_view[mixer] = target
                    cursor = ws + wash_minutes
                try:
                    for ms in range(cursor, horizon - duration + 1):
                        if _intersects(busy_view, mixer, ms, ms + duration):
                            continue
                        mix_end = ms + duration
                        if mix_end > sample["latest_finish"]:
                            break
                        hard_end = min(sample["latest_finish"], horizon)
                        latest_test = min(mix_end + sample["max_gap"],
                                          hard_end - sample["test_minutes"])
                        mix_iv = (ms, mix_end)
                        busy_view[mixer].append(mix_iv)
                        added.append((mixer, mix_iv))
                        try:
                            for ts in range(mix_end, latest_test + 1):
                                if _intersects(busy_view, BENCH,
                                               ts, ts + sample["test_minutes"]):
                                    continue
                                test_iv = (ts, ts + sample["test_minutes"])
                                busy_view[BENCH].append(test_iv)
                                mix_op = {
                                    "sample_id": sample["sample_id"],
                                    "op_type": MIX, "resource": mixer,
                                    "start": ms, "end": mix_end,
                                    "color": target,
                                    "wash_op_key": (sample["sample_id"], mixer)
                                    if wash_op else None}
                                test_op = {
                                    "sample_id": sample["sample_id"],
                                    "op_type": TEST, "resource": BENCH,
                                    "start": ts,
                                    "end": ts + sample["test_minutes"],
                                    "mix_end": mix_end}
                                if wash_op:
                                    plan.append(wash_op)
                                plan.append(mix_op)
                                plan.append(test_op)
                                dfs_fresh(idx + 1, busy_view, color_view,
                                          plan, count + 1)
                                plan.pop()
                                plan.pop()
                                if wash_op:
                                    plan.pop()
                                busy_view[BENCH].remove(test_iv)
                                if best_fresh["count"] == len(fresh_ids):
                                    return
                        finally:
                            busy_view[mixer].remove(mix_iv)
                            added.pop()
                finally:
                    for resource, interval in added:
                        busy_view[resource].remove(interval)
                    color_view[mixer] = old_color

            if wash_minutes is None:
                recurse(None)
            else:
                for ws in range(now, horizon - wash_minutes + 1):
                    if (_intersects(busy_view, mixer, ws, ws + wash_minutes)
                            or _intersects(busy_view, CREW,
                                           ws, ws + wash_minutes)):
                        continue
                    recurse(ws)
                    if best_fresh["count"] == len(fresh_ids):
                        return

    chosen_layout = 0
    for layout_idx, layout in enumerate(best_if_layouts):
        bench_snapshot, _if_ops = layout
        busy_view = {r: list(v) for r, v in busy.items()}
        busy_view[BENCH] = list(bench_snapshot)
        color_view = dict(colors)
        before = best_fresh["count"]
        dfs_fresh(0, busy_view, color_view, [], 0)
        if best_fresh["count"] > before:
            chosen_layout = layout_idx
        if best_fresh["count"] == len(fresh_ids):
            chosen_layout = layout_idx
            break

    if_ops = best_if_layouts[chosen_layout][1] if best_if_layouts else []
    fresh_ops = best_fresh["ops"] or []
    placed_fresh = set(best_fresh["ids"] or [])

    placed_if_ids = {op["sample_id"] for op in if_ops}
    reasons = {}
    for cand in inflight:
        sid = cand["sample"]["sample_id"]
        if sid not in placed_if_ids:
            reasons[sid] = cand.get("reason", "RESOURCE_CONTENTION")
    for sid in fresh_ids:
        if sid not in placed_fresh:
            reasons[sid] = _fresh_failure_reason(now, horizon, mixer_ids,
                                                 sample_by_id[sid], washes, colors)
    return if_ops, fresh_ops, placed_fresh, reasons



def _fresh_failure_reason(now, horizon, mixer_ids, sample, washes, colors):
    """新单排不进去时，给出最贴切的登记层面原因。"""
    usable = [m for m in mixer_ids if m in sample["mix_times"]]
    if not usable:
        return "NO_USABLE_MIXER"
    wash_blocked = True
    for m in usable:
        if colors.get(m) == sample["color"]:
            wash_blocked = False
            break
        if washes.get((colors.get(m), sample["color"])) is not None:
            wash_blocked = False
            break
    if wash_blocked:
        return "WASH_NOT_REGISTERED"
    # 即使资源全空也赶不上单据期限
    for m in usable:
        mix_end = now + sample["mix_times"][m]
        if mix_end > sample["latest_finish"]:
            continue
        if mix_end + sample["test_minutes"] > min(sample["latest_finish"], horizon):
            continue
        return "RESOURCE_CONTENTION"
    return "CANNOT_FIT_DEADLINE"


# ---------------------------------------------------------------- 存储 + 业务

class SchedulingStore:
    def __init__(self, conn):
        self.conn = conn
        with self.conn:
            self.conn.executescript(SCHED_SCHEMA)

    # ---------------- 基础工具 ----------------

    def _meta_get(self, key, default=None):
        row = self.conn.execute(
            "SELECT value FROM sc_meta WHERE key=?", (key,)).fetchone()
        return json.loads(row["value"]) if row else default

    def _meta_set(self, key, value):
        self.conn.execute(
            "INSERT INTO sc_meta(key,value) VALUES(?,?)"
            " ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (key, json.dumps(value, ensure_ascii=False)))

    def _shift(self):
        horizon = self._meta_get("horizon")
        if horizon is None:
            raise SchedError(409, "SHIFT_NOT_OPENED", "尚未开班，请先 POST /sched/shift")
        return horizon

    def _now(self):
        return self._meta_get("now", 0)

    def _advance_clock(self, now):
        if not is_int(now) or now < 0:
            raise SchedError(400, "BAD_MINUTE", "时刻须为非负整数分钟")
        current = self._now()
        if now < current:
            raise SchedError(409, "CLOCK_MOVED_BACK",
                             f"班次业务时间不得倒退：当前 {current}，提交 {now}")
        self._meta_set("now", now)
        return now

    def _active_version_row(self):
        vid = self._meta_get("active_version")
        if vid is None:
            return None
        return self.conn.execute(
            "SELECT * FROM sc_versions WHERE version=?", (vid,)).fetchone()

    def _invalidate_active(self):
        """把当前有效作业表置 INVALID（未开工指令失效）。返回是否发生了变更。"""
        row = self._active_version_row()
        if row is not None and row["status"] == ACTIVE:
            self.conn.execute(
                "UPDATE sc_versions SET status=? WHERE version=?",
                (INVALID, row["version"]))
            return True
        return False

    def reset(self):
        with self.conn:
            for t in SCHED_TABLES:
                self.conn.execute(f"DELETE FROM {t}")

    # ---------------- 登记 ----------------

    def open_shift(self, body):
        horizon = body.get("horizon", HORIZON_MAX)
        if not is_int(horizon) or not (1 <= horizon <= HORIZON_MAX):
            raise SchedError(400, "BAD_HORIZON",
                             f"horizon 须为 1..{HORIZON_MAX} 的整数分钟")
        existing = self._meta_get("horizon")
        if existing is not None:
            raise SchedError(409, "SHIFT_ALREADY_OPENED",
                             f"本班已开班（horizon={existing}），如需重来请 /reset")
        with self.conn:
            self._meta_set("horizon", horizon)
            self._meta_set("now", 0)
            self._meta_set("op_seq", 0)
        return {"horizon": horizon, "now": 0}

    def register_mixer(self, body):
        horizon = self._shift()
        mixers = body.get("mixers")
        items = mixers if isinstance(mixers, list) and mixers else [body]
        cleaned = []
        for it in items:
            mid, color = it.get("id"), it.get("color")
            if not isinstance(mid, str) or not mid:
                raise SchedError(400, "BAD_MIXER", "需要非空字符串 id")
            if not isinstance(color, str) or not color:
                raise SchedError(400, "BAD_MIXER", "需要非空颜色 color")
            if mid in RESERVED_RESOURCES:
                raise SchedError(400, "BAD_MIXER", f"{mid} 为保留资源名")
            cleaned.append((mid, color))
        with self.conn:
            for mid, color in cleaned:
                row = self.conn.execute(
                    "SELECT color FROM sc_mixers WHERE id=?", (mid,)).fetchone()
                if row is not None:
                    used = self.conn.execute(
                        "SELECT 1 FROM sc_operations LIMIT 1").fetchone()
                    if used:
                        raise SchedError(409, "MIXER_IN_USE",
                                         f"搅拌机 {mid} 已有工序，初始颜色不可改")
                    if row["color"] != color:
                        self.conn.execute(
                            "UPDATE sc_mixers SET color=? WHERE id=?", (color, mid))
                else:
                    self.conn.execute(
                        "INSERT INTO sc_mixers(id,color) VALUES(?,?)", (mid, color))
        return {"mixers": [{"id": m, "color": c} for m, c in cleaned]}

    def register_wash(self, body):
        self._shift()
        frm, to, minutes = body.get("from_color"), body.get("to_color"), body.get("minutes")
        if not isinstance(frm, str) or not frm or not isinstance(to, str) or not to:
            raise SchedError(400, "BAD_WASH", "from_color/to_color 须为非空字符串")
        if frm == to:
            raise SchedError(400, "BAD_WASH", "同色无需清洗，只登记不同颜色之间的清洗")
        if not is_int(minutes) or minutes <= 0:
            raise SchedError(400, "BAD_WASH", "minutes 须为正整数")
        changed = False
        with self.conn:
            row = self.conn.execute(
                "SELECT minutes FROM sc_washes WHERE from_color=? AND to_color=?",
                (frm, to)).fetchone()
            if row is None or row["minutes"] != minutes:
                changed = True
                self.conn.execute(
                    "INSERT INTO sc_washes(from_color,to_color,minutes) VALUES(?,?,?)"
                    " ON CONFLICT(from_color,to_color)"
                    " DO UPDATE SET minutes=excluded.minutes",
                    (frm, to, minutes))
            if changed and self.conn.execute(
                    "SELECT 1 FROM sc_operations LIMIT 1").fetchone():
                self._invalidate_active()
        return {"from_color": frm, "to_color": to, "minutes": minutes}

    def register_sample(self, body):
        horizon = self._shift()
        sid = body.get("sample_id")
        batch_id = body.get("batch_id")
        mix_times = body.get("mix_times")
        test_minutes = body.get("test_minutes")
        max_gap = body.get("max_gap")
        latest_finish = body.get("latest_finish")
        if not isinstance(sid, str) or not sid:
            raise SchedError(400, "BAD_SAMPLE", "sample_id 须为非空字符串")
        if not isinstance(mix_times, dict) or not mix_times:
            raise SchedError(400, "BAD_MIX_TIMES", "mix_times 须为非空对象 {搅拌机: 分钟}")
        known = {r["id"] for r in self.conn.execute("SELECT id FROM sc_mixers")}
        clean_mix = {}
        for mid, mins in mix_times.items():
            if mid not in known:
                raise SchedError(400, "BAD_MIX_TIMES", f"搅拌机 {mid!r} 未登记")
            if not is_int(mins) or mins <= 0:
                raise SchedError(400, "BAD_MIX_TIMES", "各机混样时长须为正整数")
            clean_mix[mid] = mins
        if not is_int(test_minutes) or test_minutes <= 0:
            raise SchedError(400, "BAD_TEST_MINUTES", "test_minutes 须为正整数")
        if not is_int(max_gap) or max_gap < 0:
            raise SchedError(400, "BAD_MAX_GAP", "max_gap 须为非负整数")
        if not is_int(latest_finish) or not (1 <= latest_finish <= horizon):
            raise SchedError(400, "BAD_LATEST_FINISH",
                             f"latest_finish 须为 1..{horizon} 的整数")
        if self.conn.execute("SELECT 1 FROM sc_samples").fetchone() is not None:
            count = self.conn.execute("SELECT COUNT(*) c FROM sc_samples").fetchone()["c"]
            if count >= MAX_SAMPLES:
                raise SchedError(409, "TOO_MANY_SAMPLES",
                                 f"一班最多 {MAX_SAMPLES} 张试样单")
        # 颜色取自已登记供料批号
        if not isinstance(batch_id, str) or not batch_id:
            raise SchedError(400, "BAD_BATCH", "batch_id 须为已登记供料批号")
        brow = self.conn.execute(
            "SELECT color FROM batches WHERE id=?", (batch_id,)).fetchone()
        if brow is None:
            raise SchedError(404, "UNKNOWN_BATCH", f"供料批号 {batch_id!r} 未登记")
        with self.conn:
            if self.conn.execute(
                    "SELECT 1 FROM sc_samples WHERE sample_id=?", (sid,)).fetchone():
                raise SchedError(409, "SAMPLE_EXISTS", f"试样单 {sid!r} 已登记")
            self.conn.execute(
                "INSERT INTO sc_samples(sample_id,batch_id,color,mix_times,"
                "test_minutes,max_gap,latest_finish) VALUES(?,?,?,?,?,?,?)",
                (sid, batch_id, brow["color"],
                 json.dumps(clean_mix, ensure_ascii=False),
                 test_minutes, max_gap, latest_finish))
        return self._sample_view(self.conn.execute(
            "SELECT * FROM sc_samples WHERE sample_id=?", (sid,)).fetchone())

    def upsert_downtime(self, body):
        horizon = self._shift()
        did, resource = body.get("id"), body.get("resource")
        start_min, end_min = body.get("start_min"), body.get("end_min")
        if not isinstance(did, str) or not did:
            raise SchedError(400, "BAD_DOWNTIME", "id 须为非空字符串")
        valid_res = {r["id"] for r in self.conn.execute("SELECT id FROM sc_mixers")}
        valid_res.update(RESERVED_RESOURCES)
        if resource not in valid_res:
            raise SchedError(400, "BAD_DOWNTIME",
                             f"resource 须为已登记搅拌机或 {CREW}/{BENCH}")
        if not is_int(start_min) or not is_int(end_min) or not (0 <= start_min < end_min):
            raise SchedError(400, "BAD_DOWNTIME", "须满足 0 <= start_min < end_min")
        if end_min > horizon:
            raise SchedError(400, "BAD_DOWNTIME", f"停用区间越过班次结束 {horizon}")
        changed = False
        with self.conn:
            row = self.conn.execute(
                "SELECT * FROM sc_downtime WHERE id=?", (did,)).fetchone()
            if row is None:
                self.conn.execute(
                    "INSERT INTO sc_downtime(id,resource,start_min,end_min)"
                    " VALUES(?,?,?,?)", (did, resource, start_min, end_min))
                changed = True
            elif (row["resource"], row["start_min"], row["end_min"]) != (
                    resource, start_min, end_min):
                self.conn.execute(
                    "UPDATE sc_downtime SET resource=?,start_min=?,end_min=? WHERE id=?",
                    (resource, start_min, end_min, did))
                changed = True
            invalidated = self._invalidate_active() if changed else False
        return {"id": did, "resource": resource, "start_min": start_min,
                "end_min": end_min, "changed": changed,
                "active_version_invalidated": invalidated}

    def delete_downtime(self, did):
        with self.conn:
            row = self.conn.execute(
                "SELECT 1 FROM sc_downtime WHERE id=?", (did,)).fetchone()
            if row is None:
                raise SchedError(404, "NO_SUCH_DOWNTIME", f"停用区间 {did!r} 不存在")
            self.conn.execute("DELETE FROM sc_downtime WHERE id=?", (did,))
            invalidated = self._invalidate_active()
        return {"id": did, "deleted": True,
                "active_version_invalidated": invalidated}

    # ---------------- 视图与装配 ----------------

    def _sample_view(self, row):
        return {"sample_id": row["sample_id"], "batch_id": row["batch_id"],
                "color": row["color"], "mix_times": json.loads(row["mix_times"]),
                "test_minutes": row["test_minutes"],
                "max_gap": row["max_gap"],
                "latest_finish": row["latest_finish"]}

    def _load_samples(self):
        rows = self.conn.execute(
            "SELECT * FROM sc_samples ORDER BY rowid").fetchall()
        out = []
        for r in rows:
            v = self._sample_view(r)
            out.append(v)
        return out

    def _load_washes(self):
        return {(r["from_color"], r["to_color"]): r["minutes"]
                for r in self.conn.execute("SELECT * FROM sc_washes")}

    def _op_view(self, row):
        payload = json.loads(row["payload"])
        view = {
            "op_id": row["id"], "sample_id": row["sample_id"],
            "op_type": row["op_type"], "resource": row["resource"],
            "start": row["planned_start"], "end": row["planned_end"],
            "status": row["status"],
            "actual_start": row["actual_start"], "actual_end": row["actual_end"],
            "overdue": bool(row["overdue"])}
        if row["op_type"] == WASH:
            view["from_color"] = payload.get("from_color")
            view["to_color"] = payload.get("to_color")
            view["resource_also"] = CREW
        if row["op_type"] == MIX:
            view["color"] = payload.get("color")
            view["wash_op_id"] = payload.get("wash_op_id")
        if row["op_type"] == TEST:
            view["mix_end"] = payload.get("mix_end")
        if payload.get("carried"):
            view["carried"] = True
            view["blocked_until"] = payload.get("blocked_until")
        return view

    def _build_base(self, now, horizon):
        """按当前台账装配排程起点：资源忙闲、机器颜色、在制试样与未开工试样。"""
        colors = {r["id"]: r["color"]
                  for r in self.conn.execute("SELECT * FROM sc_mixers")}
        mixer_ids = sorted(colors)
        busy = {CREW: [], BENCH: []}
        for m in mixer_ids:
            busy[m] = []
        # 停用区间（左闭右开，裁到班次内）——只限制未来安排
        for r in self.conn.execute("SELECT * FROM sc_downtime"):
            s, e = max(0, r["start_min"]), min(horizon, r["end_min"])
            if s < e:
                busy.setdefault(r["resource"], []).append((s, e))

        ops = self.conn.execute(
            "SELECT * FROM sc_operations ORDER BY rowid").fetchall()
        mix_done_end = {}
        mix_started = {}
        test_started, test_done = set(), set()
        for row in ops:
            if row["status"] == DONE:
                s, e = row["actual_start"], row["actual_end"]
                s, e = max(0, s), min(horizon, e)
                if s < e:
                    busy[row["resource"]].append((s, e))
                    if row["op_type"] == WASH:
                        busy[CREW].append((s, e))
                if row["op_type"] == MIX:
                    # 同试样可能有历史版本残留的旧混样行，循环后按最新 rowid 重算
                    mix_done_end[row["sample_id"]] = row["actual_end"]
                if row["op_type"] == TEST:
                    test_done.add(row["sample_id"])
            elif row["status"] == STARTED:
                # 在做工序继续占设备；到原计划完工点仍未报完工 → 资源按本班剩余占用
                if row["planned_end"] > now:
                    end = row["planned_end"]
                    blocked_until = None
                else:
                    end = blocked_until = horizon
                start = row["actual_start"]
                start = max(0, start if start is not None else row["planned_start"])
                if start < end:
                    busy[row["resource"]].append((start, end))
                    if row["op_type"] == WASH:
                        busy[CREW].append((start, end))
                if row["op_type"] == TEST:
                    test_started.add(row["sample_id"])
                if row["op_type"] == MIX:
                    mix_started[row["sample_id"]] = (row, blocked_until)

        for intervals in busy.values():
            intervals.sort()

        samples = self._load_samples()
        inflight, pre_reasons = [], {}
        fresh_ids = []
        for sample in samples:
            sid = sample["sample_id"]
            if sid in test_done or sid in test_started:
                continue  # 检测已完成或已开工，不再排
            if sid in mix_done_end:
                release = mix_done_end[sid]
                latest_start = _latest_test_start(sample, release, horizon)
                if latest_start < now or release + sample["test_minutes"] > min(
                        sample["latest_finish"], horizon):
                    pre_reasons[sid] = "TEST_WINDOW_EXPIRED"
                else:
                    inflight.append({"sample": sample, "release": release})
            elif sid in mix_started:
                row, blocked_until = mix_started[sid]
                if blocked_until is not None:
                    # 到原计划完工点仍未报完工：相关资源按本班剩余占用，先不排
                    pre_reasons[sid] = "MIX_NOT_REPORTED_DONE"
                else:
                    inflight.append({"sample": sample,
                                     "release": row["planned_end"]})
            else:
                fresh_ids.append(sid)
        return {
            "mixer_ids": mixer_ids, "colors": colors, "busy": busy,
            "samples": samples, "washes": self._load_washes(),
            "inflight": inflight, "fresh_ids": fresh_ids,
            "pre_reasons": pre_reasons,
            "started_ops": [r for r in ops if r["status"] == STARTED]}

    # ---------------- 时钟 ----------------

    def tick(self, body):
        horizon = self._shift()
        now = (body or {}).get("now")
        with self.conn:
            now = self._advance_clock(now)
        return {"now": now, "horizon": horizon}

    # ---------------- 发布作业表 ----------------

    def publish(self, body):
        horizon = self._shift()
        body = body or {}
        now = body.get("now", self._now())
        self._advance_clock(now)
        with self.conn:
            base = self._build_base(now, horizon)
            if_ops, fresh_ops, placed_fresh, reasons = solve(
                now, horizon, base["mixer_ids"], base["samples"],
                base["washes"], base["busy"], base["colors"],
                base["inflight"], base["fresh_ids"])
            for sid, reason in base["pre_reasons"].items():
                reasons.setdefault(sid, reason)

            seq = self._meta_get("op_seq", 0)
            new_rows = []

            def next_id():
                nonlocal seq
                seq += 1
                return f"OP-{seq}"

            wash_id_by_key = {}
            # 先落清洗，便于混样挂 wash_op_id
            for op in fresh_ops:
                if op["op_type"] != WASH:
                    continue
                op_id = next_id()
                wash_id_by_key[(op["sample_id"], op["resource"])] = op_id
                payload = {"from_color": op["from_color"],
                           "to_color": op["to_color"], "resource_also": CREW}
                new_rows.append((op_id, op["sample_id"], WASH, op["resource"],
                                 op["start"], op["end"], None, None, PENDING, 0,
                                 json.dumps(payload, ensure_ascii=False)))
            version_ops = []
            for op in fresh_ops:
                if op["op_type"] == WASH:
                    op_id = wash_id_by_key[(op["sample_id"], op["resource"])]
                    v = {"op_id": op_id, "sample_id": op["sample_id"],
                         "op_type": WASH, "resource": op["resource"],
                         "resource_also": CREW, "start": op["start"],
                         "end": op["end"], "status": PENDING,
                         "actual_start": None, "actual_end": None,
                         "overdue": False, "carried": False,
                         "from_color": op["from_color"],
                         "to_color": op["to_color"]}
                elif op["op_type"] == MIX:
                    op_id = next_id()
                    wash_op_id = wash_id_by_key.get(op["wash_op_key"])
                    payload = {"color": op["color"], "wash_op_id": wash_op_id}
                    new_rows.append((op_id, op["sample_id"], MIX, op["resource"],
                                     op["start"], op["end"], None, None, PENDING, 0,
                                     json.dumps(payload, ensure_ascii=False)))
                    v = {"op_id": op_id, "sample_id": op["sample_id"],
                         "op_type": MIX, "resource": op["resource"],
                         "start": op["start"], "end": op["end"],
                         "status": PENDING, "actual_start": None,
                         "actual_end": None, "overdue": False,
                         "carried": False, "color": op["color"],
                         "wash_op_id": wash_op_id}
                else:
                    op_id = next_id()
                    payload = {"mix_end": op["mix_end"]}
                    new_rows.append((op_id, op["sample_id"], TEST, BENCH,
                                     op["start"], op["end"], None, None, PENDING, 0,
                                     json.dumps(payload, ensure_ascii=False)))
                    v = {"op_id": op_id, "sample_id": op["sample_id"],
                         "op_type": TEST, "resource": BENCH,
                         "start": op["start"], "end": op["end"],
                         "status": PENDING, "actual_start": None,
                         "actual_end": None, "overdue": False,
                         "carried": False, "mix_end": op["mix_end"]}
                version_ops.append(v)

            for op in if_ops:
                op_id = next_id()
                payload = {"mix_end": op["mix_end"]}
                new_rows.append((op_id, op["sample_id"], TEST, BENCH,
                                 op["start"], op["end"], None, None, PENDING, 0,
                                 json.dumps(payload, ensure_ascii=False)))
                version_ops.append({
                    "op_id": op_id, "sample_id": op["sample_id"],
                    "op_type": TEST, "resource": BENCH,
                    "start": op["start"], "end": op["end"],
                    "status": PENDING, "actual_start": None,
                    "actual_end": None, "overdue": False,
                    "carried": False, "mix_end": op["mix_end"]})

            # 在做工序沿用：同 op_id 带进新版作业表
            carried = []
            for row in base["started_ops"]:
                blocked_until = (horizon if row["planned_end"] <= now else None)
                v = self._op_view(row)
                v["carried"] = True
                v["blocked_until"] = blocked_until
                carried.append(v)
            version_ops = carried + sorted(
                version_ops, key=lambda v: (v["start"], v["op_id"]))

            # 未排进任一混样/检测的试样 = 排不进去（在制检测优先目标未拿到也在此列出）
            seen, unsched_clean = set(), []
            scheduled_ids = {v["sample_id"] for v in version_ops
                             if v["op_type"] in (MIX, TEST)}
            for sample in base["samples"]:
                sid = sample["sample_id"]
                if sid not in scheduled_ids and sid not in seen:
                    seen.add(sid)
                    unsched_clean.append(
                        {"sample_id": sid,
                         "reason": reasons.get(sid, "RESOURCE_CONTENTION")})

            for row_args in new_rows:
                self.conn.execute(
                    "INSERT INTO sc_operations(id,sample_id,op_type,resource,"
                    "planned_start,planned_end,actual_start,actual_end,status,"
                    "overdue,payload) VALUES(?,?,?,?,?,?,?,?,?,?,?)", row_args)
            self._meta_set("op_seq", seq)

            prev = self._active_version_row()
            prev_id = prev["version"] if prev else None
            if prev is not None:
                self.conn.execute(
                    "UPDATE sc_versions SET status=? WHERE version=?",
                    (SUPERSEDED, prev_id))
            version = f"V-{self._meta_get('version_seq', 0) + 1}"
            self._meta_set("version_seq", self._meta_get("version_seq", 0) + 1)
            inflight_count = len(if_ops)
            fresh_count = len(placed_fresh)
            payload = {
                "version": version, "published_at": now,
                "prev_version": prev_id,
                "operations": version_ops,
                "unscheduled": unsched_clean,
                "counts": {
                    "inflight_tests_scheduled": inflight_count,
                    "fresh_samples_scheduled": fresh_count,
                    "carried_operations": len(carried)}}
            self.conn.execute(
                "INSERT INTO sc_versions(version,published_at,status,payload)"
                " VALUES(?,?,?,?)",
                (version, now, ACTIVE, json.dumps(payload, ensure_ascii=False)))
            self._meta_set("active_version", version)
            return 201, payload

    # ---------------- 开工 / 完工 ----------------

    def _active_payload(self):
        row = self._active_version_row()
        if row is None:
            raise SchedError(409, "NO_ACTIVE_VERSION", "尚未发布作业表")
        return row, json.loads(row["payload"])

    def start_operation(self, op_id, body):
        now = (body or {}).get("now")
        if now is None:
            raise SchedError(400, "BAD_MINUTE", "开工须报告整数分钟 now")
        with self.conn:
            self._advance_clock(now)
            row, payload = self._active_payload()
            if row["status"] != ACTIVE:
                raise SchedError(
                    409, "VERSION_INVALID",
                    "当前作业表已失效（停用变更或完工偏离），请重新排班后再开工")
            if op_id not in {v["op_id"] for v in payload["operations"]}:
                raise SchedError(404, "OP_NOT_IN_ACTIVE_VERSION",
                                 f"工序 {op_id} 不在当前有效作业表中")
            op = self.conn.execute(
                "SELECT * FROM sc_operations WHERE id=?", (op_id,)).fetchone()
            if op is None:
                raise SchedError(404, "NO_SUCH_OPERATION", f"无工序 {op_id}")
            if op["status"] == STARTED:
                return self._op_view(op)  # 并发首达为准，重复开工幂等
            if op["status"] == DONE:
                return self._op_view(op)  # 已完工的重复请求同样幂等取回
            if now != op["planned_start"]:
                raise SchedError(
                    409, "BAD_START_TIME",
                    f"开工时刻须等于所排时刻 {op['planned_start']}，报告 {now}")
            data = json.loads(op["payload"])
            if op["op_type"] == MIX and data.get("wash_op_id"):
                w = self.conn.execute(
                    "SELECT status FROM sc_operations WHERE id=?",
                    (data["wash_op_id"],)).fetchone()
                if w is None or w["status"] != DONE:
                    raise SchedError(409, "PREDECESSOR_NOT_DONE",
                                     "混样前的清洗尚未完工")
            if op["op_type"] == TEST:
                # 同一试样历史版本里可能残留旧的 PENDING 混样行（已被新版替代），
                # 前序以“该试样最新一条混样工序”为准
                mix = self.conn.execute(
                    "SELECT status, actual_end FROM sc_operations"
                    " WHERE sample_id=? AND op_type=? ORDER BY rowid DESC LIMIT 1",
                    (op["sample_id"], MIX)).fetchone()
                if mix is None or mix["status"] != DONE:
                    raise SchedError(409, "PREDECESSOR_NOT_DONE",
                                     "检测前的混样尚未完工")
                if now < mix["actual_end"]:
                    raise SchedError(409, "PREDECESSOR_NOT_DONE",
                                     "检测不得早于混样实际完工时刻")
            self.conn.execute(
                "UPDATE sc_operations SET status=?, actual_start=? WHERE id=?",
                (STARTED, now, op_id))
            return self._op_view(self.conn.execute(
                "SELECT * FROM sc_operations WHERE id=?", (op_id,)).fetchone())

    def complete_operation(self, op_id, body):
        now = (body or {}).get("now")
        if now is None:
            raise SchedError(400, "BAD_MINUTE", "完工须报告整数分钟 now")
        with self.conn:
            self._advance_clock(now)
            op = self.conn.execute(
                "SELECT * FROM sc_operations WHERE id=?", (op_id,)).fetchone()
            if op is None:
                raise SchedError(404, "NO_SUCH_OPERATION", f"无工序 {op_id}")
            if op["status"] == DONE:
                view = self._op_view(op)  # 并发首达为准，重复完工幂等
                view["invalidated"] = False
                return view
            if op["status"] != STARTED:
                raise SchedError(409, "OP_NOT_STARTED",
                                 f"工序 {op_id} 尚未开工，不能完工")
            if now < op["actual_start"]:
                raise SchedError(409, "CLOCK_MOVED_BACK",
                                 "完工时刻不得早于实际开工时刻")
            overdue = 0
            if op["op_type"] == TEST:
                sample = self.conn.execute(
                    "SELECT latest_finish FROM sc_samples WHERE sample_id=?",
                    (op["sample_id"],)).fetchone()
                if now > sample["latest_finish"]:
                    overdue = 1  # 超期检测保留实际记录并标明
            payload = json.loads(op["payload"])
            if op["op_type"] == WASH:
                # 洗完机器即处于洗成的颜色，即使原定试样后来没做
                self.conn.execute(
                    "UPDATE sc_mixers SET color=? WHERE id=?",
                    (payload["to_color"], op["resource"]))
            self.conn.execute(
                "UPDATE sc_operations SET status=?, actual_end=?, overdue=?"
                " WHERE id=?", (DONE, now, overdue, op_id))
            invalidated = False
            if now != op["planned_end"]:
                invalidated = self._invalidate_active()
            view = self._op_view(self.conn.execute(
                "SELECT * FROM sc_operations WHERE id=?", (op_id,)).fetchone())
            view["invalidated"] = invalidated
            return view

    # ---------------- 查询 ----------------

    def list_versions(self):
        rows = self.conn.execute(
            "SELECT * FROM sc_versions ORDER BY rowid").fetchall()
        return [{"version": r["version"], "published_at": r["published_at"],
                 "status": r["status"],
                 **{k: v for k, v in json.loads(r["payload"]).items()
                    if k not in ("version", "published_at")}}
                for r in rows]

    def get_version(self, version):
        row = self.conn.execute(
            "SELECT * FROM sc_versions WHERE version=?", (version,)).fetchone()
        if row is None:
            raise SchedError(404, "NO_SUCH_VERSION", f"无作业表版本 {version!r}")
        payload = json.loads(row["payload"])
        payload["status"] = row["status"]
        return payload

    def list_operations(self):
        rows = self.conn.execute(
            "SELECT * FROM sc_operations ORDER BY rowid").fetchall()
        return [self._op_view(r) for r in rows]

    def get_operation(self, op_id):
        row = self.conn.execute(
            "SELECT * FROM sc_operations WHERE id=?", (op_id,)).fetchone()
        if row is None:
            raise SchedError(404, "NO_SUCH_OPERATION", f"无工序 {op_id}")
        return self._op_view(row)

    def state(self):
        horizon = self._meta_get("horizon")
        mixers = [dict(r) for r in self.conn.execute(
            "SELECT * FROM sc_mixers ORDER BY id")]
        washes = [dict(r) for r in self.conn.execute(
            "SELECT * FROM sc_washes ORDER BY from_color,to_color")]
        downtimes = [dict(r) for r in self.conn.execute(
            "SELECT * FROM sc_downtime ORDER BY id")]
        active = self._active_version_row()
        return {
            "horizon": horizon, "now": self._now(),
            "mixers": mixers, "samples": self._load_samples(),
            "washes": washes, "downtimes": downtimes,
            "active_version": (active["version"] if active else None),
            "active_version_status": (active["status"] if active else None),
            "operations": self.list_operations()}
