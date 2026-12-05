#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
装桶后质检放行与召回 · 可运行接口示例（自带起停/重启服务与断言）
================================================================

剧情（端口 8078，数据目录 qc_demo_data，每次运行清空重建）：

  管路台账先用既有接口造出三张“已核清正品罐入罐单”：
    IN-B 蓝浆 核清实送 8 单位（T-B）；IN-G 绿浆 6（T-G）；IN-R 红浆 3（T-R）。
  装桶登记（一桶一签一来源单，累计不超核清实送量）：
    蓝桶 B1..B4 各 2 单位（共 8）；绿桶 G1..G3 各 2（共 6）；红桶 R1..R3 各 1（共 3）。

  1) 质检默认待检：含不确定来源的出库先被 QC_NOT_RELEASED 拦截；逐单复验通过后才放行。
  2) 补签 RL-1：旧签 [B1,B2,G1,G2]（2 蓝 2 绿，装量均 2）→ 新签 [N1,N2,N3,N4]，
     候选是两个独立的 2×2 块，恰有 4 种同时满足的实物对应。
  3) OUT-1 一次出库 [N1,N2]：所有可行对应中两签来源都已是“通过”→ 整单出库并锁定。
     同单号重送同批（换序）取回原结果；换批 409；重复交付已出库签 409；旧签已退出在库 409。
  4) 链式补签 RL-2：RL-1 的新签 N3,N4 与原签 B4 组成在库旧签，换出 M1,M2,M3 → OUT-2。
     另有 OUT-3 出 [G3]。
  5) 质检员把来源单 IN-G 复验为“隔离”：
       OUT-1 受影响量 min=0 / max=4（N1,N2 各可能是绿桶，每桶 2 单位）；
       OUT-2 受影响量 min=0 / max=4（经 RL-2 链条）；OUT-3 固定 2。
     每个上下界都由一种完整对应取得（响应里带 min/max_witness，可重算核对）。
  6) 重启服务，台账与结论仍在；出库后补两条线索：
       PAIR  RL1: N3 确定相符 G1；GROUP_COUNT RL1: 选定 [N1,N2] 中恰有 1 桶来自 IN-G。
     对应被唯一确定：OUT-1 / OUT-2 的召回上下界都收敛到 2；历史出库事实（签/量/时间）不变。
     矛盾线索与不可满足补签一律 422 拒收且不落库；重复线索幂等。
  7) 复验把 IN-G 改回“通过”→ 召回归零；再改“隔离”→ 恢复 2。
  8) 红浆补签 RL-T + 并发：两个不同单号抢出同一只 T1 只有一个成功；
     同一单号三个并发重送 T2 都取回同一原结果；T2/T3 正常出库。
  9) 用独立的暴力枚举 oracle 对 /warehouse/state 全量核对每张出库单的 min/max。

运行：python3 qc_demo.py    （退出码非 0 即失败）
"""
import json
import os
import shutil
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
PORT = 8078
BASE = f"http://127.0.0.1:{PORT}"
DATA = os.path.join(HERE, "qc_demo_data")


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=10) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def show(title, obj=None):
    print(f"\n── {title} " + "─" * max(2, 64 - 2 * len(title)))
    if obj is not None:
        print(json.dumps(obj, ensure_ascii=False, indent=2))


def check(cond, msg):
    if not cond:
        print(f"\n*** 断言失败: {msg}")
        sys.exit(1)


def start_server():
    p = subprocess.Popen([sys.executable, os.path.join(HERE, "server.py"),
                          "--port", str(PORT), "--data-dir", DATA])
    for _ in range(60):
        try:
            code, _ = call("GET", "/")
            if code == 200:
                return p
        except Exception:
            pass
        time.sleep(0.1)
    print("服务启动失败")
    sys.exit(1)


def stop_server(p):
    p.terminate()
    try:
        p.wait(timeout=10)
    except subprocess.TimeoutExpired:
        p.kill()
        p.wait()


# ------------------------------------------------- 独立暴力 oracle（不依赖 server.solver）

def oracle_recall(state, outbound):
    """从 /warehouse/state 重建约束，逐事件回溯枚举全部实物对应，计算每张出库单的 min/max。

    与 server.py 的求解器相互独立：这里用最直白的排列回溯 + 血缘递归。
    返回 {outbound_id: {"min":int,"max":int,"affected":set(labels)}}。
    """
    labels = {l["label_id"]: l for l in state["labels"]}
    events = state["relabels"]
    qc = state.get("qc", {})
    clues_by_event = {}
    for c in state["clues"]:
        clues_by_event.setdefault(c["event_id"], []).append(c)

    def qconcl(src):
        return qc.get(src, "PENDING")

    all_worlds = []

    def enum_event(idx, src):
        if idx == len(events):
            all_worlds.append(dict(src))
            return
        ev = events[idx]
        eid = ev["event_id"]
        news, olds = ev["new_labels"], ev["old_labels"]
        cand = ev["candidates"]
        pair_match, pair_mismatch, counts = {}, {}, []
        for c in clues_by_event.get(eid, []):
            p = c["payload"]
            if c["clue_type"] == "PAIR":
                if p["relation"] == "MATCH":
                    pair_match[p["new_label"]] = p["old_label"]
                else:
                    pair_mismatch.setdefault(p["new_label"], set()).add(p["old_label"])
            else:
                counts.append((p["selected_new_labels"], p["source_order"], p["count"]))

        def domains_for(n):
            dom = [o for o in cand.get(n, []) if o in olds]
            if n in pair_match:
                dom = [pair_match[n]]
            dom = [o for o in dom if o not in pair_mismatch.get(n, set())]
            return dom

        assign, used = {}, set()

        def bt(j):
            if j == len(news):
                for sel, src_order, k in counts:
                    if sum(1 for n in sel if src.get(assign[n]) == src_order) != k:
                        return
                s2 = dict(src)
                for n, o in assign.items():
                    s2[n] = src[o]
                enum_event(idx + 1, s2)
                return
            n = news[j]
            for o in domains_for(n):
                if o in used:
                    continue
                assign[n] = o
                used.add(o)
                bt(j + 1)
                used.discard(o)
                del assign[n]

        bt(0)

    orig_src = {lid: l["source_order"] for lid, l in labels.items()
                if l["kind"] == "ORIG"}
    enum_event(0, dict(orig_src))

    result = {}
    for ob in outbound:
        vals, affected = [], set()
        for w in all_worlds:
            f = 0
            for ln in ob["lines"]:
                src = w.get(ln["label"], labels[ln["label"]]["source_order"])
                if qconcl(src) == "QUARANTINED":
                    f += ln["unit_qty"]
                    affected.add(ln["label"])
            vals.append(f)
        result[ob["outbound_id"]] = {"min": min(vals), "max": max(vals),
                                     "affected": affected, "worlds": len(all_worlds)}
    return result


def witness_recompute(recall_resp, qc_map, lines):
    """用响应给出的 min/max 见证世界重算受影响量，核对上下界确实可达。"""
    out = {}
    for key, bound_key in (("min_witness", "affected_units_min"),
                           ("max_witness", "affected_units_max")):
        w = recall_resp["recall"][key]
        total = 0
        for ln in lines:
            src = w["label_sources"][ln["label"]]
            if qc_map.get(src, "PENDING") == "QUARANTINED":
                total += ln["unit_qty"]
        out[key] = (total, recall_resp["recall"][bound_key])
    return out


def main():
    shutil.rmtree(DATA, ignore_errors=True)
    srv = start_server()
    try:
        # ---------- 0. 用既有管路后端造出三张已核清正品罐入罐单 ----------
        show("0. 搭建管路台账并核清三张正品罐入罐单（原管路/入罐历史照常）")
        for nid, kind in [("S-B", "supply"), ("S-G", "supply"), ("S-R", "supply"),
                          ("T-B", "tank"), ("T-G", "tank"), ("T-R", "tank")]:
            c, _ = call("POST", "/register/nodes", {"id": nid, "kind": kind})
            check(c == 201, f"登记节点 {nid}")
        for sid, frm, to, units in [
                ("P-B", "S-B", "T-B", ["蓝", "蓝"]),
                ("P-G", "S-G", "T-G", ["绿"]),
                ("P-R", "S-R", "T-R", ["红"])]:
            c, _ = call("POST", "/register/segments",
                        {"id": sid, "from": frm, "to": to, "units": units})
            check(c == 201, f"登记管段 {sid}")
        for bid, color in [("B-B", "蓝"), ("B-G", "绿"), ("B-R", "红")]:
            c, _ = call("POST", "/register/batches", {"id": bid, "color": color})
            check(c == 201, f"登记批号 {bid}")
        for tid, color in [("T-B", "蓝"), ("T-G", "绿"), ("T-R", "红")]:
            c, _ = call("POST", "/register/tanks",
                        {"node_id": tid, "accept": [color], "capacity": 50})
            check(c == 201, f"登记罐 {tid}")

        def make_source(order_id, batch, route, max_u, exec_u):
            c, r = call("POST", "/orders", {"order_id": order_id, "batch_id": batch,
                                            "route_nodes": route, "max_units": max_u})
            check(c == 201, f"开入罐单 {order_id}：{r}")
            c, r = call("POST", f"/field/instructions/{order_id}/execute",
                        {"units": exec_u})
            check(c == 200 and r["actual_units"] == exec_u, f"{order_id} 现场执行 {exec_u}")
            c, r = call("POST", f"/orders/{order_id}/reconcile")
            check(c == 200 and r["status"] == "SETTLED"
                  and r["actual_units"] == exec_u, f"{order_id} 核清实送 {exec_u}")
            return r

        make_source("IN-B", "B-B", ["S-B", "T-B"], 8, 8)   # 蓝 8
        make_source("IN-G", "B-G", ["S-G", "T-G"], 6, 6)   # 绿 6
        make_source("IN-R", "B-R", ["S-R", "T-R"], 3, 3)   # 红 3
        c, srcs = call("GET", "/warehouse/sources")
        show("   可装桶来源单（核清实送量）", srcs)
        check(c == 200 and len(srcs["sources"]) == 3, "应有 3 张来源入罐单")

        # ---------- 1. 装桶登记 ----------
        show("1. 装桶登记：未使用桶签 + 正整数单位量 + 一张来源入罐单")
        bottles = [("B1", 2, "IN-B"), ("B2", 2, "IN-B"), ("B3", 2, "IN-B"),
                   ("B4", 2, "IN-B"),
                   ("G1", 2, "IN-G"), ("G2", 2, "IN-G"), ("G3", 2, "IN-G"),
                   ("R1", 1, "IN-R"), ("R2", 1, "IN-R"), ("R3", 1, "IN-R")]
        for lid, q, src in bottles:
            c, r = call("POST", "/warehouse/bottlings",
                        {"label_id": lid, "unit_qty": q, "source_order": src})
            check(c == 201, f"装桶 {lid} q={q}<-{src}: {r}")
        c, r = call("POST", "/warehouse/bottlings",
                    {"label_id": "B1", "unit_qty": 1, "source_order": "IN-B"})
        check(c == 409 and r["error"] == "LABEL_EXISTS", "重复桶签应 409")
        c, r = call("POST", "/warehouse/bottlings",
                    {"label_id": "B-X", "unit_qty": 1, "source_order": "IN-B"})
        show("   同一入罐单累计超过核清实送量 → 拒收", r)
        check(c == 422 and r["error"] == "BOTTLING_CAP_EXCEEDED", "IN-B 装桶总量 8 已满")
        c, r = call("POST", "/warehouse/bottlings",
                    {"label_id": "G-X", "unit_qty": 2, "source_order": "IN-G"})
        check(c == 422 and r["error"] == "BOTTLING_CAP_EXCEEDED", "IN-G 装桶总量 6 已满")
        c, r = call("POST", "/warehouse/bottlings",
                    {"label_id": "BAD-Q", "unit_qty": 0, "source_order": "IN-B"})
        check(c == 400 and r["error"] == "BAD_UNIT_QTY", "单位量须为正整数")
        c, r = call("POST", "/warehouse/bottlings",
                    {"label_id": "NO-SRC", "unit_qty": 1, "source_order": "IN-NOPE"})
        check(c == 404 and r["error"] == "SOURCE_ORDER_NOT_FOUND", "来源单必须存在且已核清")
        c, srcs = call("GET", "/warehouse/sources")
        sb = [s for s in srcs["sources"] if s["source_order"] == "IN-B"][0]
        check(sb["bottled_units"] == 8 and sb["remaining_to_bottle"] == 0,
              "IN-B 装桶占用 8/8")

        # ---------- 2. 默认待检，出库被拦截；逐单放行 ----------
        show("2. 质检默认待检：出库放行判定")
        c, r = call("POST", "/warehouse/outbound",
                    {"outbound_id": "OUT-BLOCK1", "labels": ["B1"]})
        show("   来源 IN-B 尚未质检（默认待检）→ 整单拒发", r)
        check(c == 422 and r["error"] == "QC_NOT_RELEASED", "待检来源不能出库")
        c, r = call("POST", "/warehouse/qc",
                    {"source_order": "IN-B", "conclusion": "PASSED",
                     "note": "蓝浆批次核验通过"})
        check(c == 200 and r["conclusion"] == "PASSED", "IN-B 复验通过")
        c, r = call("POST", "/warehouse/outbound",
                    {"outbound_id": "OUT-BLOCK2", "labels": ["G1"]})
        check(c == 422 and r["error"] == "QC_NOT_RELEASED", "IN-G 仍待检")
        c, r = call("POST", "/warehouse/qc", {"source_order": "IN-G",
                                              "conclusion": "PASSED"})
        check(c == 200, "IN-G 通过")
        c, r = call("POST", "/warehouse/qc", {"source_order": "IN-R",
                                              "conclusion": "PASSED"})
        check(c == 200, "IN-R 通过")

        # ---------- 3. 补签 RL-1：两个独立 2×2 候选块，4 种可行对应 ----------
        show("3. 补签 RL-1：[B1,B2,G1,G2] → [N1..N4]，候选只给可能旧签")
        rl1 = {
            "event_id": "RL-1",
            "old_labels": ["B1", "B2", "G1", "G2"],
            "new_labels": ["N1", "N2", "N3", "N4"],
            "candidates": {
                "N1": ["B1", "G1"],   # 块 A：N1/N3 与 B1/G1
                "N3": ["G1", "B1"],
                "N2": ["B2", "G2"],   # 块 B：N2/N4 与 B2/G2
                "N4": ["G2", "B2"]},
        }
        c, r = call("POST", "/warehouse/relabels", rl1)
        show("   RL-1 登记成功（系统判定仍存在可行对应）", r)
        check(c == 201 and r["consistent"] is True, "RL-1 应登记成功")
        c, labs = call("GET", "/warehouse/labels")
        st = {l["label_id"]: l["status"] for l in labs["labels"]}
        check(all(st[x] == "RETIRED" for x in ("B1", "B2", "G1", "G2")),
              "RL-1 旧签应退出在库")
        check(all(st[x] == "ACTIVE" for x in ("N1", "N2", "N3", "N4")),
              "RL-1 新签应在库")
        check(all(l["unit_qty"] == 2 for l in labs["labels"]
                  if l["label_id"].startswith("N")), "新签继承组装量 2")
        # 不可满足的补签（Hall 失败：两只新签都只能对应同一只旧签）→ 拒收不落库
        c, r = call("POST", "/warehouse/relabels", {
            "event_id": "RL-BAD", "old_labels": ["B4", "G3"],
            "new_labels": ["X1", "X2"],
            "candidates": {"X1": ["B4"], "X2": ["B4"]}})
        show("   候选无任何双射 → 拒收", r)
        check(c == 422 and r["error"] == "CORRESPONDENCE_INCONSISTENT",
              "不可满足补签必须拒收")
        c, r = call("GET", "/warehouse/relabels")
        check(all(e["event_id"] != "RL-BAD" for e in r["relabels"]),
              "被拒收的补签不得落库")
        c, r = call("POST", "/warehouse/relabels",
                    {"old_labels": ["B1"], "new_labels": ["ZZ", "YY"],
                     "candidates": {"ZZ": ["B1"], "YY": ["B1"]}})
        check(c == 400 and r["error"] == "LABEL_COUNT_MISMATCH",
              "新旧签数量不等应 400 LABEL_COUNT_MISMATCH")

        # ---------- 4. OUT-1 整单出库 + 单号/重复交付语义 ----------
        show("4. OUT-1 一次提交 [N1,N2]：所有可行对应来源均已通过 → 出库锁定")
        c, out1 = call("POST", "/warehouse/outbound",
                        {"outbound_id": "OUT-1", "labels": ["N1", "N2"]})
        show("   OUT-1 出库结果（锁定签与数量）", out1)
        check(c == 201 and out1["status"] == "SHIPPED"
              and out1["total_units"] == 4
              and [ln["label"] for ln in out1["lines"]] == ["N1", "N2"],
              "OUT-1 应出库 2 桶×2=4 单位并锁定")
        out1_ts = out1["ts"]
        c, r = call("POST", "/warehouse/outbound",
                    {"outbound_id": "OUT-1", "labels": ["N2", "N1"]})  # 换序同批
        check(c == 200 and r["ts"] == out1_ts and r["total_units"] == 4,
              "同单号同批（换序）应取回原结果")
        c, r = call("POST", "/warehouse/outbound",
                    {"outbound_id": "OUT-1", "labels": ["N3"]})
        check(c == 409 and r["error"] == "OUTBOUND_ID_REUSED", "同单号换批应 409")
        c, r = call("POST", "/warehouse/outbound",
                    {"outbound_id": "OUT-DUP", "labels": ["N1"]})
        check(c == 409 and r["error"] == "BUCKET_ALREADY_DELIVERED",
              "同一桶签已交付不得重复交付")
        c, r = call("POST", "/warehouse/outbound",
                    {"outbound_id": "OUT-RETIRED", "labels": ["B1"]})
        check(c == 409 and r["error"] == "LABEL_NOT_IN_STOCK",
              "补签退出的旧签不能再出库")
        c, labs = call("GET", "/warehouse/labels")
        st = {l["label_id"]: l["status"] for l in labs["labels"]}
        check(st["N1"] == "DELIVERED" and st["N2"] == "DELIVERED", "N1/N2 已出库")

        # ---------- 5. 链式补签 RL-2：新签 N3,N4 参与下一次补签 ----------
        show("5. 链式补签 RL-2：旧签 [N3,N4,B4]（含上轮新签）→ 新签 [M1,M2,M3]")
        rl2 = {
            "event_id": "RL-2",
            "old_labels": ["N3", "N4", "B4"],
            "new_labels": ["M1", "M2", "M3"],
            "candidates": {
                "M1": ["N3", "B4"],
                "M2": ["N4", "B4"],
                "M3": ["N3", "N4"]},
        }
        c, r = call("POST", "/warehouse/relabels", rl2)
        show("   RL-2 登记成功（血缘跨两轮补签）", r)
        check(c == 201 and r["group_unit_qty"] == 2, "RL-2 应成功且组装量 2")
        c, labs = call("GET", "/warehouse/labels")
        st = {l["label_id"]: l["status"] for l in labs["labels"]}
        check(st["N3"] == "RETIRED" and st["N4"] == "RETIRED" and st["B4"] == "RETIRED",
              "RL-2 旧签退出")
        check(all(st[m] == "ACTIVE" for m in ("M1", "M2", "M3")), "M 签在库")

        c, out2 = call("POST", "/warehouse/outbound",
                       {"outbound_id": "OUT-2", "labels": ["M1", "M2", "M3"]})
        check(c == 201 and out2["total_units"] == 6, "OUT-2 出库 3×2=6")
        c, out3 = call("POST", "/warehouse/outbound",
                       {"outbound_id": "OUT-3", "labels": ["G3"]})
        check(c == 201 and out3["total_units"] == 2, "OUT-3 出库 G3×2")

        # ---------- 6. 质检员隔离 IN-G → 出库后追查召回上下界 ----------
        show("6. 质检员发现绿浆问题：IN-G 复验为隔离，按出库单追查召回")
        c, r = call("POST", "/warehouse/qc",
                    {"source_order": "IN-G", "conclusion": "QUARANTINED",
                     "note": "复验发现色浆异常，整来源隔离"})
        check(c == 200 and r["conclusion"] == "QUARANTINED", "IN-G 已隔离")

        def recall(oid):
            c, r = call("GET", f"/warehouse/recall/{oid}")
            check(c == 200, f"查召回 {oid}: {r}")
            return r

        rc1 = recall("OUT-1")
        r1 = rc1["recall"]
        show("   OUT-1 召回分析（补线索前：min=0 max=4）",
             {"affected_labels": r1["affected_labels"],
              "min": r1["affected_units_min"], "max": r1["affected_units_max"],
              "per_label": r1["per_label"]})
        check(r1["affected_units_min"] == 0 and r1["affected_units_max"] == 4,
              "OUT-1 受影响量应在 0..4 之间")
        check(set(r1["affected_labels"]) == {"N1", "N2"}, "N1/N2 都可能来自隔离单")
        qc_map = rc1["qc_conclusions"]
        for key, (got, bound) in witness_recompute(rc1, qc_map, rc1["lines"]).items():
            check(got == bound, f"{key} 见证重算 {got} 应等于界 {bound}（界须可达）")
        rc2 = recall("OUT-2")
        r2 = rc2["recall"]
        show("   OUT-2 召回分析（经 RL-1→RL-2 链条：min=0 max=4）",
             {"affected_labels": r2["affected_labels"],
              "min": r2["affected_units_min"], "max": r2["affected_units_max"]})
        check(r2["affected_units_min"] == 0 and r2["affected_units_max"] == 4,
              "OUT-2 跨链上下界应为 0..4")
        rc3 = recall("OUT-3")
        check(rc3["recall"]["affected_units_min"] == 2
              and rc3["recall"]["affected_units_max"] == 2
              and rc3["recall"]["affected_labels"] == ["G3"],
              "OUT-3 仅 G3 来自 IN-G，固定召回 2")
        c, allrc = call("GET", "/warehouse/recall")
        check(c == 200 and len(allrc["recalls"]) == 3, "召回总览应含 3 张出库单")

        # ---------- 7. 重启：台账/结论/出库事实持久 ----------
        show("7. 模拟服务重启（数据目录保留）")
        stop_server(srv)
        srv = start_server()
        c, rc1b = call("GET", "/warehouse/recall/OUT-1")
        check(c == 200 and rc1b["recall"]["affected_units_max"] == 4,
              "重启后 OUT-1 召回分析仍在")
        c, ob1 = call("GET", "/warehouse/outbound/OUT-1")
        check(ob1["ts"] == out1_ts and ob1["lines"] == out1["lines"],
              "重启后出库锁定的签与数量不变")

        # ---------- 8. 出库后补线索：上下界收敛 ----------
        show("8. 出库后补证：PAIR 相符线索 + GROUP_COUNT 计数线索")
        c, clue1 = call("POST", "/warehouse/clues", {
            "clue_id": "CL-PAIR-1", "clue_type": "PAIR", "event_id": "RL-1",
            "new_label": "N3", "old_label": "G1", "relation": "MATCH"})
        show("   线索①：RL-1 中 N3 确定与 G1 相符", clue1)
        check(c == 201, "PAIR 线索应登记成功")
        rc1 = recall("OUT-1")["recall"]
        rc2 = recall("OUT-2")["recall"]
        check(rc1["affected_units_min"] == 0 and rc1["affected_units_max"] == 2,
              "N3=G1 锁定块 A 后 N1 必为 B1，OUT-1 上界收敛到 2")
        check(rc2["affected_units_min"] == 2 and rc2["affected_units_max"] == 4,
              "OUT-2 经链条：N3 固定绿，N4 仍可能绿，下界 2 上界 4")
        show("   补 PAIR 后 OUT-1 / OUT-2 界",
             {"OUT-1": [rc1["affected_units_min"], rc1["affected_units_max"]],
              "OUT-2": [rc2["affected_units_min"], rc2["affected_units_max"]]})
        c, clue2 = call("POST", "/warehouse/clues", {
            "clue_id": "CL-COUNT-1", "clue_type": "GROUP_COUNT", "event_id": "RL-1",
            "selected_new_labels": ["N1", "N2"], "source_order": "IN-G", "count": 1})
        show("   线索②：RL-1 选定 [N1,N2] 中恰有 1 桶来自 IN-G", clue2)
        check(c == 201, "GROUP_COUNT 线索应登记成功")
        rc1 = recall("OUT-1")["recall"]
        rc2 = recall("OUT-2")["recall"]
        show("   两条线索后召回收敛（全部历史仅剩一种对应）",
             {"OUT-1": {"min": rc1["affected_units_min"], "max": rc1["affected_units_max"],
                        "witness": rc1["max_witness"]["label_sources"]},
              "OUT-2": {"min": rc2["affected_units_min"], "max": rc2["affected_units_max"],
                        "witness": rc2["max_witness"]["label_sources"]}})
        check(rc1["affected_units_min"] == 2 and rc1["affected_units_max"] == 2,
              "OUT-1 应收敛为恰好 2 单位（N2=G2）")
        check(rc2["affected_units_min"] == 2 and rc2["affected_units_max"] == 2,
              "OUT-2 经链条也收敛为恰好 2 单位（M 中恰一只绿桶）")
        # 重复线索幂等
        c, dup = call("POST", "/warehouse/clues", {
            "clue_id": "CL-PAIR-1", "clue_type": "PAIR", "event_id": "RL-1",
            "new_label": "N3", "old_label": "G1", "relation": "MATCH"})
        check(c == 200 and dup["clue_id"] == "CL-PAIR-1", "同 clue_id 重送取回原线索")
        # 矛盾线索（与已确定对应冲突）→ 拒收且不落库
        c, before_clues = call("GET", "/warehouse/clues")
        n_clues_before = len(before_clues["clues"])
        c, bad = call("POST", "/warehouse/clues", {
            "clue_id": "CL-BAD", "clue_type": "PAIR", "event_id": "RL-1",
            "new_label": "N4", "old_label": "G2", "relation": "MATCH"})
        show("   矛盾线索（N4 强配 G2，与计数线索冲突）→ 拒收", bad)
        check(c == 422 and bad["error"] == "CORRESPONDENCE_INCONSISTENT",
              "破坏全局可满足性的线索必须拒收")
        c, after_clues = call("GET", "/warehouse/clues")
        check(len(after_clues["clues"]) == n_clues_before
              and all(x["clue_id"] != "CL-BAD" for x in after_clues["clues"]),
              "被拒收线索不得落库")
        rc1_again = recall("OUT-1")["recall"]
        check(rc1_again["affected_units_min"] == 2 and rc1_again["affected_units_max"] == 2,
              "拒收矛盾线索后召回结果不变")
        # 历史交付事实保持原样
        c, ob1 = call("GET", "/warehouse/outbound/OUT-1")
        check(ob1["ts"] == out1_ts and ob1["labels"] == ["N1", "N2"]
              and ob1["total_units"] == 4, "补证后 OUT-1 交付事实原样锁定")

        # ---------- 9. 复验改变质检结论 → 召回随之改变 ----------
        show("9. 复验把 IN-G 改回通过 → 召回归零；再隔离 → 恢复")
        c, r = call("POST", "/warehouse/qc",
                    {"source_order": "IN-G", "conclusion": "PASSED",
                     "note": "复验复测合格，解除隔离"})
        check(c == 200, "IN-G 复验通过")
        for oid, expect in (("OUT-1", 0), ("OUT-2", 0), ("OUT-3", 0)):
            rr = recall(oid)["recall"]
            check(rr["affected_units_min"] == expect and rr["affected_units_max"] == expect,
                  f"{oid} 在 IN-G 通过后召回应为 0")
        c, r = call("POST", "/warehouse/qc",
                    {"source_order": "IN-G", "conclusion": "QUARANTINED",
                     "note": "再次复验仍异常，重新隔离"})
        check(c == 200, "IN-G 重新隔离")
        check(recall("OUT-1")["recall"]["affected_units_max"] == 2, "重新隔离后界恢复")

        # ---------- 10. 红浆补签 + 并发出库防护 ----------
        show("10. RL-T 红浆补签与并发出库：同一桶不得重复交付、同单号并发取回原结果")
        c, r = call("POST", "/warehouse/relabels", {
            "event_id": "RL-T", "old_labels": ["R1", "R2"],
            "new_labels": ["T1", "T2"],
            "candidates": {"T1": ["R1", "R2"], "T2": ["R1", "R2"]}})
        check(c == 201, "RL-T 登记成功")
        c, r = call("POST", "/warehouse/clues", {
            "clue_id": "CL-T1", "clue_type": "PAIR", "event_id": "RL-T",
            "new_label": "T1", "old_label": "R1", "relation": "MATCH"})
        check(c == 201, "RL-T 相符线索登记")
        # 矛盾线索测试（同一只旧签 R1 被两个新签强制）
        c, bad = call("POST", "/warehouse/clues", {
            "clue_id": "CL-T-BAD", "clue_type": "PAIR", "event_id": "RL-T",
            "new_label": "T2", "old_label": "R1", "relation": "MATCH"})
        check(c == 422 and bad["error"] == "CORRESPONDENCE_INCONSISTENT",
              "RL-T 矛盾线索应拒收")

        race_results = []

        def race(oid):
            race_results.append(call("POST", "/warehouse/outbound",
                                     {"outbound_id": oid, "labels": ["T1"]}))

        th = [threading.Thread(target=race, args=(f"OUT-RACE-{i}",)) for i in (1, 2)]
        for t in th:
            t.start()
        for t in th:
            t.join()
        codes = sorted(code for code, _ in race_results)
        show("   两个不同单号并发抢出 T1 的结果",
             [{"code": c, "error": r.get("error"), "outbound_id": r.get("outbound_id")}
              for c, r in race_results])
        check(codes == [201, 409], f"应恰好一个成功一个重复交付，实际 {codes}")
        check(any(r.get("error") == "BUCKET_ALREADY_DELIVERED"
                  for _, r in race_results), "败者应为 BUCKET_ALREADY_DELIVERED")

        same_results = []

        def same_send():
            same_results.append(call("POST", "/warehouse/outbound",
                                    {"outbound_id": "OUT-SAME", "labels": ["T2"]}))

        th = [threading.Thread(target=same_send) for _ in range(3)]
        for t in th:
            t.start()
        for t in th:
            t.join()
        show("   同一单号 OUT-SAME 三个并发重送 [T2]",
             [{"code": c, "outbound_id": r.get("outbound_id"), "ts": r.get("ts")}
              for c, r in same_results])
        check(all(c in (200, 201) for c, _ in same_results), "并发同单号都应成功取回/创建")
        ts_set = {r.get("ts") for _, r in same_results}
        check(len(ts_set) == 1, "同单号并发必须锁定同一条出库结果")
        c, r = call("POST", "/warehouse/outbound",
                    {"outbound_id": "OUT-R3", "labels": ["R3"]})
        check(c == 201 and r["total_units"] == 1, "R3 正常出库")

        # ---------- 11. 独立 oracle 全量核对 ----------
        show("11. 用独立暴力 oracle 核对 /warehouse/state 下每张出库单的 min/max")
        c, state = call("GET", "/warehouse/state")
        check(c == 200, "取仓库全量状态")
        c, obs = call("GET", "/warehouse/outbound")
        oracle = oracle_recall(state, obs["outbound"])
        all_ok = True
        for ob in obs["outbound"]:
            oid = ob["outbound_id"]
            c, rr = call("GET", f"/warehouse/recall/{oid}")
            srv_min, srv_max = rr["recall"]["affected_units_min"], \
                rr["recall"]["affected_units_max"]
            ora = oracle[oid]
            ok = (srv_min == ora["min"] and srv_max == ora["max"]
                  and set(rr["recall"]["affected_labels"]) == ora["affected"])
            all_ok &= ok
            print(f"   {oid:12s} server=[{srv_min},{srv_max}] "
                  f"oracle=[{ora['min']},{ora['max']}] worlds={ora['worlds']} "
                  f"affected={sorted(rr['recall']['affected_labels'])} "
                  f"{'OK' if ok else 'MISMATCH'}")
        check(all_ok, "服务器求解器的上下界与独立暴力枚举必须逐单一致")

        # ---------- 12. 拒单台账与接口示例 ----------
        c, rej = call("GET", "/warehouse/rejections")
        reasons = {x["reason"] for x in rej["rejections"]}
        show("12. 仓库环节拒因台账", sorted(reasons))
        for needed in ("QC_NOT_RELEASED", "OUTBOUND_ID_REUSED",
                       "BUCKET_ALREADY_DELIVERED", "LABEL_NOT_IN_STOCK",
                       "CORRESPONDENCE_INCONSISTENT", "BOTTLING_CAP_EXCEEDED"):
            check(needed in reasons, f"拒因 {needed} 应在册")
        c, final_state = call("GET", "/warehouse/state")
        show("   最终仓库台账摘要", {
            "labels_total": len(final_state["labels"]),
            "labels_by_status": {s: sum(1 for l in final_state["labels"]
                                         if l["status"] == s)
                                 for s in ("ACTIVE", "RETIRED", "DELIVERED")},
            "relabels": [e["event_id"] for e in final_state["relabels"]],
            "clues": [c["clue_id"] for c in final_state["clues"]],
            "outbound": [o["outbound_id"] for o in final_state["outbound"]],
            "qc": final_state["qc"]})

        print("""
接口示例（服务启动：python3 server.py --port 8070 --data-dir data）：

  # 装桶（来源单必须是已核清正品罐入罐单，累计量 <= 核清实送量）
  curl -s -X POST localhost:8070/warehouse/bottlings -H 'Content-Type: application/json' \\
    -d '{"label_id":"B1","unit_qty":2,"source_order":"IN-B"}'

  # 质检放行（按来源单；默认 PENDING，复验可改 PASSED/QUARANTINED）
  curl -s -X POST localhost:8070/warehouse/qc -H 'Content-Type: application/json' \\
    -d '{"source_order":"IN-B","conclusion":"PASSED"}'

  # 补签：旧签组 + 等量全新签 + 每张新签的候选旧签（登记即校验全局仍有可行对应）
  curl -s -X POST localhost:8070/warehouse/relabels -H 'Content-Type: application/json' \\
    -d '{"event_id":"RL-1","old_labels":["B1","G1"],"new_labels":["N1","N2"],
         "candidates":{"N1":["B1","G1"],"N2":["B1","G1"]}}'

  # 补线索（出库后也可以）：签对相符 / 选定新签中来自某来源单的恰有桶数
  curl -s -X POST localhost:8070/warehouse/clues -H 'Content-Type: application/json' \\
    -d '{"clue_type":"PAIR","event_id":"RL-1","new_label":"N1",
         "old_label":"B1","relation":"MATCH"}'
  curl -s -X POST localhost:8070/warehouse/clues -H 'Content-Type: application/json' \\
    -d '{"clue_type":"GROUP_COUNT","event_id":"RL-1",
         "selected_new_labels":["N1","N2"],"source_order":"IN-G","count":1}'

  # 整单出库（所有可行对应中每个拟出库桶来源都 PASSED 才成功；锁定签与数量）
  curl -s -X POST localhost:8070/warehouse/outbound -H 'Content-Type: application/json' \\
    -d '{"outbound_id":"OUT-1","labels":["N1","N2"]}'

  # 出库后追查召回：可能受隔离影响的签 + 受影响单位量 min/max（含可达见证）
  curl -s localhost:8070/warehouse/recall/OUT-1
  curl -s localhost:8070/warehouse/recall
""")
    finally:
        stop_server(srv)
    print("\n全部断言通过 ✔  装桶质检放行与召回演示完成")


if __name__ == "__main__":
    main()
