#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
印染试验间 · 小批色浆称量与补配接口示例（自带起停/重启服务，含断言）
======================================================================

原料先称到各工单工位、再分次倒进调配杯。本演示围绕“按实际已投的料算还要补多少”
和“一批料复验后为什么要改用别的批料或判定无法补配”两条主线，并附带：
化验含量复验后实投快照留痕、隔离批余料可退不可领、跨工单抢公共库存不超领、
请求号幂等（重送返原结果、改内容重用拒绝）、并发不重复入账、重启可续办。

浓度一律按整数毫克/克判定（区间闭区间，比较只走整数乘法，不做四舍五入）。
"""
import json
import os
import shutil
import socket
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


PORT = _free_port()
BASE = f"http://127.0.0.1:{PORT}"
DATA = os.path.join(HERE, f"batchweigh_demo_data_{PORT}")


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(BASE + path, data=data, method=method,
                                 headers={"Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=5) as r:
            return r.status, json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode())


def show(title, obj=None):
    print(f"\n── {title} " + "─" * max(2, 66 - 2 * len(title)))
    if obj is not None:
        print(json.dumps(obj, ensure_ascii=False, indent=2))


def check(cond, msg):
    if not cond:
        print(f"\n*** 断言失败: {msg}")
        sys.exit(1)


def start_server():
    p = subprocess.Popen([sys.executable, os.path.join(HERE, "server.py"),
                          "--port", str(PORT), "--data-dir", DATA])
    for _ in range(50):
        try:
            code, _ = call("GET", "/")
            if code == 200:
                return p
        except Exception:
            pass
        time.sleep(0.1)
    print("服务启动失败")
    sys.exit(1)


def wait_gone(p):
    for _ in range(50):
        if p.poll() is not None:
            return
        time.sleep(0.1)


def post(path, body, want=(200, 201)):
    code, r = call("POST", path, body)
    check(code in want, f"{path} 应成功，实际 {code} {r}")
    return r


def assay(bid, usable, ca, cb, note=None):
    body = {"usable": usable, "content_a_mg_per_g": ca,
            "content_b_mg_per_g": cb}
    if note:
        body["note"] = note
    return post(f"/batchweigh/batches/{bid}/assays", body)


def main():
    shutil.rmtree(DATA, ignore_errors=True)
    p = start_server()
    try:
        # ============================================================
        # 剧情一：分次实投后如何补配（W1，目标 100 克）
        # ============================================================
        show("剧情一 · 登记两批料与初始配料库存")
        post("/batchweigh/batches", {"batch_id": "P1", "initial_g": 200,
                                     "request_id": "req-p1"})
        post("/batchweigh/batches", {"batch_id": "P2", "initial_g": 200})
        # 化验：P1 甲20/乙80，P2 甲60/乙40（毫克/克，整数）
        assay("P1", True, 20, 80)
        assay("P2", True, 60, 40)

        show("开配料工单 W1：目标 100g，甲[30,50]、乙[50,70] 毫克/克，允许 P1/P2")
        post("/batchweigh/orders", {
            "order_id": "W1", "target_g": 100,
            "conc_a_lo": 30, "conc_a_hi": 50,
            "conc_b_lo": 50, "conc_b_hi": 70,
            "allowed_batches": ["P1", "P2"]})

        show("称量：把 P1 60g、P2 60g 从公共库存移到 W1 工位")
        post("/batchweigh/orders/W1/weigh",
             {"batch_id": "P1", "grams": 60, "request_id": "req-w1-p1"})
        post("/batchweigh/orders/W1/weigh", {"batch_id": "P2", "grams": 60})
        b = call("GET", "/batchweigh/batches/P1")[1]
        check(b["public_available_g"] == 140, "称走 60 后公共库存应剩 140")

        show("分次实投：先投 P1 30g、P2 20g（杯中 50g，未达标）")
        post("/batchweigh/orders/W1/charges", {"batch_id": "P1", "grams": 30})
        post("/batchweigh/orders/W1/charges", {"batch_id": "P2", "grams": 20})
        cup = call("GET", "/batchweigh/orders/W1")[1]["cup"]
        check(cup["actual_weight_g"] == 50, "杯中应 50 克")
        # 甲总量 = 30*20 + 20*60 = 1800 mg；乙 = 30*80 + 20*40 = 3200 mg
        check(cup["content_a_total_mg"] == 1800
              and cup["content_b_total_mg"] == 3200, "杯中成分总量记账错误")

        show("查询补配：还差 50g，要求补称总克数最少")
        plan = call("GET", "/batchweigh/orders/W1/replenish")[1]
        check(plan["feasible"] is True and plan["reason"] is None, "应存在补配方案")
        check(plan["weigh_total_g"] == 0, "工位现料足够时最优补称应为 0")
        invest = {e["batch_id"]: e for e in plan["plan"]}
        check(invest["P1"]["invest_g"] == 30
              and invest["P1"]["from_station_g"] == 30
              and invest["P1"]["from_public_g"] == 0, "P1 应全部用工位现料 30g")
        check(invest["P2"]["invest_g"] == 20
              and invest["P2"]["from_station_g"] == 20, "P2 应全部用工位现料 20g")
        # 投影成品：甲 1800+30*20+20*60=3600 → 36 毫克/克（在[30,50]内）；
        #          乙 3200+30*80+20*40=6400 → 64 毫克/克（在[50,70]内）
        check(plan["projected_cup"]["weight_g"] == 100
              and plan["projected_cup"]["content_a_total_mg"] == 3600
              and plan["projected_cup"]["content_b_total_mg"] == 6400,
              "投影成品重量/成分不正确")
        print("    方案：再投 P1 30g + P2 20g，全部来自工位现料，补称 0g；")
        print(f"    投影成品 100g，甲 {3600/100:g}、乙 {6400/100:g} 毫克/克，均合格")

        show("按方案补投；P2 工位还剩 20g，退回公共库存后才能完工")
        post("/batchweigh/orders/W1/charges", {"batch_id": "P1", "grams": 30})
        post("/batchweigh/orders/W1/charges", {"batch_id": "P2", "grams": 20})
        code, r = call("POST", "/batchweigh/orders/W1/complete", {})
        check(code == 422 and r["error"] == "BW_STATION_NOT_EMPTY",
              "工位有余料时不应允许完工")
        ret = post("/batchweigh/orders/W1/returns", {"batch_id": "P2", "grams": 20})
        check(ret["station_held_g"] == 0 and ret["public_available_g"] == 160,
              "退 20g 后 P2 公共库存应回到 160g")

        show("确认完工：实投达标、批号均可用、工位清空，冻结验收凭据")
        done = post("/batchweigh/orders/W1/complete", {"request_id": "req-done-w1"})
        ev = done["completion_evidence"]
        check(len(ev["charges"]) == 4 and ev["cup"]["target_weight_met"] is True
              and ev["cup"]["concentration_qualified"] is True, "验收凭据内容不完整")
        code, r = call("POST", "/batchweigh/orders/W1/weigh",
                       {"batch_id": "P1", "grams": 1})
        check(code == 409 and r["error"] == "BW_ORDER_CLOSED", "完工单不能再称投")
        # 同请求号重送完工 → 返回首次原始结果（不是 already_completed 分支）
        again = post("/batchweigh/orders/W1/complete", {"request_id": "req-done-w1"})
        check(again["completion_evidence"]["completed_ts"]
              == ev["completed_ts"], "同号重放完工应返回冻结的原凭据")

        # ============================================================
        # 剧情二：复验后改用别的批料 / 判定无法补配
        # ============================================================
        show("剧情二 · W2 只用 P2，投 20g 后 P2 复验为不可用 → 工单受阻")
        post("/batchweigh/orders", {
            "order_id": "W2", "target_g": 60,
            "conc_a_lo": 55, "conc_a_hi": 65,
            "conc_b_lo": 35, "conc_b_hi": 45,
            "allowed_batches": ["P2"]})
        post("/batchweigh/orders/W2/weigh", {"batch_id": "P2", "grams": 20})
        post("/batchweigh/orders/W2/charges", {"batch_id": "P2", "grams": 20})
        quar = assay("P2", False, 0, 0, note="复验不合格")
        check(quar["assay_status"] == "QUARANTINED", "P2 应进入永久隔离")

        rep2 = call("GET", "/batchweigh/orders/W2/replenish")[1]
        check(rep2["blocked"] is True
              and rep2["reason"] == "BLOCKED_BY_QUARANTINED_CHARGE"
              and rep2["feasible"] is None, "已投批号不可用应标为受阻而非给方案")
        check(rep2["blocked_batches"][0]["batch_id"] == "P2", "受阻批号应点名 P2")
        # 两种受阻情况下都能继续看实投与余料
        w2 = call("GET", "/batchweigh/orders/W2")[1]
        check(len(w2["charges"]) == 1 and w2["charges"][0]["grams"] == 20,
              "受阻后实投明细仍可查")
        # 隔离后禁止称量/投料，完工也被拒
        for path, body in (("/batchweigh/orders/W2/weigh",
                            {"batch_id": "P2", "grams": 1}),
                           ("/batchweigh/orders/W2/charges",
                            {"batch_id": "P2", "grams": 1})):
            code, r = call("POST", path, body)
            check(code == 409 and r["error"] in
                  ("BW_BATCH_QUARANTINED", "BW_BATCH_NOT_USABLE"),
                  f"{path} 对隔离批应拒绝")
        code, r = call("POST", "/batchweigh/orders/W2/complete", {})
        check(code == 422 and r["error"] == "BW_COMPLETION_BATCH_UNUSABLE",
              "实投批号不可用不能完工")
        # 隔离不可撤销：再化验成可用也拒绝
        code, r = call("POST", "/batchweigh/batches/P2/assays",
                       {"usable": True, "content_a_mg_per_g": 60,
                        "content_b_mg_per_g": 40})
        check(code == 409 and r["error"] == "BW_BATCH_QUARANTINED",
              "隔离状态应不可撤销")

        show("改用别的批料：W3 允许 P1+P2，P2 隔离后方案只走 P1（仍达标）")
        post("/batchweigh/orders", {
            "order_id": "W3", "target_g": 50,
            "conc_a_lo": 15, "conc_a_hi": 25,
            "conc_b_lo": 75, "conc_b_hi": 85,
            "allowed_batches": ["P1", "P2"]})
        post("/batchweigh/orders/W3/weigh", {"batch_id": "P1", "grams": 50})
        rep3 = call("GET", "/batchweigh/orders/W3/replenish")[1]
        check(rep3["feasible"] is True, "存在仅用 P1 的达标方案")
        check([e["batch_id"] for e in rep3["plan"]] == ["P1"], "方案不得再用隔离批 P2")
        check(rep3["plan"][0]["invest_g"] == 50
              and rep3["weigh_total_g"] == 0, "应用工位现料 50g、补称 0")

        show("无法补配：W4 只允许隔离批 P2，没有任何可领批号")
        post("/batchweigh/orders", {
            "order_id": "W4", "target_g": 40,
            "conc_a_lo": 50, "conc_a_hi": 70,
            "conc_b_lo": 30, "conc_b_hi": 50,
            "allowed_batches": ["P2"]})
        rep4 = call("GET", "/batchweigh/orders/W4/replenish")[1]
        check(rep4["feasible"] is False
              and rep4["reason"] == "NO_REPLENISH_PLAN"
              and rep4["plan"] is None, "无可达标的批号应明确无法补配")
        check(len(call("GET", "/batchweigh/orders/W4")[1]["charges"]) == 0,
              "无法补配时仍可查（空）实投与余料")

        # ============================================================
        # 附加一：化验含量复验后，每次实投按当时化验留快照
        # ============================================================
        show("附加 · 化验含量变动：W6 两次实投各自锁定当时含量，补配按新化验算")
        post("/batchweigh/batches", {"batch_id": "P5", "initial_g": 100})
        assay("P5", True, 30, 70)
        post("/batchweigh/orders", {
            "order_id": "W6", "target_g": 40,
            "conc_a_lo": 20, "conc_a_hi": 60,
            "conc_b_lo": 40, "conc_b_hi": 80,
            "allowed_batches": ["P5"]})
        post("/batchweigh/orders/W6/weigh", {"batch_id": "P5", "grams": 40})
        post("/batchweigh/orders/W6/charges", {"batch_id": "P5", "grams": 10})
        assay("P5", True, 50, 50, note="复验含量变动，仍可用")
        post("/batchweigh/orders/W6/charges", {"batch_id": "P5", "grams": 10})
        charges = call("GET", "/batchweigh/orders/W6")[1]["charges"]
        check([c["content_a_mg_per_g_at_charge"] for c in charges] == [30, 50],
              "两次实投应保留各自当时的化验含量")
        rep6 = call("GET", "/batchweigh/orders/W6/replenish")[1]
        # 剩余 20g 按新化验 50/50；甲总量 300+500+20*50=1800 → 45 毫克/克
        check(rep6["feasible"] is True
              and rep6["projected_cup"]["content_a_total_mg"] == 1800,
              "补配必须按当前化验计算，已投部分保留旧快照")

        # ============================================================
        # 附加二：隔离批工位余料可退库，但这批库存不可再领用
        # ============================================================
        show("附加 · 隔离批的工位余料仍可退库，退回后也不能再称")
        post("/batchweigh/batches", {"batch_id": "P4", "initial_g": 80})
        assay("P4", True, 10, 90)
        post("/batchweigh/orders", {
            "order_id": "W5", "target_g": 30,
            "conc_a_lo": 5, "conc_a_hi": 15,
            "conc_b_lo": 85, "conc_b_hi": 95,
            "allowed_batches": ["P4"]})
        post("/batchweigh/orders/W5/weigh", {"batch_id": "P4", "grams": 30})
        assay("P4", False, 0, 0)
        ret = post("/batchweigh/orders/W5/returns", {"batch_id": "P4", "grams": 30})
        check(ret["public_available_g"] == 80, "退回后公共库存数字恢复但该批不可领")
        code, r = call("POST", "/batchweigh/orders/W5/weigh",
                       {"batch_id": "P4", "grams": 1})
        check(code == 409 and r["error"] == "BW_BATCH_QUARANTINED",
              "隔离批退回后仍禁止再领用")

        # ============================================================
        # 附加三：请求号幂等 + 跨工单并发抢料不超领
        # ============================================================
        show("附加 · 请求号：重送同内容返原结果，改内容重用拒绝")
        code, r = call("POST", "/batchweigh/batches",
                       {"batch_id": "PX", "initial_g": 9, "request_id": "req-p1"})
        check(code == 409 and r["error"] == "BW_REQUEST_ID_REUSED",
              "同请求号改内容应拒绝")
        replay = post("/batchweigh/batches",
                      {"batch_id": "P1", "initial_g": 200, "request_id": "req-p1"})
        check(replay["batch_id"] == "P1", "同号同内容应回放首次结果")

        show("附加 · 并发：公共库存 100g，两工单各抢 60g，只成功一笔")
        post("/batchweigh/batches", {"batch_id": "P6", "initial_g": 100})
        assay("P6", True, 40, 60)
        for oid in ("CA", "CB"):
            post("/batchweigh/orders", {
                "order_id": oid, "target_g": 60,
                "conc_a_lo": 30, "conc_a_hi": 50,
                "conc_b_lo": 50, "conc_b_hi": 70,
                "allowed_batches": ["P6"]})
        results = []

        def grab(oid, rid):
            results.append(call(
                "POST", f"/batchweigh/orders/{oid}/weigh",
                {"batch_id": "P6", "grams": 60, "request_id": rid}))

        ts = [threading.Thread(target=grab, args=("CA", "g-a")),
              threading.Thread(target=grab, args=("CB", "g-b"))]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        check(sorted(c for c, _ in results) == [200, 409], "并发抢料应一成一拒")
        p6 = call("GET", "/batchweigh/batches/P6")[1]
        check(p6["weighed_out_g"] == 60 and p6["public_available_g"] == 40,
              "并发下不得超领")

        # 同请求号并发重放：只入账一次
        dup = []

        def replay_weigh():
            dup.append(call("POST", "/batchweigh/orders/CA/weigh",
                            {"batch_id": "P6", "grams": 10, "request_id": "dup"}))

        ts = [threading.Thread(target=replay_weigh),
              threading.Thread(target=replay_weigh)]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        check(all(c == 200 for c, _ in dup), "同号并发重放都应返回原结果")
        held = sum(s["held_g"] for s in
                   call("GET", "/batchweigh/orders/CA")[1]["station"])
        check(held == 70, "同号重放不得重复入账（60+10=70）")

        # ============================================================
        # 附加四：重启续办（台账与幂等记录都在）
        # ============================================================
        show("重启服务：台账、冻结凭据、请求号记录均保留")
        p.terminate()
        wait_gone(p)
        p = start_server()
        check(call("GET", "/batchweigh/orders/W1")[1]["status"] == "COMPLETED",
              "重启后完工状态丢失")
        check(call("GET", "/batchweigh/orders/W2")[1]["blocked"] is True,
              "重启后受阻标记丢失")
        check(call("GET", "/batchweigh/batches/P6")[1]["public_available_g"] == 30,
              "重启后公共库存丢失")  # CA 已占 70（60+10），100-70=30
        cross = post("/batchweigh/orders/CA/weigh",
                     {"batch_id": "P6", "grams": 10, "request_id": "dup"})
        check(cross["station_held_g"] == 70, "跨重启同号重放仍不得重复入账")
        print("\n全部断言通过 ✔")
    finally:
        p.terminate()
        wait_gone(p)


if __name__ == "__main__":
    main()
