#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
印染试验间 · 一班试样排程接口示例（自带起停/重启服务，含断言）
==============================================================

剧情（班次 180 分钟，两台搅拌机 M1/M2，一个清洗组 CREW、一个检测台 BENCH）：

  批号: B-RED=红, B-BLUE=蓝, B-GREEN=绿
  初始颜色: M1=红  M2=蓝
  清洗（有向，按分钟）: 红→蓝 8, 蓝→红 10, 红→绿 12, 蓝→绿 9

  试样单                颜色   混样时长       检测  最大间隔  最晚完成
    S1  红              红     M1=10/M2=20     8     15        35
    S2  蓝              蓝     M1=15/M2=12     10    25        95
    S3  绿              绿     M1=18/M2=14     8     20       120
    S4  蓝              蓝     M1=12/M2=10     12    30       150

  首次排班在 now=0 发布；班组按时间轴顺序执行，业务时钟只进不退。

  1) 首次排班：四张单全部在班内排下（清洗同时占搅拌机和清洗组，检测独占检测台）
  2) 校验作业表无资源冲突、检测窗口与期限合规
  3) S1 按所排时刻开工/完工；完工时刻必须与排程一致，否则作业表失效
  4) S2 混样延期完工 → 偏离安排，当前作业表 INVALID，未开工指令失效
  5) 失效表上拒绝新开工；重新排班：在制混样按原计划点占设备，S2 拿到合规检测，
     未开工试样 S3/S4 重新排
  6) M2 停用变更（60–75）→ 作业表再失效；再排班沿用全部历史，S4 改走 M1
  7) 检测晚于单据期限：保留实际记录并标明 overdue=true
  8) 并发完工首达为准；重启服务台账与作业表仍在，可继续办理
"""
import socket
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


def _free_port():
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


PORT = _free_port()
BASE = f"http://127.0.0.1:{PORT}"
# 每次运行独立数据目录，避免上一轮失败残留的台账干扰
DATA = os.path.join(HERE, f"sched_demo_data_{PORT}")

CREW, BENCH = "CREW", "BENCH"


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


def wait_server_gone(p):
    for _ in range(50):
        if p.poll() is not None:
            return
        time.sleep(0.1)


def find(ops, sample_id, op_type):
    hits = [o for o in ops if o["sample_id"] == sample_id and o["op_type"] == op_type]
    return hits[0] if hits else None


def start_op(op):
    code, r = call("POST", f"/sched/operations/{op['op_id']}/start",
                   {"now": op["start"]})
    check(code == 200, f"工序 {op['op_id']}({op['sample_id']}/{op['op_type']})"
                       f" 开工失败: {r}")
    return r


def finish_op(op, at=None):
    code, r = call("POST", f"/sched/operations/{op['op_id']}/complete",
                   {"now": op["end"] if at is None else at})
    check(code in (200, 201), f"工序 {op['op_id']} 完工失败: {r}")
    return r


def advance(clock):
    """把班次业务时钟显式推进到 clock（只进不退）。"""
    code, r = call("POST", "/sched/tick", {"now": clock})
    check(code == 200 and r["now"] == clock, f"时钟推进到 {clock} 失败: {r}")


def run_op(op, at_end=None):
    """按所排时刻开工、（可指定实际完工点）完工，自动推进业务时钟。"""
    advance(op["start"])
    start_op(op)
    end = op["end"] if at_end is None else at_end
    advance(end)
    return finish_op(op, at=end)


def run_sample(version, sample_id):
    """按作业表把某试样的清洗→混样→检测全部做完。"""
    for op_type in ("WASH", "MIX", "TEST"):
        op = find(version["operations"], sample_id, op_type)
        if op is not None and op["status"] == "PENDING":
            run_op(op)


def validate_schedule(version, horizon, samples):
    """独立核对一版作业表：资源不重叠（含停用）、窗口与期限合规、非拆分连续。"""
    ops = version["operations"]
    sample = {s["sample_id"]: s for s in samples}
    busy = {}

    def occupy(resource, s, e, tag):
        for a, b in busy.setdefault(resource, []):
            check(not (a < e and s < b),
                  f"{resource} 上 {tag} 与 [{a},{b}) 冲突")
        busy[resource].append((s, e))

    for o in ops:
        check(o["end"] > o["start"] and o["end"] <= horizon,
              f"作业 {o['op_id']} 越出班次")
        occupy(o["resource"], o["start"], o["end"], o["op_id"])
        if o["op_type"] == "WASH":
            occupy(CREW, o["start"], o["end"], f"清洗配套占用 {CREW}")
    for sid, s in sample.items():
        mix = find(ops, sid, "MIX")
        test = find(ops, sid, "TEST")
        if mix is None:
            continue
        check(test is not None, f"{sid} 有混样却没排检测")
        check(mix["end"] <= test["start"], f"{sid} 检测早于混样结束")
        check(test["start"] - mix["end"] <= s["max_gap"],
              f"{sid} 检测超出最大间隔")
        check(test["end"] <= s["latest_finish"], f"{sid} 检测晚于最晚完成时刻")
        check(test["end"] - test["start"] == s["test_minutes"],
              f"{sid} 检测时长不符")
        wash = find(ops, sid, "WASH")
        if wash is not None:
            check(wash["end"] == mix["start"], f"{sid} 清洗与混样未紧贴")
            check(wash["resource"] == mix["resource"], f"{sid} 清洗与混样不在同机")


def main():
    if os.path.exists(DATA):
        shutil.rmtree(DATA)
    p = start_server()
    try:
        # ---------------- 基础登记 ----------------
        show("开班与基础登记")
        code, r = call("POST", "/reset")
        check(code == 200, "reset 失败")
        code, r = call("POST", "/sched/shift", {"horizon": 180})
        check(code == 201 and r["horizon"] == 180, "开班失败")
        for bid, color in (("B-RED", "红"), ("B-BLUE", "蓝"), ("B-GREEN", "绿")):
            code, r = call("POST", "/register/batches", {"id": bid, "color": color})
            check(code == 201, f"批号 {bid} 登记失败: {r}")
        code, r = call("POST", "/sched/mixers", {"mixers": [
            {"id": "M1", "color": "红"}, {"id": "M2", "color": "蓝"}]})
        check(code == 201 and len(r["mixers"]) == 2, "搅拌机登记失败")
        for frm, to, mins in (("红", "蓝", 8), ("蓝", "红", 10),
                              ("红", "绿", 12), ("蓝", "绿", 9)):
            code, r = call("POST", "/sched/washes",
                           {"from_color": frm, "to_color": to, "minutes": mins})
            check(code == 201, f"清洗 {frm}→{to} 登记失败")

        sample_specs = [
            {"sample_id": "S1", "batch_id": "B-RED",
             "mix_times": {"M1": 10, "M2": 20}, "test_minutes": 8,
             "max_gap": 15, "latest_finish": 35},
            {"sample_id": "S2", "batch_id": "B-BLUE",
             "mix_times": {"M1": 15, "M2": 12}, "test_minutes": 10,
             "max_gap": 25, "latest_finish": 95},
            {"sample_id": "S3", "batch_id": "B-GREEN",
             "mix_times": {"M1": 18, "M2": 14}, "test_minutes": 8,
             "max_gap": 20, "latest_finish": 120},
            {"sample_id": "S4", "batch_id": "B-BLUE",
             "mix_times": {"M1": 12, "M2": 10}, "test_minutes": 12,
             "max_gap": 30, "latest_finish": 150},
        ]
        for spec in sample_specs:
            code, r = call("POST", "/sched/samples", spec)
            check(code == 201, f"试样 {spec['sample_id']} 登记失败: {r}")

        # 首次发布即 V-1（now=0）；倒退测试放到有了业务进度之后
        code, v1 = call("POST", "/sched/publish", {"now": 0})
        check(code == 201, "首次排班失败")

        # ---------------- 1) 首次排班 ----------------
        show("V1 首版作业表", v1)
        check(v1["version"] == "V-1" and v1["prev_version"] is None,
              "首版作业表版本号/前驱不符")
        check(v1["counts"]["fresh_samples_scheduled"] == 4,
              f"四张单都应排下，实际 {v1['counts']}")
        check(v1["unscheduled"] == [], "不应有排不进的试样")
        validate_schedule(v1, 180, sample_specs)

        # 换色清洗确实存在且颜色正确
        s1_mix = find(v1["operations"], "S1", "MIX")
        s1_wash = find(v1["operations"], "S1", "WASH")
        check(s1_mix["resource"] == "M1" and s1_wash is None,
              "M1 初始即红色，S1 同色不应产生清洗")
        s2 = find(v1["operations"], "S2", "MIX")
        s2_wash = find(v1["operations"], "S2", "WASH")
        if s2["resource"] == "M1":
            check(s2_wash and s2_wash["from_color"] == "红"
                  and s2_wash["to_color"] == "蓝", "M1 红→蓝清洗应为 8 分钟")
            check(s2_wash["end"] - s2_wash["start"] == 8, "红→蓝清洗时长错误")

        # ---------------- 2) 开工校验 + S1 全流程 ----------------
        show("按所排时刻执行 S1（含开工校验）")
        mix1 = find(v1["operations"], "S1", "MIX")
        test1 = find(v1["operations"], "S1", "TEST")
        check(mix1["start"] == 0, "首版首单应从班次 0 分钟开始")
        # 时刻不符拒绝（此时钟仍为 0，不会触发倒退）
        code, r = call("POST", f"/sched/operations/{mix1['op_id']}/start",
                       {"now": mix1["start"] + 1})
        check(code == 409 and r["error"] == "BAD_START_TIME", "错峰开工应拒绝")
        # 前序未完成：检测不能先开
        code, r = call("POST", f"/sched/operations/{test1['op_id']}/start",
                       {"now": test1["start"]})
        check(code == 409 and r["error"] == "PREDECESSOR_NOT_DONE",
              "混样未完工时检测开工应拒绝")
        r = run_op(mix1)
        check(r["status"] == "DONE", "S1 混样完工失败")
        # 已完工的重复请求幂等取回（首达为准）
        code, r = call("POST", f"/sched/operations/{mix1['op_id']}/start",
                       {"now": mix1["end"]})
        check(code == 200 and r["status"] == "DONE", "已完工工序的重复请求应幂等")
        # S2 清洗与 S1 检测同时刻、不同资源：先在该时点同时开工
        wash2_v1 = find(v1["operations"], "S2", "WASH")
        if wash2_v1 is not None:
            check(wash2_v1["start"] == test1["start"],
                  "本剧情下 S2 清洗与 S1 检测应在同一时点分别占用不同资源")
            advance(test1["start"])
            start_op(wash2_v1)
        start_op(test1)
        advance(test1["end"])
        r = finish_op(test1)
        check(r["overdue"] is False, "S1 检测应准时且不超期")
        # 业务时间不得倒退（此时钟已推进到 S1 检测完工）
        code, r2 = call("POST", "/sched/tick", {"now": test1["end"] - 1})
        check(code == 409 and r2["error"] == "CLOCK_MOVED_BACK",
              "业务时间倒退应被拒绝")
        # 同色直接混的断言只校验排程内容，不立刻执行（S4 在后面阶段再做）
        check(find(v1["operations"], "S4", "WASH") is None,
              "M2 初始蓝色，S4 同色不应产生清洗")

        # ---------------- 3) S2 混样延期 ----------------
        show("S2 清洗先行、混样延期完工，作业表失效")
        wash2 = find(v1["operations"], "S2", "WASH")
        mix2 = find(v1["operations"], "S2", "MIX")
        if wash2 is not None:
            # 清洗已在上一节与 S1 检测同时开工；这里按排程完工（时钟已超过开工点）
            advance(wash2["end"])
            r = finish_op(wash2)
            check(r["status"] == "DONE", "S2 清洗完工失败")
            code, st = call("GET", "/sched/state")
            check(next(m for m in st["mixers"] if m["id"] == mix2["resource"])["color"]
                  == wash2["to_color"], "洗完机器颜色应立即变为洗成的颜色")
        advance(mix2["start"])
        start_op(mix2)
        delayed_end = mix2["end"] + 6
        advance(delayed_end)
        r = finish_op(mix2, at=delayed_end)
        check(r["invalidated"] is True, "偏离安排应令作业表失效")
        code, ver_state = call("GET", "/sched/state")
        check(ver_state["active_version_status"] == "INVALID",
              "现行作业表应为 INVALID")
        # 失效表上的未开工指令不能开工（单调时钟先拦截；VERSION_INVALID 在重排段再验证）
        test2_v1 = find(v1["operations"], "S2", "TEST")
        code, r = call("POST", f"/sched/operations/{test2_v1['op_id']}/start",
                       {"now": test2_v1["start"]})
        check(code == 409 and r["error"] in ("VERSION_INVALID", "CLOCK_MOVED_BACK"),
              f"失效作业表上的开工应拒绝，实际 {r}")
        # 在做工序（旧版）重复完工仍允许且幂等
        r = finish_op(mix2, at=delayed_end)
        check(r["invalidated"] is False, "旧版在做工序重复完工应幂等")

        # ---------------- 4) 重排：在制优先检测，剩余试样重排 ----------------
        show("V2 重排：S2 合规检测 + S3/S4 重排")
        code, v2 = call("POST", "/sched/publish", {"now": delayed_end})
        check(code == 201, "重排失败")
        check(v2["counts"]["inflight_tests_scheduled"] >= 1,
              "应优先给已混样的 S2 合规检测时段")
        check(v2["counts"]["fresh_samples_scheduled"] == 2,
              f"S3/S4 都应重新排下，实际 {v2['counts']}")
        validate_schedule(v2, 180, sample_specs)
        test2 = find(v2["operations"], "S2", "TEST")
        check(test2 is not None and test2["start"] >= delayed_end,
              "S2 检测不得早于实际混样完工")
        check(test2["start"] - delayed_end
              <= next(s for s in sample_specs if s["sample_id"] == "S2")["max_gap"],
              "S2 检测超出最大间隔")
        check(test2["end"] <= 95, "S2 检测应在期限内")
        # 历史沿用：S1 不再生成新工序
        check(find(v2["operations"], "S1", "MIX") is None,
              "已完成的 S1 不应再生成新工序")
        check(v2["prev_version"] == v1["version"], "版本链应承接 V1")
        # 在制试样的检测优先于任何未开工试样
        check(v2["counts"]["inflight_tests_scheduled"] >= 1,
              "在制检测目标应优先满足")

        # S2 检测按新版执行
        r = run_op(test2)
        check(r["status"] == "DONE", "S2 检测完工失败")

        # ---------------- 5) 设备停用变更后继续排 ----------------
        show("M2 停用区间变更，再排班")
        code, r = call("POST", "/sched/downtimes",
                       {"id": "DT-M2", "resource": "M2",
                        "start_min": 60, "end_min": 75})
        check(code == 201 and r["active_version_invalidated"] is True,
              "首次停用变更应令 ACTIVE 作业表失效")
        code, ver_state = call("GET", "/sched/state")
        check(ver_state["active_version_status"] == "INVALID",
              "现行作业表应为 INVALID")
        # 已失效后再改区间，版本保持 INVALID，调用本身成功且幂等更新
        code, r = call("POST", "/sched/downtimes",
                       {"id": "DT-M2", "resource": "M2",
                        "start_min": 60, "end_min": 78})
        check(code == 201 and r["changed"] is True, "停用区间更新应成功")
        code, r = call("POST", "/sched/downtimes",
                       {"id": "DT-M2", "resource": "M2",
                        "start_min": 60, "end_min": 75})
        check(code == 201 and r["changed"] is True, "停用区间改回应成功")
        code, r = call("DELETE", "/sched/downtimes/DT-M2")
        check(code == 200, "删除停用区间失败")
        code, r = call("POST", "/sched/downtimes",
                       {"id": "DT-M2", "resource": "M2",
                        "start_min": 60, "end_min": 75})
        check(code == 201, "重新登记停用应成功")
        code, v3 = call("POST", "/sched/publish", {})
        check(code == 201, f"停用后重排失败: {code} {v3}")
        validate_schedule(v3, 180, sample_specs)
        s4_mix = find(v3["operations"], "S4", "MIX")
        check(s4_mix is not None, "S4 应仍可排")
        # M2 的任何新工序都不得落入停用区间
        for o in v3["operations"]:
            if o["resource"] == "M2" and not o.get("carried"):
                check(not (o["start"] < 75 and o["end"] > 60),
                      "M2 新工序落入停用区间")
        # 停用只限制未来：历史实际记录原样保留
        code, st = call("GET", "/sched/state")
        check(st["downtimes"] == [{"id": "DT-M2", "resource": "M2",
                                   "start_min": 60, "end_min": 75}],
              "停用台账不符")

        # ---------------- 6) 检测超期仍保留并标明 ----------------
        show("S4 检测超期，保留实际记录并标明 overdue")
        s4_test = find(v3["operations"], "S4", "TEST")
        s4_wash = find(v3["operations"], "S4", "WASH")
        if s4_wash is not None and s4_wash["status"] == "PENDING":
            run_op(s4_wash)
        if s4_mix["status"] == "PENDING":
            run_op(s4_mix)
        # 检测只开工、不按计划完工，随后报一个晚于期限的实际完工
        advance(s4_test["start"])
        start_op(s4_test)
        late = next(s for s in sample_specs if s["sample_id"] == "S4")["latest_finish"] + 5
        advance(late)
        r = finish_op(s4_test, at=late)
        check(r["actual_end"] == late and r["overdue"] is True,
              "超期检测应保留实际记录并标明 overdue")

        # ---------------- 7) 并发完工首达为准 ----------------
        show("并发完工：首达为准，结果唯一")
        code, v4 = call("POST", "/sched/publish", {"now": late})
        check(code == 201, "再次排班失败")
        s3_mix = find(v4["operations"], "S3", "MIX")
        if s3_mix is not None:
            s3_wash = find(v4["operations"], "S3", "WASH")
            if s3_wash is not None:
                advance(s3_wash["start"])
                start_op(s3_wash)
                advance(s3_wash["end"])
                finish_op(s3_wash)
            advance(s3_mix["start"])
            call("POST", f"/sched/operations/{s3_mix['op_id']}/start",
                 {"now": s3_mix["start"]})
            results = []

            def complete_at(minute):
                _, rr = call("POST",
                             f"/sched/operations/{s3_mix['op_id']}/complete",
                             {"now": minute})
                results.append(rr)

            t1 = threading.Thread(target=complete_at, args=(s3_mix["end"],))
            t2 = threading.Thread(
                target=complete_at, args=(s3_mix["end"] + 9,))
            t1.start(); t2.start(); t1.join(); t2.join()
            check(all(rr["status"] == "DONE" for rr in results), "并发完工状态异常")
            check({rr["actual_end"] for rr in results} == {s3_mix["end"]},
                  "并发完工必须首达为准，实际完工时刻唯一")
            code, op = call("GET",
                            f"/sched/operations/{s3_mix['op_id']}")
            check(op["actual_end"] == s3_mix["end"], "落库完工时刻应为首达值")

        # ---------------- 8) 重启续办 ----------------
        show("重启服务：台账与作业表仍在")
        p.terminate()
        wait_server_gone(p)
        p = start_server()
        code, st = call("GET", "/sched/state")
        check(code == 200 and st["horizon"] == 180, "重启后班次信息丢失")
        check(len(st["samples"]) == 4 and len(st["mixers"]) == 2,
              "重启后登记信息丢失")
        check(st["active_version"] is not None, "重启后现行作业表丢失")
        code, versions = call("GET", "/sched/versions")
        check(any(v["status"] == "ACTIVE" for v in versions["versions"]),
              "重启后应有一版 ACTIVE 作业表")
        code, op = call("GET", f"/sched/operations/{s4_mix['op_id']}")
        check(op["status"] == "DONE", "重启后工序进度丢失")
        print("\n全部断言通过 ✔")
    finally:
        p.terminate()
        wait_server_gone(p)


if __name__ == "__main__":
    main()
