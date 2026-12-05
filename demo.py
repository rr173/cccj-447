#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
用法小例：先向废液口冲洗，再复用共享管段送正品；含现场回包丢失只送一部分的情形。

  拓扑                                   初始管内色浆（出口→入口）
    S1 ──P1──▶ J ──P2──▶ T1(只收蓝, 容量8)   P1=[红,红,红]  P2=[蓝,蓝]
               │                             P3=[红,红]
               └──P3──▶ W(废液口, 不限容量)    P4=[绿]        P5=[绿]
    S2 ──P4──▶ T2(只收绿, 容量5)
    S2 ──P5──▶ W
  批号: B1=红  B2=蓝  B3=绿

剧情：
  1) 直接给 T1 开 4 单位蓝单 → 被拒（P1 里残留的红会在第 3 单位起进罐）
  2) 先向废液口冲洗：ORD-1 沿 S1→J→W 送 3 单位蓝，把共享管段 P1 冲成全蓝
  3) 复用共享管段送正品：ORD-2 沿 S1→J→T1 开 4 单位蓝单
  4) 现场只送到 2 就停了，且回包丢失（开单端不核清就不知道实送量）
  5) 涉及 P1 的新单 ORD-3 被拒；互不相交的管路+不同罐的 ORD-4 照常办理
  6) 现场重送同一指令改不了已确定的实送量 2
  7) 重启服务后查回未决结果，按实送 2 落账；重复核清不重复落账
  8) 重试 ORD-3 → 开单 → 现场未执行即取消 → 按 0 落账
  9) 共用废液口不算冲突：ORD-5 / ORD-6 同时处于待核清
 10) 按单号重送同一内容取回原单；改内容重用单号被拒
 11) 并发提交不同结果防护（ORD-7）
 12) 查账：各罐实收批号数量、拒单原因、每单实送结果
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
PORT = 8077
BASE = f"http://127.0.0.1:{PORT}"
DATA = os.path.join(HERE, "demo_data")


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


def stop_server(p):
    p.terminate()
    p.wait()


def main():
    shutil.rmtree(DATA, ignore_errors=True)
    srv = start_server()
    try:
        # ---------- 0. 初始登记 ----------
        show("0. 初始登记：节点 / 管段(出口→入口色序) / 批号 / 罐")
        for nid, kind in [("S1", "supply"), ("S2", "supply"), ("J", "junction"),
                          ("T1", "tank"), ("T2", "tank"), ("W", "waste")]:
            c, _ = call("POST", "/register/nodes", {"id": nid, "kind": kind})
            check(c == 201, f"登记节点 {nid}")
        for sid, frm, to, units in [("P1", "S1", "J", ["红", "红", "红"]),
                                    ("P2", "J", "T1", ["蓝", "蓝"]),
                                    ("P3", "J", "W", ["红", "红"]),
                                    ("P4", "S2", "T2", ["绿"]),
                                    ("P5", "S2", "W", ["绿"])]:
            c, _ = call("POST", "/register/segments",
                        {"id": sid, "from": frm, "to": to, "units": units})
            check(c == 201, f"登记管段 {sid}")
        for bid, color in [("B1", "红"), ("B2", "蓝"), ("B3", "绿")]:
            c, _ = call("POST", "/register/batches", {"id": bid, "color": color})
            check(c == 201, f"登记批号 {bid}")
        c, _ = call("POST", "/register/tanks",
                    {"node_id": "T1", "accept": ["蓝"], "capacity": 8})
        check(c == 201, "登记罐 T1")
        c, _ = call("POST", "/register/tanks",
                    {"node_id": "T2", "accept": ["绿"], "capacity": 5})
        check(c == 201, "登记罐 T2")
        c, st = call("GET", "/state?side=verified")
        show("登记后的已核实状态", st)

        # ---------- 1. 直接送正品被拒 ----------
        c, r = call("POST", "/orders", {"order_id": "ORD-0", "batch_id": "B2",
                                        "route_nodes": ["S1", "J", "T1"],
                                        "max_units": 4})
        show("1. 不冲洗直接开 4 单位蓝单到 T1 → 被拒", r)
        check(c == 422 and r["error"] == "COLOR_NOT_ACCEPTED", "ORD-0 应因颜色被拒")

        # ---------- 2. 先向废液口冲洗 ----------
        c, r = call("POST", "/orders", {"order_id": "ORD-1", "batch_id": "B2",
                                        "route_nodes": ["S1", "J", "W"],
                                        "max_units": 3})
        show("2. 开冲洗单 ORD-1（S1→J→W，最多 3 单位）", r)
        check(c == 201, "ORD-1 应开单成功")
        c, r = call("POST", "/field/instructions/ORD-1/execute", {"units": 3})
        check(c == 200 and r["actual_units"] == 3, "ORD-1 现场完整执行")
        c, r = call("POST", "/orders/ORD-1/reconcile")
        show("   ORD-1 执行 3 单位并核清", r)
        check(c == 200 and r["status"] == "SETTLED" and r["actual_units"] == 3,
              "ORD-1 应按 3 落账")
        c, st = call("GET", "/state?side=verified")
        check(st["segments"]["P1"]["units_outlet_to_inlet"] == ["蓝", "蓝", "蓝"],
              "冲洗后 P1 应全蓝")
        check(st["segments"]["P3"]["units_outlet_to_inlet"] == ["红", "红"],
              "P3 内仍是红（P1 顶出来的红留在段内）")
        show("   冲洗后已核实管段状态", st["segments"])

        # ---------- 3. 复用共享管段送正品 ----------
        c, r = call("POST", "/orders", {"order_id": "ORD-2", "batch_id": "B2",
                                        "route_nodes": ["S1", "J", "T1"],
                                        "max_units": 4})
        show("3. 复用共享管段 P1 开正品单 ORD-2（S1→J→T1，最多 4 单位）", r)
        check(c == 201, "冲洗后 ORD-2 应开单成功")

        # ---------- 4. 现场只送一部分，回包丢失 ----------
        c, r = call("POST", "/field/instructions/ORD-2/execute", {"units": 2})
        show("4. 现场只送到 2 单位就停了（回包丢失，开单端暂不核清）", r)
        check(c == 200 and r["actual_units"] == 2, "ORD-2 现场实送 2")
        c, r = call("GET", "/orders/ORD-2")
        show("   开单端视角：仍待核清，但可查到现场已确定实送 2", r)
        check(r["status"] == "PENDING" and r["field"]["actual_units"] == 2,
              "ORD-2 应待核清且现场实送 2")

        # ---------- 5. 冲突拦截与放行 ----------
        c, r = call("POST", "/orders", {"order_id": "ORD-3", "batch_id": "B2",
                                        "route_nodes": ["S1", "J", "W"],
                                        "max_units": 1})
        show("5. ORD-2 未核清，涉及 P1 的新单 ORD-3 → 被拒", r)
        check(c == 422 and r["error"] == "UNVERIFIED_ORDER_CONFLICT",
              "ORD-3 应因未核清冲突被拒")
        c, r = call("POST", "/orders", {"order_id": "ORD-4", "batch_id": "B3",
                                        "route_nodes": ["S2", "T2"],
                                        "max_units": 1})
        show("   互不相交的管路+不同正品罐：ORD-4 照常办理", r)
        check(c == 201, "ORD-4 应开单成功")
        call("POST", "/field/instructions/ORD-4/execute", {"units": 1})
        c, r = call("POST", "/orders/ORD-4/reconcile")
        check(c == 200 and r["actual_units"] == 1, "ORD-4 应按 1 落账")

        # ---------- 6. 现场重送不能改变已确定的实送量 ----------
        c, r = call("POST", "/field/instructions/ORD-2/execute", {"units": 4})
        show("6. 现场把 ORD-2 重送成 4 单位 → 不生效，仍为 2", r)
        check(c == 200 and r["actual_units"] == 2, "实送量已确定，重送不应改变")

        # ---------- 7. 重启后查回未决结果并落账 ----------
        show("7. 模拟服务重启（数据目录保留），查回未决结果")
        stop_server(srv)
        srv = start_server()
        c, r = call("GET", "/orders/ORD-2")
        check(r["status"] == "PENDING" and r["field"]["actual_units"] == 2,
              "重启后 ORD-2 仍待核清、现场结果可查回")
        c, r = call("POST", "/reconcile-all")
        show("   reconcile-all：按实送量落账", r)
        ord2 = [x for x in r["results"] if x.get("order_id") == "ORD-2"][0]
        check(ord2["status"] == "SETTLED" and ord2["actual_units"] == 2,
              "ORD-2 应按实送 2 落账")
        c, r = call("POST", "/orders/ORD-2/reconcile")
        check(c == 200 and r["actual_units"] == 2, "重复核清应幂等")
        c, st = call("GET", "/state?side=verified")
        check(st["tanks"]["T1"]["received"] == {"B2": 2}
              and st["tanks"]["T1"]["remaining"] == 6,
              "T1 已核实实收 B2×2、余 6，重复核清不重复落账")
        show("   核清后已核实罐台账（T1 实收 B2×2，余 6）", st["tanks"])

        # ---------- 8. 重试 ORD-3 → 开单 → 未执行即取消 ----------
        c, r = call("POST", "/orders", {"order_id": "ORD-3", "batch_id": "B2",
                                        "route_nodes": ["S1", "J", "W"],
                                        "max_units": 1})
        show("8. ORD-2 已核清，重试 ORD-3 → 开单成功", r)
        check(c == 201, "核清后 ORD-3 应开单成功")
        c, r = call("POST", "/field/instructions/ORD-3/cancel")
        check(c == 200 and r["actual_units"] == 0, "ORD-3 未执行即取消")
        c, r = call("POST", "/orders/ORD-3/reconcile")
        show("   现场取消（相当于 0），按 0 落账", r)
        check(c == 200 and r["actual_units"] == 0, "ORD-3 应按 0 落账")

        # ---------- 9. 共用废液口不算冲突 ----------
        c, r = call("POST", "/orders", {"order_id": "ORD-5", "batch_id": "B3",
                                        "route_nodes": ["S2", "W"], "max_units": 1})
        check(c == 201, "ORD-5 应开单成功")
        c, r = call("POST", "/orders", {"order_id": "ORD-6", "batch_id": "B2",
                                        "route_nodes": ["S1", "J", "W"],
                                        "max_units": 2})
        show("9. ORD-5 未核清时 ORD-6 仍可开：共用废液口不算冲突", r)
        check(c == 201, "ORD-6 应开单成功（与 ORD-5 仅共用废液口）")
        call("POST", "/field/instructions/ORD-5/execute", {"units": 1})
        call("POST", "/field/instructions/ORD-6/execute", {"units": 2})
        c, r = call("POST", "/reconcile-all")
        check(all(x.get("status") == "SETTLED" for x in r["results"]),
              "ORD-5/ORD-6 应全部落账")
        c, st = call("GET", "/state?side=verified")
        check(st["segments"]["P3"]["units_outlet_to_inlet"] == ["蓝", "蓝"],
              "ORD-6 冲 2 单位蓝后 P3 应全蓝")

        # ---------- 10. 单号重送 ----------
        c, r = call("POST", "/orders", {"order_id": "ORD-2", "batch_id": "B2",
                                        "route_nodes": ["S1", "J", "T1"],
                                        "max_units": 4})
        show("10. 按单号重送同一内容 → 取回原单及当前进度", r)
        check(c == 200 and r["status"] == "SETTLED" and r["actual_units"] == 2,
              "重送同内容应取回原单")
        c, r = call("POST", "/orders", {"order_id": "ORD-2", "batch_id": "B2",
                                        "route_nodes": ["S1", "J", "T1"],
                                        "max_units": 3})
        show("    改内容重用单号 → 拒绝", r)
        check(c == 409 and r["error"] == "ORDER_ID_REUSED", "改内容重用单号应被拒")

        # ---------- 11. 并发提交不同结果 ----------
        c, r = call("POST", "/orders", {"order_id": "ORD-7", "batch_id": "B2",
                                        "route_nodes": ["S1", "J", "W"],
                                        "max_units": 2})
        check(c == 201, "ORD-7 应开单成功")
        results = []

        def worker(u):
            results.append(call("POST", "/field/instructions/ORD-7/execute",
                                {"units": u}))

        threads = [threading.Thread(target=worker, args=(u,)) for u in (1, 2)]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        determined = {r[1]["actual_units"] for r in results}
        show(f"11. 两个并发执行（1 与 2 单位）→ 最终实送量唯一: {determined}",
             [r[1] for r in results])
        check(len(determined) == 1, "并发提交不同结果不能产生两个实送量")
        c, r = call("POST", "/orders/ORD-7/reconcile")
        check(r["actual_units"] == determined.pop(), "落账量应等于已确定实送量")

        # ---------- 12. 查账 ----------
        c, r = call("GET", "/audit/tanks")
        show("12. 查账：各正品罐实收的批号与数量", r)
        t1 = [t for t in r["tanks"] if t["tank"] == "T1"][0]
        t2 = [t for t in r["tanks"] if t["tank"] == "T2"][0]
        check(t1["actual"]["received"] == {"B2": 2}
              and t1["actual"]["remaining"] == 6, "T1 实收 B2×2、余 6")
        check(t2["actual"]["received"] == {"B3": 1}
              and t2["actual"]["remaining"] == 4, "T2 实收 B3×1、余 4")
        c, r = call("GET", "/rejections")
        show("    新单被拒的原因", r)
        reasons = {x["reason"] for x in r["rejections"]}
        check({"COLOR_NOT_ACCEPTED", "UNVERIFIED_ORDER_CONFLICT",
               "ORDER_ID_REUSED"} <= reasons, "拒单原因应齐全")
        c, r = call("GET", "/orders")
        show("    每张单的办理和实送结果",
             [{k: o[k] for k in ("order_id", "status", "max_units", "actual_units")}
              for o in r["orders"]])
        got = {o["order_id"]: o["actual_units"] for o in r["orders"]}
        check(got["ORD-1"] == 3 and got["ORD-2"] == 2 and got["ORD-3"] == 0
              and got["ORD-4"] == 1 and got["ORD-5"] == 1 and got["ORD-6"] == 2,
              "各单实送结果应符合预期")
        c, r = call("GET", "/audit/receipts")
        show("    现场入罐流水", r)
        check(len(r["receipts"]) == 2, "应有两笔入罐流水（ORD-2、ORD-4）")
    finally:
        stop_server(srv)
    print("\n全部断言通过 ✔")


if __name__ == "__main__":
    main()
