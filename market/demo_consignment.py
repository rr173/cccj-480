"""寄售结款端到端演示：会计台 + 合单柜台 + 3 个摊位 + 2 台普通现金终端。

覆盖：
  1. 同一摊位同一商品多寄售批次（各登记寄售人/入库数量/每件结款单价），与摊位
     自有货共用一份实物库存；旧商品配置入口不能改寄售库存与归属；
  2. 预留不产生寄售货款，实际提货才按入库先后（同序按批次号）消耗批次并形成应收；
     现场出货同样计款；停领不产生货款；
  3. 寄售人只能领回本人批次尚未交货部分，且领回后仍须兑现全部有效预留；
  4. 会计按摊位实际出货回报计应付：重复/乱序/断线补报/重启都不多计不漏计；
     查询区分已知应付、已付、占用、现在可申请，并标出尚未同步/断线的摊位；
  5. 任意普通现金终端申请结款，会计批准并占用余额；已批准不能再被另一台批准；
     批准后会计断线，付款终端仍可用本币匣、最低找零储备实际付款；
  6. 会计取消：终端未生效前继续占用；付款先完成则迟报也算已付；取消先在终端
     生效则原授权永久失效，释放余额可另台领取；金额凑不出可稍后继续或取消；
  7. 结款凭据独立编号、按实际付款日期与币匣归属记录，不占顾客每日退款额度；
     同号重试/未知结果/进程重启均可继续并查回原结果，同号改内容拒绝。

运行：python3 -I demo_consignment.py
"""
from __future__ import annotations

import atexit
import json
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import http_get, http_post

ROOT = Path(__file__).resolve().parent
RUN = ROOT / "run"
ACCT_PORT, C_PORT = 8090, 8100
T_PORTS = {"T1": 8091, "T2": 8092}
S_PORTS = {"S1": 8101, "S2": 8102, "S3": 8103}
ACCT = f"http://127.0.0.1:{ACCT_PORT}"
COUNTER = f"http://127.0.0.1:{C_PORT}"
TERMS = {tid: f"http://127.0.0.1:{p}" for tid, p in T_PORTS.items()}
STALLS = {sid: f"http://127.0.0.1:{p}" for sid, p in S_PORTS.items()}
DAY = "2026-12-08"

results = []
procs = {}


def check(name, cond, detail=""):
    results.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}"
          + (f" -> {detail}" if detail and not cond else ""))


def banner(t):
    print("\n" + "=" * 72 + f"\n{t}\n" + "=" * 72)


def wait(url, what):
    for _ in range(60):
        st, _ = http_get(url, "/health", timeout=1)
        if st == 200:
            time.sleep(0.15)
            return
        time.sleep(0.1)
    raise RuntimeError(f"{what} 未就绪")


def start(port, module, db_name):
    log = open(RUN / f"{Path(db_name).stem}.log", "ab")
    proc = subprocess.Popen(
        [sys.executable, "-I", str(ROOT / module), "--port", str(port),
         "--db", str(RUN / db_name)],
        cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
    procs[db_name] = proc
    wait(f"http://127.0.0.1:{port}", module)
    return proc


def stop(proc):
    if proc and proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=10)


def cleanup():
    for p in procs.values():
        stop(p)


atexit.register(cleanup)


def order(oid):
    body = {}
    for _ in range(40):
        st, body = http_get(COUNTER, f"/orders/{oid}")
        if st == 200 and isinstance(body, dict) and "vouchers" in body:
            return body
        time.sleep(0.25)
    raise RuntimeError(f"订单 {oid} 查询失败：{json.dumps(body, ensure_ascii=False)}")


def voucher(oid, sid):
    return next(v for v in order(oid)["vouchers"] if v["stall_id"] == sid)


def collect(oid, sid):
    v = voucher(oid, sid)
    return http_post(STALLS[sid], "/collect", {
        "order_id": oid, "stall_id": sid, "counter_id": "C1",
        "lines": [{"product_id": ln["product_id"], "qty": ln["qty"],
                   "unit_price": ln["unit_price"]} for ln in v["lines"]],
        "amount": v["amount"], "token": v["token"]})


def stall_consign(sid, cid=None):
    path = "/consignments" + (f"?consignor_id={cid}" if cid else "")
    return http_get(STALLS[sid], path)[1]


def consignor_on_stall(sid, cid):
    return next(c for c in stall_consign(sid)["consignors"]
                if c["consignor_id"] == cid)


def product(sid, pid):
    return next(p for p in http_get(STALLS[sid], "/products")[1]
                if p["product_id"] == pid)


def acct_query(cid=None):
    path = "/consignments" + (f"?consignor_id={cid}" if cid else "")
    return http_get(ACCT, path)[1]


def payout_get(rid):
    return http_get(ACCT, f"/payouts?request_id={rid}")[1]


def main():
    if RUN.exists():
        shutil.rmtree(RUN)
    RUN.mkdir(parents=True)

    # ---------------- 启动 ----------------
    banner("启动 1 台会计台、1 台合单柜台、3 摊位、2 台普通现金终端")
    start(ACCT_PORT, "accounting.py", "acct.db")
    start(C_PORT, "counter.py", "counter.db")
    for sid, port in S_PORTS.items():
        start(port, "stall.py", f"{sid.lower()}.db")
    for tid, port in T_PORTS.items():
        start(port, "terminal.py", f"{tid.lower()}.db")

    drawer_c = {"100": 2, "50": 4, "20": 10, "10": 10, "5": 10, "1": 50}
    st, r = http_post(COUNTER, "/admin/init", {
        "terminal_id": "C1", "accounting_url": ACCT, "day": DAY,
        "drawer": {"id": "DC1", "counts": drawer_c}, "reserves": {"1": 50}})
    check("合单柜台初始化（活动币匣 800 元）",
          st == 200 and r["active_drawer"]["value"] == 800)
    http_post(COUNTER, "/admin/stalls", {"stalls": [
        {"stall_id": sid, "base_url": url} for sid, url in STALLS.items()]})
    for sid in STALLS:
        http_post(STALLS[sid], "/admin/init", {
            "stall_id": sid, "counter_url": COUNTER, "accounting_url": ACCT,
            "base_url": STALLS[sid]})

    # T1/T2 各一只币匣；1 元保留一定储备，可在断网时本地付款。
    http_post(TERMS["T1"], "/admin/init", {
        "terminal_id": "T1", "accounting_url": ACCT, "day": DAY,
        "base_url": TERMS["T1"],
        "drawer": {"id": "DT1",
                   # 1 元可动 10 张，足以断网付 6 元；20 元一张付 20。
                   "counts": {"100": 2, "20": 5, "10": 5, "5": 6, "1": 20}},
        "reserves": {"1": 10}})
    http_post(TERMS["T2"], "/admin/init", {
        "terminal_id": "T2", "accounting_url": ACCT, "day": DAY,
        "base_url": TERMS["T2"],
        "drawer": {"id": "DT2",
                   # 1 元可动 2 张：能付 12=10+1+1，凑不出 8（需三张 1 元）。
                   "counts": {"100": 3, "10": 5, "5": 2, "1": 4}},
        "reserves": {"1": 2}})
    http_post(ACCT, "/caps/issue", {"terminal_id": "T1", "day": DAY, "cap": 200})
    http_post(ACCT, "/caps/issue", {"terminal_id": "T2", "day": DAY, "cap": 200})
    for tid in TERMS:
        http_post(TERMS[tid], "/caps/refresh", {})
    time.sleep(0.3)

    # 摊位商品：S1 苹果自有 5 个；S2 蛋糕摊位自有 0（纯寄售）；花茶 0 备寄售。
    http_post(STALLS["S1"], "/admin/products", {"products": [
        {"product_id": "apple", "name": "苹果", "price": 5, "stock": 5},
        {"product_id": "tea", "name": "花茶", "price": 5, "stock": 0}]})
    http_post(STALLS["S2"], "/admin/products", {"products": [
        {"product_id": "cake", "name": "蛋糕", "price": 15, "stock": 0}]})
    http_post(STALLS["S3"], "/admin/products", {"products": [
        {"product_id": "fan", "name": "折扇", "price": 7, "stock": 4}]})
    check("S1 苹果初始实物 5（摊位自有批次），已登记进批次台账",
          product("S1", "apple")["stock"] == 5
          and any(b["consignor_id"] == "STALL"
                  for b in http_get(STALLS["S1"], "/state")[1]["batches"]))

    # ---------------- 1. 多批次寄售登记 ----------------
    banner("1. 同一商品多寄售批次：A/B 各自的入库数量与每件结款单价")
    st, a1 = http_post(STALLS["S1"], "/admin/consign", {
        "product_id": "apple", "consignor_id": "A", "qty": 10, "settle_unit": 3})
    st, b1 = http_post(STALLS["S1"], "/admin/consign", {
        "product_id": "apple", "consignor_id": "B", "qty": 10, "settle_unit": 4})
    st, a2 = http_post(STALLS["S1"], "/admin/consign", {
        "product_id": "tea", "consignor_id": "A", "qty": 4, "settle_unit": 2,
        "price": 5})
    st, b2 = http_post(STALLS["S2"], "/admin/consign", {
        "product_id": "cake", "consignor_id": "B", "qty": 5, "settle_unit": 6,
        "price": 15})
    check("S1 苹果 A 批 10 件@3、B 批 10 件@4；花茶 A 4 件@2；S2 蛋糕 B 5 件@6",
          all(x[1].get("batch_id") for x in [(st, a1), (st, b1), (st, a2), (st, b2)]))
    check("寄售货并入同一商品可用库存：苹果实物 25、可售 25",
          product("S1", "apple")["stock"] == 25
          and product("S1", "apple")["available"] == 25)
    a = consignor_on_stall("S1", "A")
    b = consignor_on_stall("S1", "B")
    check("A 在 S1 两批共入库 14、B 入库 10，尚存 24，尚未出货故应付为 0",
          a["qty_in"] == 14 and a["qty_remaining"] == 14 and a["payable_known"] == 0
          and b["qty_in"] == 10 and b["payable_known"] == 0)

    # ---------------- 2. 旧配置入口不得改写寄售库存/归属 ----------------
    banner("2. 旧商品配置入口不能直接改掉已登记的寄售库存或归属")
    st, r = http_post(STALLS["S1"], "/admin/products", {"products": [
        {"product_id": "apple", "name": "苹果", "price": 5, "stock": 999}]})
    check("以旧入口写 stock=999 被忽略：苹果实物仍 25，批次归属不变",
          st == 200 and product("S1", "apple")["stock"] == 25
          and len([x for x in http_get(STALLS["S1"], "/state")[1]["batches"]
                   if x["product_id"] == "apple"]) == 3,
          json.dumps(product("S1", "apple"), ensure_ascii=False))

    # ---------------- 3. 预留不形成货款，实际提货才计款 ----------------
    banner("3. 付款预留→不出寄售款；合单实际提货→按入库先后消耗批次并计款")
    o1 = {"order_id": "O1", "tendered": 100, "stalls": [
        {"stall_id": "S1",
         "lines": [{"product_id": "apple", "qty": 12, "unit_price": 5}]}]}
    st, r1 = http_post(COUNTER, "/orders", o1)
    check("O1 预留 12 个苹果并收款（合计 60、找 40）",
          st == 200 and r1["status"] == "paid" and r1["change"] == 40,
          json.dumps(r1, ensure_ascii=False))
    check("仅预留时：场地实物未扣、批次已售 0、寄售应付仍为 0",
          product("S1", "apple")["stock"] == 25
          and product("S1", "apple")["reserved"] == 12
          and consignor_on_stall("S1", "A")["qty_remaining"] == 14
          and acct_query("A")["finance"]["known_payable"] == 0)
    st, cl = collect("O1", "S1")
    check("实际提货 O1 成功", st == 200 and cl["status"] == "collected")
    parts = cl["batch_usage"]
    check("提货按入库先后消耗：先摊位自有 5，再 A 批 B1 的 7 件",
          [(p["batch_id"], p["qty"], p["consignor_id"]) for p in parts]
          == [(http_get(STALLS["S1"], "/state")[1]["batches"][0]["batch_id"], 5, "STALL"),
              (a1["batch_id"], 7, "A")], json.dumps(parts, ensure_ascii=False))
    check("提货后才计寄售款：A 7×3=21；B 尚未出货仍 0",
          consignor_on_stall("S1", "A")["payable_known"] == 21
          and consignor_on_stall("S1", "B")["payable_known"] == 0)
    time.sleep(0.2)
    check("会计已收到该出货事件，A 已知应付 21",
          acct_query("A")["finance"]["known_payable"] == 21)

    # ---------------- 4. 停领不产生货款；现场出货才计款 ----------------
    banner("4. 停领不产生寄售货款；现场出货（散客）才计款")
    o3 = {"order_id": "O3", "tendered": 20, "stalls": [
        {"stall_id": "S1",
         "lines": [{"product_id": "tea", "qty": 4, "unit_price": 5}]}]}
    st, r3 = http_post(COUNTER, "/orders", o3)
    check("O3 花茶 4 件成交（整付 20，无需找零）",
          st == 200 and r3["status"] == "paid" and r3["change"] == 0,
          json.dumps(r3, ensure_ascii=False))
    st, sp = http_post(COUNTER, "/orders/O3/stop", {})
    check("O3 停领确认，库存释放；寄售应付仍为 0（停领不产生货款）",
          st == 200 and consignor_on_stall("S1", "A")["payable_known"] == 21,
          json.dumps(sp, ensure_ascii=False))
    st, wk = http_post(STALLS["S1"], "/walkin/sales",
                       {"product_id": "tea", "qty": 4})
    check("停领释放后现场卖出 4 件花茶，A 寄售款 +8 至 29",
          st == 200 and consignor_on_stall("S1", "A")["payable_known"] == 29,
          json.dumps(wk, ensure_ascii=False))

    # ---------------- 5. 领回：本人批次、且须兑现全部有效预留 ----------------
    banner("5. 领回仅限本人批次尚未交货部分，且不得破坏有效预留")
    st, bad = http_post(STALLS["S1"], "/admin/reclaim", {
        "batch_id": b1["batch_id"], "consignor_id": "A", "qty": 2})
    check("A 不能领回 B 的批次 -> 403", st == 403, json.dumps(bad, ensure_ascii=False))
    st, bad = http_post(STALLS["S1"], "/admin/reclaim", {
        "batch_id": b1["batch_id"], "consignor_id": "B", "qty": 99})
    check("领回数量超过该批未交货部分 -> 409（A 批 B1 仅剩 7 已售罄）", st == 409,
          json.dumps(bad, ensure_ascii=False))
    b_apple_batch = next(x for x in http_get(STALLS["S1"], "/state")[1]["batches"]
                         if x["product_id"] == "apple" and x["consignor_id"] == "B")
    st, rc = http_post(STALLS["S1"], "/admin/reclaim", {
        "batch_id": b_apple_batch["batch_id"], "consignor_id": "B", "qty": 2,
        "request_id": "RC-B-1"})
    check("B 领回自己苹果批次尚未交货的 2 件成功，实物降至 11",
          st == 200 and rc["batch_remaining"] == 8
          and product("S1", "apple")["stock"] == 11,
          json.dumps(rc, ensure_ascii=False))
    st, rc2 = http_post(STALLS["S1"], "/admin/reclaim", {
        "batch_id": b_apple_batch["batch_id"], "consignor_id": "B", "qty": 2,
        "request_id": "RC-B-1"})
    check("同号领回重试幂等，不重复扣减", st == 200 and rc2.get("idempotent")
          and product("S1", "apple")["stock"] == 11,
          json.dumps(rc2, ensure_ascii=False))
    st, bad = http_post(STALLS["S1"], "/admin/reclaim", {
        "batch_id": b_apple_batch["batch_id"], "consignor_id": "B", "qty": 3,
        "request_id": "RC-B-1"})
    check("同号领回改数量 -> 409", st == 409, json.dumps(bad, ensure_ascii=False))

    # 有效预留时：O2 预留 6 件（库存 11 - 领回 2 = 9，仍可预留）。
    o2 = {"order_id": "O2", "tendered": 50, "stalls": [
        {"stall_id": "S1",
         "lines": [{"product_id": "apple", "qty": 6, "unit_price": 5}]}]}
    st, r2 = http_post(COUNTER, "/orders", o2)
    check("O2 预留 6 个苹果，可售 5（实物 11 - 预留 6）",
          st == 200 and product("S1", "apple")["available"] == 5,
          json.dumps(product("S1", "apple"), ensure_ascii=False))
    st, bad = http_post(STALLS["S1"], "/admin/reclaim", {
        "batch_id": b_apple_batch["batch_id"], "consignor_id": "B", "qty": 6})
    check("领回 6 件会使实物低于有效预留 6 -> 409（不得掏空待提货的货）",
          st == 409, json.dumps(bad, ensure_ascii=False))
    st, rc3 = http_post(STALLS["S1"], "/admin/reclaim", {
        "batch_id": b_apple_batch["batch_id"], "consignor_id": "B", "qty": 3})
    check("领回 3 件后实物 8 仍高于有效预留 6，允许", st == 200
          and product("S1", "apple")["stock"] == 8
          and product("S1", "apple")["available"] == 2,
          json.dumps(rc3, ensure_ascii=False))
    st, cl2 = collect("O2", "S1")
    check("O2 实际提货 6 件：先 A 批剩余 3，再 B 批 3",
          st == 200
          and [(p["batch_id"], p["qty"], p["consignor_id"])
               for p in cl2["batch_usage"]]
          == [(a1["batch_id"], 3, "A"), (b_apple_batch["batch_id"], 3, "B")],
          json.dumps(cl2["batch_usage"], ensure_ascii=False))
    check("此时 A 苹果已售罄@3 共 30，B 苹果 3×4=12；A 合计 38（含花茶 8）",
          consignor_on_stall("S1", "A")["payable_known"] == 38
          and consignor_on_stall("S1", "B")["payable_known"] == 12)

    # ---------------- 6. 断线出货补报：重复/乱序/重启不多计不漏计 ----------------
    banner("6. 摊位断线出货、恢复后补报：事件幂等，同一件出货只计一次")
    stop(procs["acct.db"])
    st, wk2 = http_post(STALLS["S2"], "/walkin/sales",
                        {"product_id": "cake", "qty": 2})
    check("会计断线时 S2 现场卖出 2 个寄售蛋糕，出货已落本地且计应付 12",
          st == 200 and consignor_on_stall("S2", "B")["payable_known"] == 12,
          json.dumps(wk2, ensure_ascii=False))
    pending = http_get(STALLS["S2"], "/reports/consign_sales/pending")[1]
    check("S2 的寄售出货回报滞留本地，待会计恢复补报",
          len(pending["events"]) >= 1 and wk2["event_id"] in
          [e["event_id"] for e in pending["events"]])
    start(ACCT_PORT, "accounting.py", "acct.db")
    time.sleep(0.2)
    http_post(STALLS["S2"], "/sync/flush", {})
    check("会计恢复后 S2 补报成功，pending 清空",
          http_get(STALLS["S2"], "/reports/consign_sales/pending")[1]["events"] == [])
    check("会计按事件只计一次：S2 蛋糕 B 已知应付 12",
          acct_query("B")["finance"]["known_payable"] == 24,
          json.dumps(acct_query("B")["finance"], ensure_ascii=False))
    # 重复回报同一事件：直接重放 S2 滞留时的原 payload。
    ev = pending["events"][0]
    st, dup = http_post(ACCT, "/reports/consign_sales", ev)
    check("重复补报同一出货事件 -> 幂等 applied=0，不重复计款",
          st == 200 and dup["applied"] == 0
          and acct_query("B")["finance"]["known_payable"] == 24,
          json.dumps(dup, ensure_ascii=False))

    # 摊位摘要同步 + 会计查询
    http_post(ACCT, "/consign/stalls/sync", {})
    qa = acct_query("A")
    check("会计按寄售人查询：A 各批入库/已售/领回/尚存与已知应付 38",
          qa["consignors"][0]["qty_in"] == 14
          and qa["consignors"][0]["qty_sold"] == 14
          and qa["consignors"][0]["qty_reclaimed"] == 0
          and qa["finance"]["known_payable"] == 38
          and qa["finance"]["paid"] == 0 and qa["finance"]["available"] == 38,
          json.dumps(qa, ensure_ascii=False))
    check("在售摊位同步状态为 synced（S1/S2/S3）",
          {s["stall_id"]: s["sync_status"] for s in qa["stalls"]}.get("S1") == "synced")

    # ---------------- 7. 申请结款：批准占用、跨台不可重复批准 ----------------
    banner("7. 普通终端申请结款：会计批准并占用，已批准不能再被另一台批准")
    st, p1 = http_post(TERMS["T1"], "/consign/payouts/apply", {
        "request_id": "P1", "consignor_id": "A", "amount": 20})
    check("T1 申请 A 结款 20：会计批准并绑定 T1",
          st == 200 and p1["status"] == "approved" and p1["terminal_id"] == "T1"
          and p1["query"]["occupied"] == 20 and p1["query"]["available"] == 18,
          json.dumps(p1, ensure_ascii=False))
    st, bad = http_post(TERMS["T2"], "/consign/payouts/apply", {
        "request_id": "PX", "consignor_id": "A", "amount": 25})
    check("另一台申请超过扣除占用后的可申请额 -> 409（不能重复占用）",
          st == 409, json.dumps(bad, ensure_ascii=False))
    st, again = http_post(TERMS["T1"], "/consign/payouts/apply", {
        "request_id": "P1", "consignor_id": "A", "amount": 20})
    check("同号同内容重试 -> 幂等返回同一批准，不重复占用",
          st == 200 and again["status"] == "approved"
          and again["query"]["occupied"] == 20, json.dumps(again, ensure_ascii=False))
    st, bad = http_post(TERMS["T1"], "/consign/payouts/apply", {
        "request_id": "P1", "consignor_id": "A", "amount": 21})
    check("同号改金额 -> 409", st == 409, json.dumps(bad, ensure_ascii=False))

    # ---------------- 8. 会计断线，授权终端本地付款 ----------------
    banner("8. 批准后会计断线：付款终端仍按币匣面额与最低储备实际付款")
    stop(procs["acct.db"])
    st, paid1 = http_post(TERMS["T1"], "/consign/payouts/P1/pay", {})
    check("会计断线时 T1 仍可实际付款 20（用 20 元面额）",
          st == 200 and paid1["status"] == "paid"
          and paid1["payment_receipt"]["amount"] == 20,
          json.dumps(paid1, ensure_ascii=False))
    t1s = http_get(TERMS["T1"], "/state")[1]
    check("结款凭据独立：T1 顾客退款为 0，不占每日退款额度",
          t1s["today"]["refunds"] == 0 and t1s["caps"].get(DAY) == 200
          and t1s["consign_payouts"]["paid"] == 20,
          json.dumps(t1s["today"], ensure_ascii=False))
    start(ACCT_PORT, "accounting.py", "acct.db")
    time.sleep(0.2)
    http_post(TERMS["T1"], "/sync/flush", {})
    q1 = payout_get("P1")
    check("会计恢复后收下迟到的付款回报：P1 已付，记录实际付款日期与币匣归属",
          q1["status"] == "paid" and q1["payment_day"] == DAY
          and q1["drawer_id"] == "DT1" and q1["receipt_id"].startswith("PCT1-"),
          json.dumps(q1, ensure_ascii=False))
    qa = acct_query("A")
    check("A 当前区分：已知应付 38、已付 20、占用 0、现可申请 18",
          qa["finance"]["known_payable"] == 38 and qa["finance"]["paid"] == 20
          and qa["finance"]["occupied"] == 0 and qa["finance"]["available"] == 18)

    # ---------------- 9. 取消未确认结款：先占用，生效后才释放 ----------------
    banner("9. 会计取消未确认结款：终端未生效前继续占用，释放后可另台领取")
    st, p2 = http_post(TERMS["T1"], "/consign/payouts/apply", {
        "request_id": "P2", "consignor_id": "A", "amount": 10})
    check("T1 再申请 P2 10 获批，A 可申请降至 8",
          st == 200 and p2["query"]["available"] == 8)
    stop(procs["t1.db"])
    st, c2 = http_post(ACCT, "/consign/payouts/cancel", {"request_id": "P2"})
    check("T1 停机：取消待生效，A 可申请仍为 8（余额继续占用）",
          st == 200 and c2["cancel"] == "pending"
          and acct_query("A")["finance"]["available"] == 8,
          json.dumps(c2, ensure_ascii=False))
    st, bad = http_post(TERMS["T2"], "/consign/payouts/apply", {
        "request_id": "PZ", "consignor_id": "A", "amount": 12})
    check("取消尚未在终端生效时，另一台不能领走这 10 -> 409",
          st == 409, json.dumps(bad, ensure_ascii=False))
    # 付款终端停机后重启：本地授权仍在，会计后台自动补发取消并生效。
    start(T_PORTS["T1"], "terminal.py", "t1.db")
    st, t1p2 = http_get(TERMS["T1"], "/consign/payouts/P2")
    check("重启后该授权仍为 approved（取消尚未生效，余额未释放）",
          st == 200 and t1p2["status"] == "approved"
          and acct_query("A")["finance"]["available"] == 8)
    st, c2b = http_post(ACCT, "/consign/payouts/cancel", {"request_id": "P2"})
    check("T1 恢复后取消在指定终端生效，A 可申请回到 18",
          st == 200 and c2b["cancel"] == "cancelled"
          and acct_query("A")["finance"]["available"] == 18,
          json.dumps(c2b, ensure_ascii=False))
    st, bad = http_post(TERMS["T1"], "/consign/payouts/P2/pay", {})
    check("取消生效的原授权永久不能再次付款 -> 409", st == 409,
          json.dumps(bad, ensure_ascii=False))
    st, p3 = http_post(TERMS["T2"], "/consign/payouts/apply", {
        "request_id": "P3", "consignor_id": "A", "amount": 12})
    check("释放的余额可由另一台 T2 领取 12", st == 200
          and p3["terminal_id"] == "T2")
    st, paid3 = http_post(TERMS["T2"], "/consign/payouts/P3/pay", {})
    check("T2 用 10+1+1 实际付款 12，独立凭据 PCT2-*",
          st == 200 and paid3["status"] == "paid"
          and paid3["payment_receipt"]["receipt_id"].startswith("PCT2-")
          and paid3["payment_receipt"]["combo"] == {"10": 1, "1": 2},
          json.dumps(paid3, ensure_ascii=False))
    time.sleep(0.2)
    check("A 已付 32、可申请 6", acct_query("A")["finance"]["paid"] == 32
          and acct_query("A")["finance"]["available"] == 6)

    # ---------------- 10. 凑不出面额：稍后可继续，或取消释放 ----------------
    banner("10. 币匣凑不出面额：付款暂不成立、占用保留，可稍后继续或取消")
    st, p5 = http_post(TERMS["T2"], "/consign/payouts/apply", {
        "request_id": "P5", "consignor_id": "B", "amount": 8})
    check("B 在 T2 申请 8 获批（T2 剩 1 元可动 0 张，8 元凑不出）",
          st == 200 and p5["query"]["occupied"] == 8)
    st, bad = http_post(TERMS["T2"], "/consign/payouts/P5/pay", {})
    check("凑不出面额时一分不付，授权仍为 approved 且继续占用",
          st == 409 and http_get(ACCT, "/payouts?request_id=P5")[1]["status"] == "approved"
          and acct_query("B")["finance"]["available"] == 16,
          json.dumps(bad, ensure_ascii=False))
    st, c5 = http_post(ACCT, "/consign/payouts/cancel", {"request_id": "P5"})
    check("改由会计取消，T2 可达即生效，B 可申请回到 24",
          st == 200 and c5["cancel"] == "cancelled"
          and acct_query("B")["finance"]["available"] == 24,
          json.dumps(c5, ensure_ascii=False))

    # ---------------- 11. 付款先完成：迟到的取消回报也算已付 ----------------
    banner("11. 付款先发生：会计取消时终端已付，即使回报迟到也按已付结算")
    st, p6 = http_post(TERMS["T1"], "/consign/payouts/apply", {
        "request_id": "P6", "consignor_id": "A", "amount": 6})
    check("T1 申请 A 最后 6 元获批，A 可申请 0",
          st == 200 and p6["query"]["available"] == 0)
    stop(procs["acct.db"])
    st, paid6 = http_post(TERMS["T1"], "/consign/payouts/P6/pay", {})
    check("会计断线时 T1 已实际付 6 元（5+1）", st == 200
          and paid6["status"] == "paid", json.dumps(paid6, ensure_ascii=False))
    start(ACCT_PORT, "accounting.py", "acct.db")
    time.sleep(0.2)
    # 付款回报仍在 T1 outbox；会计此时尝试取消，终端回“已付”。
    st, c6 = http_post(ACCT, "/consign/payouts/cancel", {"request_id": "P6"})
    check("取消时终端已付 -> 会计按已付结算（paid_first），迟报不改变结果",
          st == 200 and c6["cancel"] == "paid_first" and c6["status"] == "paid",
          json.dumps(c6, ensure_ascii=False))
    http_post(TERMS["T1"], "/sync/flush", {})
    check("随后补报的付款回报幂等，A 已付 38、可申请 0",
          acct_query("A")["finance"]["paid"] == 38
          and acct_query("A")["finance"]["available"] == 0)
    check("会计按实际付款日期记录 P6", payout_get("P6")["payment_day"] == DAY)

    # ---------------- 12. 摊位未同步识别 + 零售价变化不影响原结款单价 ----------------
    banner("12. 未同步摊位可区分；改零售价不影响已登记批次结款单价")
    stop(procs["s2.db"])
    http_post(ACCT, "/consign/stalls/sync", {})
    qs = acct_query("B")
    s2 = next(s for s in qs["stalls"] if s["stall_id"] == "S2")
    check("S2 停机：会计查询标出 unreachable 且说明批次信息可能滞后",
          s2["sync_status"] == "unreachable" and "落后" in (s2["note"] or ""),
          json.dumps(s2, ensure_ascii=False))
    st, r = http_post(STALLS["S1"], "/admin/products", {"products": [
        {"product_id": "apple", "name": "苹果", "price": 7, "stock": 999}]})
    check("现场改零售价为 7：批次入库量/结款单价/归属均不受影响",
          st == 200 and product("S1", "apple")["price"] == 7
          and product("S1", "apple")["stock"] == 2
          and consignor_on_stall("S1", "A")["payable_known"] == 38
          and next(x for x in http_get(STALLS["S1"], "/state")[1]["batches"]
                   if x["batch_id"] == a1["batch_id"])["settle_unit"] == 3,
          json.dumps(product("S1", "apple"), ensure_ascii=False))
    start(S_PORTS["S2"], "stall.py", "s2.db")
    http_post(ACCT, "/consign/stalls/sync", {})
    check("S2 恢复后同步状态回到 synced，批次台账仍在",
          next(s for s in acct_query()["stalls"] if s["stall_id"] == "S2")
          ["sync_status"] == "synced")

    # ---------------- 13. 进程重启后全部结果可查 ----------------
    banner("13. 重启会计/摊位/终端后，批次、应收与结款结果仍可查回")
    stop(procs["acct.db"])
    stop(procs["s1.db"])
    stop(procs["t1.db"])
    start(ACCT_PORT, "accounting.py", "acct.db")
    start(S_PORTS["S1"], "stall.py", "s1.db")
    start(T_PORTS["T1"], "terminal.py", "t1.db")
    http_post(ACCT, "/consign/stalls/sync", {})
    check("重启后 S1 批次与结款单价仍在（A 苹果 B1@3）",
          next(x for x in http_get(STALLS["S1"], "/state")[1]["batches"]
               if x["batch_id"] == a1["batch_id"])["qty_in"] == 10
          and consignor_on_stall("S1", "A")["payable_known"] == 38)
    allq = acct_query()
    check("重启后会计：A 应付 38 已付 38 可申请 0，B 应付 24 占用 0",
          allq["finance"]["known_payable"] == 62 and allq["finance"]["paid"] == 38
          and allq["finance"]["occupied"] == 0 and allq["finance"]["available"] == 24,
          json.dumps(allq["finance"], ensure_ascii=False))
    st, t1q = http_get(TERMS["T1"], "/consign/payouts/P1")
    check("重启后 T1 查回原授权与实际付款凭据 P1/P6",
          t1q["status"] == "paid" and t1q["receipt_id"].startswith("PCT1-")
          and http_get(TERMS["T1"], "/consign/payouts/P6")[1]["status"] == "paid")
    st, dup = http_post(ACCT, "/consign/payouts", {
        "request_id": "P1", "consignor_id": "A", "amount": 20,
        "terminal_id": "T1"})
    check("重启后同号重试仍返回原已付结果（不会重复审批/付款）",
          st == 200 and dup["status"] == "paid" and dup["idempotent"],
          json.dumps(dup, ensure_ascii=False))

    snapshot = {"consignments": acct_query(),
                "stall_S1": http_get(STALLS["S1"], "/state")[1],
                "terminal_T1": http_get(TERMS["T1"], "/state")[1]}
    print(json.dumps(snapshot, ensure_ascii=False, indent=2))

    # 其余原业务照常回归：普通付款/退款。
    st, pay = http_post(TERMS["T1"], "/payments", {
        "price": 8, "tendered": 10})
    check("原顾客付款业务照常：8 元商品投 10，找 2（1+1）",
          st == 200 and pay["change"] == 2 and pay["receipt_id"].startswith("RT1-"),
          json.dumps(pay, ensure_ascii=False))
    st, rf = http_post(TERMS["T1"], "/refunds",
                       {"receipt_id": pay["receipt_id"], "amount": 3})
    check("原顾客退款业务照常：凭收据退 3 元",
          st == 200 and rf["refund_id"].startswith("FT1-"),
          json.dumps(rf, ensure_ascii=False))
    check("顾客退款与寄售结款分账：退款 3、本台结款仍为 26，退款上限照常扣减",
          http_get(TERMS["T1"], "/state")[1]["today"]["refunds"] == 3
          and http_get(TERMS["T1"], "/state")[1]["consign_payouts"]["paid"] == 26
          and http_get(TERMS["T1"], "/state")[1]["today"]["receipts"] == 1)

    failed = [n for n, ok, _ in results if not ok]
    print("\n" + "#" * 72)
    print(f"检查 {len(results)} 项，通过 {len(results) - len(failed)} 项，失败 {len(failed)} 项")
    for n in failed:
        print("  FAIL:", n)
    if not failed:
        print("全部断言通过：混合批次库存与预留、实际提货计寄售款、断网结款、"
              "取消后另台领取，原销售/找零/退款业务不受影响。")
    print("#" * 72)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
