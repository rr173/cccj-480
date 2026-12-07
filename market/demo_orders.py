"""合单柜台 + 多摊位端到端场景编排（全部独立进程、各自独立 SQLite）。

覆盖：
  1. 跨摊预留：全部摊库存保证到手才收款；缺货/找零失败/摊位不可达整单不成交并释放；
  2. 同号同内容重试幂等（收款、出票各一次）；同号改内容拒绝；超时/重启可查进度、可续跑；
  3. 提货凭据 HMAC 验签、一次交齐、重试与重启不重复出货；断网可提货，迟到回报仍算已领；
  4. 预留库存与现场出货共用一份实物：预留部分不能被现场散客买走；
  5. 停领/提货先发生者赢；停领确认释放库存并按原单价计可退款；各摊可先确认先退；
  6. 退款只在原收款柜台按现有现金约束支付（币匣、找零储备、每日上限、订单可退余额），
     付不出的可退未退金额保留可再办；原收据退款入口同受可退余额约束；
  7. 进程重启持久化、恢复通信后 outbox 补报、会计台按普通终端核对柜台账。

运行：python3 -I demo_orders.py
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
S_PORTS = {"S1": 8101, "S2": 8102, "S3": 8103}
ACCT = f"http://127.0.0.1:{ACCT_PORT}"
COUNTER = f"http://127.0.0.1:{C_PORT}"
STALLS = {sid: f"http://127.0.0.1:{p}" for sid, p in S_PORTS.items()}
DAY = "2026-12-07"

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
            time.sleep(0.15)   # 等服务线程与后台任务稳定，避开启动竞态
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


def stall_state(sid):
    return http_get(STALLS[sid], "/state")[1]


def avail(sid, pid):
    for pr in stall_state(sid)["products"]:
        if pr["product_id"] == pid:
            return pr["available"], pr["stock"], pr["reserved"]
    raise KeyError(pid)


def order(oid):
    # 进程刚重启后短暂重试，避免把启动竞态误判为业务失败。
    body = {}
    for _ in range(40):
        st, body = http_get(COUNTER, f"/orders/{oid}")
        if st == 200 and isinstance(body, dict) and "vouchers" in body:
            return body
        time.sleep(0.25)
    raise RuntimeError(f"订单 {oid} 查询失败：{json.dumps(body, ensure_ascii=False)}")


def voucher(oid, sid):
    return next(v for v in order(oid)["vouchers"] if v["stall_id"] == sid)


def collect(oid, sid, tamper=False):
    v = voucher(oid, sid)
    payload = {"order_id": oid, "stall_id": sid, "counter_id": "C1",
               "lines": [{"product_id": ln["product_id"], "qty": ln["qty"],
                          "unit_price": ln["unit_price"]} for ln in v["lines"]],
               "amount": v["amount"], "token": v["token"]}
    if tamper:
        payload["token"] = "0" * 64
    return http_post(STALLS[sid], "/collect", payload)


def main():
    if RUN.exists():
        shutil.rmtree(RUN)
    RUN.mkdir(parents=True)

    # ---------------- 启动：会计台 + 合单柜台 + 三个摊位 ----------------
    banner("启动 1 台会计台、1 台合单柜台、3 个摊位（每个进程独立 SQLite）")
    start(ACCT_PORT, "accounting.py", "accounting.db")
    start(C_PORT, "counter.py", "counter.db")
    for sid, port in S_PORTS.items():
        start(port, "stall.py", f"{sid.lower()}.db")

    # 柜台币匣：1 元共 50 张且全额列为最低储备 -> 任何需要动用 1 元的找零/退款都凑不出。
    drawer = {"100": 2, "50": 4, "20": 10, "10": 10, "5": 10, "1": 50}
    st, r = http_post(COUNTER, "/admin/init", {
        "terminal_id": "C1", "accounting_url": ACCT, "day": DAY,
        "drawer": {"id": "DC1", "counts": drawer}, "reserves": {"1": 50}})
    check("柜台初始化活动币匣（800 元，1 元全额储备）",
          st == 200 and r["active_drawer"]["value"] == 800, json.dumps(r, ensure_ascii=False))
    http_post(COUNTER, "/admin/stalls", {"stalls": [
        {"stall_id": sid, "base_url": url} for sid, url in STALLS.items()]})
    for sid in STALLS:
        st, _ = http_post(STALLS[sid], "/admin/init",
                          {"stall_id": sid, "counter_url": COUNTER})
        check(f"摊位 {sid} 初始化并指向柜台", st == 200)
    # 苹果备货 40，便于后续多单预留 + 现场出货的库存账实核对。
    http_post(STALLS["S1"], "/admin/products", {"products": [
        {"product_id": "apple", "name": "苹果", "price": 3, "stock": 40},
        {"product_id": "tea", "name": "花茶", "price": 10, "stock": 5}]})
    http_post(STALLS["S2"], "/admin/products", {"products": [
        {"product_id": "bread", "name": "面包", "price": 5, "stock": 10},
        {"product_id": "cake", "name": "蛋糕", "price": 20, "stock": 2}]})
    http_post(STALLS["S3"], "/admin/products", {"products": [
        {"product_id": "fan", "name": "折扇", "price": 7, "stock": 8},
        {"product_id": "lantern", "name": "灯笼", "price": 15, "stock": 6}]})
    check("三摊商品/整数单价/库存配置完成",
          avail("S1", "apple") == (40, 40, 0) and avail("S2", "cake") == (2, 2, 0)
          and avail("S3", "fan") == (8, 8, 0))
    apple_initial = avail("S1", "apple")[1]
    http_post(ACCT, "/caps/issue", {"terminal_id": "C1", "day": DAY, "cap": 200})
    http_post(COUNTER, "/caps/refresh", {})
    check("柜台取得当日离线退款上限 200",
          http_get(COUNTER, "/state")[1]["caps"].get(DAY) == 200)
    check("会计台已把柜台登记为终端并登记币匣",
          "C1" in http_get(ACCT, "/state")[1]["terminals"])

    # ---------------- 1. 跨摊订单成功：先全量预留，再收款出票 ----------------
    banner("1. 跨摊合单：全部摊位库存保证到手后才收款、款收妥才出凭据")
    o1 = {"order_id": "O1", "tendered": 50, "stalls": [
        {"stall_id": "S1", "lines": [{"product_id": "tea", "qty": 1, "unit_price": 10}]},
        {"stall_id": "S2", "lines": [{"product_id": "cake", "qty": 1, "unit_price": 20}]}]}
    st, r1 = http_post(COUNTER, "/orders", o1)   # 合计 30，找 20（5 的倍数，可凑）
    check("O1 合计 30、投 50 找 20，成交并一次出具两摊凭据",
          st == 200 and r1["status"] == "paid" and r1["change"] == 20
          and len(r1["vouchers"]) == 2 and r1["receipt_id"], json.dumps(r1, ensure_ascii=False))
    check("成交瞬间两摊库存被预留冻结（S1 花茶可售 4、S2 蛋糕可售 1）",
          avail("S1", "tea") == (4, 5, 1) and avail("S2", "cake") == (1, 2, 1))
    rid_o1 = r1["receipt_id"]

    # ---------------- 2. 幂等重试与改单拒绝 ----------------
    banner("2. 同号重试幂等、同号改内容拒绝")
    st, same = http_post(COUNTER, "/orders", o1)
    check("同号同内容重试继续原订单，收据与凭据不重复生成",
          st == 200 and same["receipt_id"] == rid_o1
          and len(same["vouchers"]) == 2, json.dumps(same, ensure_ascii=False))
    check("柜台只有一张 O1 订单记录（收款只生效一次）",
          sum(1 for o in http_get(COUNTER, "/orders")[1] if o["order_id"] == "O1") == 1)
    st, bad = http_post(COUNTER, "/orders", dict(o1, tendered=100))
    check("同号改投入面额 -> 409 拒绝", st == 409, json.dumps(bad, ensure_ascii=False))
    st, bad = http_post(COUNTER, "/orders", {"order_id": "O1", "tendered": 50, "stalls": [
        {"stall_id": "S1", "lines": [{"product_id": "tea", "qty": 2, "unit_price": 10}]}]})
    check("同号改数量/商品 -> 409 拒绝", st == 409, json.dumps(bad, ensure_ascii=False))

    # ---------------- 3. 缺货整单不成交，已预留部分全部释放 ----------------
    banner("3. 缺货订单不成交：跨摊回滚，不留半截占用")
    o2 = {"order_id": "O2", "tendered": 100, "stalls": [
        {"stall_id": "S2", "lines": [{"product_id": "cake", "qty": 2, "unit_price": 20}]},
        {"stall_id": "S3", "lines": [{"product_id": "fan", "qty": 1, "unit_price": 7}]}]}
    st, r2 = http_post(COUNTER, "/orders", o2)
    check("O2 蛋糕可售仅 1，要 2 -> 整单失败", st == 409 and r2["status"] == "failed",
          json.dumps(r2, ensure_ascii=False))
    check("失败单无凭据、无收据，且两摊预留均已释放（蛋糕可售恢复 1、折扇恢复 8）",
          order("O2")["vouchers"] == [] and avail("S2", "cake") == (1, 2, 1)
          and avail("S3", "fan") == (8, 8, 0))

    # ---------------- 4. 找零失败不成交，库存预留回滚 ----------------
    banner("4. 找零失败不成交（沿用现金终端找零储备规则）")
    # 合计 13（非 5 的倍数），找 7 必须动用 1 元而 1 元全额储备 -> 无解。
    o3 = {"order_id": "O3", "tendered": 20, "stalls": [
        {"stall_id": "S1", "lines": [{"product_id": "apple", "qty": 1, "unit_price": 3}]},
        {"stall_id": "S2", "lines": [{"product_id": "bread", "qty": 2, "unit_price": 5}]}]}
    st, r3 = http_post(COUNTER, "/orders", o3)
    check("O3 找零 7 元无合法组合 -> 不成交", st == 409 and r3["status"] == "failed",
          json.dumps(r3, ensure_ascii=False))
    check("找零失败后预留全部释放，苹果/面包可售量恢复",
          avail("S1", "apple")[0] == apple_initial
          and avail("S2", "bread") == (10, 10, 0))

    # ---------------- 5. 摊位断网：无法取得库存保证，不成交，恢复后续跑成功 ----------------
    banner("5. 摊位不可达：订单不成交，恢复通信后补送释放并可同号续跑")
    stop(procs["s3.db"])
    check("S3 已停机", http_get(STALLS["S3"], "/health")[0] is None)
    o4 = {"order_id": "O4", "tendered": 50, "stalls": [
        {"stall_id": "S1", "lines": [{"product_id": "apple", "qty": 2, "unit_price": 3}]},
        {"stall_id": "S3", "lines": [{"product_id": "fan", "qty": 2, "unit_price": 7}]}]}
    st, r4 = http_post(COUNTER, "/orders", o4)
    check("S3 不可达 -> O4 不成交（未拿齐库存保证不得收款）",
          st == 409 and r4["status"] == "failed", json.dumps(r4, ensure_ascii=False))
    check("进度可查：O4 状态 failed 并带原因",
          order("O4")["status"] == "failed" and bool(order("O4")["fail_reason"]))
    check("可达摊位 S1 的预留已同步释放，苹果可售恢复初始值",
          avail("S1", "apple")[0] == apple_initial)
    start(S_PORTS["S3"], "stall.py", "s3.db")
    st, fl = http_post(COUNTER, "/sync/flush", {})
    check("S3 恢复后柜台补送释放，outbox 清空", st == 200 and fl["pending"] == 0,
          json.dumps(fl, ensure_ascii=False))
    check("S3 重启后商品与库存仍在，且无残留预留（折扇可售 8）",
          avail("S3", "fan") == (8, 8, 0))
    st, r4b = http_post(COUNTER, "/orders", o4)   # 合计 20，找 30，同号同内容重试
    check("通信恢复后同号重试 O4 成交", st == 200 and r4b["status"] == "paid",
          json.dumps(r4b, ensure_ascii=False))

    # ---------------- 6. 现场出货与预留共用库存，预留不能另发 ----------------
    banner("6. 同一实物库存：预留冻结后现场散客不能侵占")
    apple_base = apple_initial   # 配置的实物总量（预留只冻结不扣减）
    o5 = {"order_id": "O5", "tendered": 100, "stalls": [
        {"stall_id": "S1", "lines": [{"product_id": "apple", "qty": 10, "unit_price": 3}]}]}
    st, r5 = http_post(COUNTER, "/orders", o5)   # 30 元，找 70
    # 此时 O4 已预留 2、O5 再预留 10，共冻结 12。
    check("O5 预留苹果 10 个，可售量 = 总量 - 12（O4 占 2 + O5 占 10）",
          st == 200 and avail("S1", "apple") == (apple_base - 12, apple_base, 12),
          json.dumps(avail("S1", "apple"), ensure_ascii=False))
    sellable = apple_base - 12
    st, bad = http_post(STALLS["S1"], "/walkin/sales",
                        {"product_id": "apple", "qty": sellable + 1})
    check("现场要买超过可售量（含预留）-> 拒绝", st == 409,
          json.dumps(bad, ensure_ascii=False))
    # 只买走到剩 1 个可售，留 1 个供后续 O7 下单。
    walkin_qty = sellable - 1
    st, wk = http_post(STALLS["S1"], "/walkin/sales",
                       {"product_id": "apple", "qty": walkin_qty})
    check(f"现场买走 {walkin_qty} 个可售库存，剩余可售 1", st == 200
          and wk["remaining_available"] == 1)

    # ---------------- 7. 柜台重启：订单/凭据持久化，提货不重复、可续查 ----------------
    banner("7. 柜台进程重启：状态持久化，凭据仍有效")
    stop(procs["counter.db"])
    start(C_PORT, "counter.py", "counter.db")
    v5 = order("O5")
    check("重启后 O5 仍为 paid，收据与各摊凭据都在",
          v5["status"] == "paid" and v5["receipt_id"] == r5["receipt_id"]
          and len(v5["vouchers"]) == 1)
    st, bad = collect("O5", "S1", tamper=True)
    check("伪造凭据在出货前即被拒（HMAC 验签）", st == 403,
          json.dumps(bad, ensure_ascii=False))
    st, cl = collect("O5", "S1")
    check("凭重启后取回的凭据在 S1 一次提走 10 个苹果",
          st == 200 and cl["status"] == "collected", json.dumps(cl, ensure_ascii=False))
    # 提走 O5 的 10 个后：实物 = 总量 - 现场卖出 - 10；可售仍剩 1（O4 仍预留 2）。
    _expect_stock = apple_base - walkin_qty - 10
    _apple_now = avail("S1", "apple")
    check("提货后 S1 苹果：可售 1、O4 预留 2，实物按实际卖出与提走扣减",
          _apple_now == (1, _expect_stock, 2), json.dumps(_apple_now))
    st, dup = collect("O5", "S1")
    check("重复提货幂等，不重复出货", st == 200 and "重复" in dup["note"])

    # ---------------- 8. 断网提货 + 迟到回报仍算已领 ----------------
    banner("8. 柜台断网时凭有效凭据提货，恢复后迟到回报仍算已领")
    # 凭据在断网前先取回；断网期间顾客凭凭据直接到摊，摊位本地 HMAC 验签出货。
    v_o1 = {sid: voucher("O1", sid) for sid in ("S1", "S2")}

    def collect_offline(oid, sid, v):
        payload = {"order_id": oid, "stall_id": sid, "counter_id": "C1",
                   "lines": [{"product_id": ln["product_id"], "qty": ln["qty"],
                              "unit_price": ln["unit_price"]} for ln in v["lines"]],
                   "amount": v["amount"], "token": v["token"]}
        return http_post(STALLS[sid], "/collect", payload)

    stop(procs["counter.db"])
    check("柜台已停机（模拟柜台/会计链路中断）",
          http_get(COUNTER, "/health")[0] is None)
    st, cl_cake = collect_offline("O1", "S2", v_o1["S2"])
    st, cl_tea = collect_offline("O1", "S1", v_o1["S1"])
    check("柜台离线期间两摊各自本地验签出货成功",
          cl_cake["status"] == "collected" and cl_tea["status"] == "collected",
          json.dumps(cl_cake, ensure_ascii=False))
    check("两摊提货回报均滞留本地 outbox",
          stall_state("S1")["outbox_pending"] >= 1
          and stall_state("S2")["outbox_pending"] >= 1)
    check("S2 蛋糕实物扣减为 1", avail("S2", "cake") == (1, 1, 0))
    start(C_PORT, "counter.py", "counter.db")
    for sid in ("S1", "S2"):
        st, fl = http_post(STALLS[sid], "/sync/flush", {})
        check(f"{sid} 通信恢复后补报提货，outbox 清空",
              st == 200 and fl["pending"] == 0)
    for sid in ("S1", "S2"):
        sv = next(s for s in order("O1")["stalls"] if s["stall_id"] == sid)
        check(f"柜台把 {sid} 迟到的提货回报记为已领（collected）",
              sv["line_statuses"] == ["collected"])

    # ---------------- 9. 停领：先发生者赢，库存释放、按原价计可退 ----------------
    banner("9. 停领/提货竞赛：摊位按实际先发生者裁决，柜台同步可退金额")
    # O6：三摊各一单，整单停领 -> 全部释放、按原单价全额可退 20。
    o6 = {"order_id": "O6", "tendered": 100, "stalls": [
        {"stall_id": "S1", "lines": [{"product_id": "tea", "qty": 1, "unit_price": 10}]},
        {"stall_id": "S2", "lines": [{"product_id": "bread", "qty": 2, "unit_price": 5}]}]}
    st, r6 = http_post(COUNTER, "/orders", o6)   # 20 元，找 80
    check("O6 成交（合计 20）", st == 200 and r6["status"] == "paid")
    tea_avail_before = avail("S1", "tea")[0]
    st, sp = http_post(COUNTER, "/orders/O6/stop", {})
    check("O6 整单停领全部确认，可退款 = 20（按原订单单价）",
          st == 200 and sp["refundable_total"] == 20
          and all(x["state"] == "confirmed" for x in sp["stop_request"]["stalls"]),
          json.dumps(sp, ensure_ascii=False))
    check("停领确认后预留释放回摊位库存（花茶可售量回升）",
          avail("S1", "tea")[0] == tea_avail_before + 1)
    st, bad = http_post(STALLS["S2"], "/collect", {
        "order_id": "O6", "stall_id": "S2", "counter_id": "C1",
        "lines": [{"product_id": "bread", "qty": 2, "unit_price": 5}],
        "amount": 10,
        "token": voucher("O6", "S2")["token"]})
    check("已停领订单不能再提货", st == 409, json.dumps(bad, ensure_ascii=False))

    # O7：S1 先提货；S2 在柜台停领时不可达 -> 待确认；恢复后先在 S2 提货，
    # 迟到的停领到达，摊位裁决仍是已领。
    o7 = {"order_id": "O7", "tendered": 100, "stalls": [
        {"stall_id": "S1", "lines": [{"product_id": "apple", "qty": 1, "unit_price": 3}]},
        {"stall_id": "S2", "lines": [{"product_id": "bread", "qty": 1, "unit_price": 5}]},
        {"stall_id": "S3", "lines": [{"product_id": "fan", "qty": 1, "unit_price": 7}]}]}
    st, r7 = http_post(COUNTER, "/orders", o7)   # 15 元，找 85
    check("O7 成交（合计 15）", st == 200 and r7["status"] == "paid",
          json.dumps(r7, ensure_ascii=False))
    st, _ = collect("O7", "S1")
    check("O7 在 S1 先提货成功", st == 200)
    stop(procs["s2.db"])
    st, sp = http_post(COUNTER, "/orders/O7/stop", {})
    check("S2 不可达：柜台显示待确认（stop_pending），S1 已领、S3 已停",
          st == 200 and any(x["state"] == "pending_confirmation"
                            for x in sp["stop_request"]["stalls"]),
          json.dumps(sp, ensure_ascii=False))
    start(S_PORTS["S2"], "stall.py", "s2.db")
    st, cl = collect("O7", "S2")
    check("恢复后顾客仍在 S2 凭凭据提到面包（停领尚未送达）",
          st == 200 and cl["status"] == "collected", json.dumps(cl, ensure_ascii=False))
    st, fl = http_post(COUNTER, "/sync/flush", {})
    check("柜台补送停领并收敛结果，outbox 清空", st == 200 and fl["pending"] == 0)
    v7 = order("O7")
    s1v = next(s for s in v7["stalls"] if s["stall_id"] == "S1")
    s2v = next(s for s in v7["stalls"] if s["stall_id"] == "S2")
    s3v = next(s for s in v7["stalls"] if s["stall_id"] == "S3")
    check("迟到停领不覆盖已发生的提货：S1/S2 均 collected，仅 S3 stopped",
          s1v["line_statuses"] == ["collected"]
          and s2v["line_statuses"] == ["collected"]
          and s3v["line_statuses"] == ["stopped"])
    check("O7 可退款仅含 S3 折扇 7 元（已领部分不可退）", v7["refundable_total"] == 7)

    # ---------------- 10. 退款：现金约束、可退余额、付不出可再办 ----------------
    banner("10. 退款只在原柜台按现金约束支付，可退未退金额保留")
    st, rf = http_post(COUNTER, "/orders/O6/refunds", {})
    check("O6 全额退 20（20 元一张即可，不动 1 元储备）",
          st == 200 and rf["amount"] == 20, json.dumps(rf, ensure_ascii=False))
    st, bad = http_post(COUNTER, "/orders/O6/refunds", {})
    check("可退余额用尽后再退被拒", st == 409, json.dumps(bad, ensure_ascii=False))
    st, bad = http_post(COUNTER, "/refunds",
                        {"receipt_id": order("O6")["receipt_id"], "amount": 5})
    check("原收据退款入口同样受该订单可退余额约束 -> 拒绝",
          st == 409, json.dumps(bad, ensure_ascii=False))

    # O7 可退 7 元：7=5+1+1，1 元全额储备 -> 凑不出；5 元可退，余 2 元挂账。
    st, bad = http_post(COUNTER, "/orders/O7/refunds", {"amount": 7})
    check("退 7 元需动用储备 1 元 -> 本次付不出，交易不成立",
          st == 409, json.dumps(bad, ensure_ascii=False))
    check("付不出时可退未退金额保留（仍为 7）", order("O7")["payable_now"] == 7)
    st, rf = http_post(COUNTER, "/orders/O7/refunds", {"amount": 5})
    check("先退能凑出的 5 元", st == 200 and rf["refundable_remaining"] == 2,
          json.dumps(rf, ensure_ascii=False))
    st, bad = http_post(COUNTER, "/orders/O7/refunds", {"amount": 2})
    check("余下 2 元仍凑不出，继续挂账可再办",
          st == 409 and order("O7")["payable_now"] == 2, json.dumps(bad, ensure_ascii=False))

    # 每日离线退款上限约束（O9：只投整 20 元、不带 1 元，确保退款仍受 1 元储备约束）。
    o9 = {"order_id": "O9", "tendered": 20, "stalls": [
        {"stall_id": "S3", "lines": [{"product_id": "lantern", "qty": 1,
                                      "unit_price": 15}]}]}
    st, r9 = http_post(COUNTER, "/orders", o9)   # 合计 15，找 5，全程不动 1 元
    check("O9 投 20、合计 15、找 5，成交且未给币匣带入任何 1 元",
          st == 200 and r9["status"] == "paid", json.dumps(r9, ensure_ascii=False))
    http_post(COUNTER, "/orders/O9/stop", {})
    check("O9 停领后可退款 15 元", order("O9")["refundable_total"] == 15)
    http_post(ACCT, "/caps/issue", {"terminal_id": "C1", "day": DAY, "cap": 5})
    http_post(COUNTER, "/caps/refresh", {})
    st, bad = http_post(COUNTER, "/orders/O9/refunds", {"amount": 15})
    check("超过当日离线退款上限 -> 拒付，可退金额不变",
          st == 409 and order("O9")["payable_now"] == 15, json.dumps(bad, ensure_ascii=False))
    http_post(ACCT, "/caps/issue", {"terminal_id": "C1", "day": DAY, "cap": 500})
    http_post(COUNTER, "/caps/refresh", {})
    st, bad = http_post(COUNTER, "/orders/O9/refunds", {"amount": 12})
    check("退 12 元（10+1+1）需动用储备 1 元 -> 依旧付不出",
          st == 409, json.dumps(bad, ensure_ascii=False))
    st, rf = http_post(COUNTER, "/orders/O9/refunds", {"amount": 10})
    check("改退 10 元成功，余 5 元挂账", st == 200 and rf["refundable_remaining"] == 5)

    # ---------------- 11. 各摊可先确认先退，不必等其他摊位 ----------------
    banner("11. 部分摊位先确认停领：可退部分先付，未决摊位不阻塞")
    # 先在全网正常时把 O8 收款出票（S1 花茶 10 + S3 灯笼 15 = 25，找 25）。
    o8 = {"order_id": "O8", "tendered": 50, "stalls": [
        {"stall_id": "S1", "lines": [{"product_id": "tea", "qty": 1, "unit_price": 10}]},
        {"stall_id": "S3", "lines": [{"product_id": "lantern", "qty": 1,
                                      "unit_price": 15}]}]}
    st, r8 = http_post(COUNTER, "/orders", o8)
    check("O8 在全网正常时成交（合计 25）", st == 200 and r8["status"] == "paid",
          json.dumps(r8, ensure_ascii=False))
    stop(procs["s3.db"])   # 之后申请停领时 S3 不可达
    st, sp = http_post(COUNTER, "/orders/O8/stop", {})
    check("S3 停机：S1 停领已确认、S3 待确认，当前可退仅 S1 的 10 元",
          st == 200 and order("O8")["refundable_total"] == 10,
          json.dumps(sp, ensure_ascii=False))
    st, rf = http_post(COUNTER, "/orders/O8/refunds", {})
    check("S1 的 10 元可退部分先行支付，不必等 S3",
          st == 200 and rf["amount"] == 10, json.dumps(rf, ensure_ascii=False))
    start(S_PORTS["S3"], "stall.py", "s3.db")
    http_post(COUNTER, "/sync/flush", {})
    check("S3 恢复确认停领后，可退款自动增加到 25，已退 10、待退 15",
          order("O8")["refundable_total"] == 25 and order("O8")["refunded_total"] == 10
          and order("O8")["payable_now"] == 15)

    # ---------------- 12. 恢复通信后会计核对、重启持久化总检 ----------------
    banner("12. 补报完成后会计核对柜台账，订单/退款重启不丢")
    st, fl = http_post(COUNTER, "/sync/flush", {})
    check("柜台 outbox 全部补报完成", st == 200 and fl["pending"] == 0)
    for sid in STALLS:
        st, fl = http_post(STALLS[sid], "/sync/flush", {})
        check(f"{sid} 提货回报 outbox 清空", st == 200 and fl["pending"] == 0)
    stop(procs["counter.db"])
    start(C_PORT, "counter.py", "counter.db")
    orders = http_get(COUNTER, "/orders")[1]
    paid_ids = {o["order_id"] for o in orders if o["status"] == "paid"}
    check("柜台重启后全部订单状态可查（O1、O4-O9 共 7 单 paid；O2/O3 failed）",
          paid_ids == {"O1", "O4", "O5", "O6", "O7", "O8", "O9"},
          json.dumps(sorted(paid_ids), ensure_ascii=False))
    check("O7 退款挂账（可退 7 已退 5、待退 2）重启后仍在",
          order("O7")["refunded_total"] == 5 and order("O7")["payable_now"] == 2)
    stl = http_get(ACCT, f"/settlements?terminal_id=C1&day={DAY}")[1]
    check("会计台核对柜台 7 张合单收据、4 笔退款（O6/O7/O9/O8）",
          stl["confirmed"]["receipt_count"] == 7
          and stl["confirmed"]["refund_count"] == 4,
          json.dumps(stl["confirmed"], ensure_ascii=False))
    snapshot = {"stall_products": {sid: stall_state(sid)["products"]
                                   for sid in STALLS},
                "counter_state": http_get(COUNTER, "/state")[1]}
    print(json.dumps(snapshot, ensure_ascii=False, indent=2))

    failed = [n for n, ok, _ in results if not ok]
    print("\n" + "#" * 72)
    print(f"检查 {len(results)} 项，通过 {len(results) - len(failed)} 项，失败 {len(failed)} 项")
    for n in failed:
        print("  FAIL:", n)
    if not failed:
        print("全部断言通过：跨摊原子预留、幂等收款出票、离线提货、停领竞赛、"
              "现金约束退款与重启续跑均符合业务规则。")
    print("#" * 72)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
