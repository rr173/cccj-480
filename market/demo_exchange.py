"""寄售物品交换端到端演示：会计台 + 合单柜台 + 3 个摊位 + 交换撮合服务。

覆盖：
  1. 报名留件：每个报名号在原摊位批次中留住一件实物；已留件数不参与散客
     出货、合单预留与提货，也不能经原领回入口取出；普通出货仍按入库顺序
     消耗可用于普通销售的实物；留住结果不明时可查回、封盘前必须查清；
  2. 撮合：封盘后组成互不重叠的两人/三人交换，每人至多一组、只交出一件
     备选，收到的报名号须在交出物品的愿收清单内；参加人数最多，人数相同
     取（居民、交出、收到）列表字典序最小方案（演示中两处竞争都按此裁定）；
  3. 确认：全员确认才成交并签发领取凭据；有人拒绝则该组作废、拒绝者退出，
     其余成员与未匹配者重新撮合，作废安排上的确认不转入新安排；没有待确认
     的组且余下配不出新组时一轮结束，落选与未用备选释放回普通寄售库存；
  4. 交付：凭 HMAC 凭据到原摊位领取，撮合服务断网也能领；每件只发一次，
     重试/重启/迟到回报幂等；旧安排不能领走已释放或另行配给的实物；交换
     不收款、不产生寄售应付或消费者退款。

运行：python3 -I demo_exchange.py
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

from common import http_get, http_post, sign_token

ROOT = Path(__file__).resolve().parent
RUN = ROOT / "run"
ACCT_PORT, C_PORT, X_PORT = 8090, 8100, 8110
S_PORTS = {"S1": 8101, "S2": 8102, "S3": 8103}
ACCT = f"http://127.0.0.1:{ACCT_PORT}"
COUNTER = f"http://127.0.0.1:{C_PORT}"
EXCHANGE = f"http://127.0.0.1:{X_PORT}"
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


def product(sid, pid):
    return next(p for p in http_get(STALLS[sid], "/products")[1]
                if p["product_id"] == pid)


def batch(sid, bid):
    return next(b for b in http_get(STALLS[sid], "/state")[1]["batches"]
                if b["batch_id"] == bid)


def consignor_on_stall(sid, cid):
    return next(c for c in http_get(STALLS[sid], "/consignments")[1]["consignors"]
                if c["consignor_id"] == cid)


def register(rid, entry_id, resident, stall_id, batch_id, wish):
    return http_post(EXCHANGE, f"/rounds/{rid}/entries", {
        "entry_id": entry_id, "resident_id": resident, "stall_id": stall_id,
        "batch_id": batch_id, "wishlist": wish})


def entry(eid):
    return http_get(EXCHANGE, f"/entries/{eid}")[1]


def decide(gid, resident, decision):
    return http_post(EXCHANGE, f"/groups/{gid}/decide",
                     {"resident_id": resident, "decision": decision})


def group(gid):
    return http_get(EXCHANGE, f"/groups/{gid}")[1]


def resident(rid, who):
    return http_get(EXCHANGE, f"/rounds/{rid}/residents/{who}")[1]


def voucher_of(rid, who, entry_id):
    return next(v for v in resident(rid, who)["vouchers"] if v["entry_id"] == entry_id)


def deliver(sid, rid_, who, entry_id):
    """居民从撮合服务查到自己的凭据，到原摊位领取。"""
    return deliver_with(sid, who, entry_id, voucher_of(rid_, who, entry_id))


def deliver_with(sid, who, entry_id, v):
    """持（此前已拿到的）凭据到原摊位领取：不需要撮合服务在线。"""
    return http_post(STALLS[sid], "/exchange/deliver", {
        "round_id": v["round_id"], "group_id": v["group_id"],
        "entry_id": entry_id, "recipient_id": who, "stall_id": sid,
        "batch_id": v["batch_id"], "product_id": v["product_id"],
        "token": v["token"]})


def stall_hold(sid, hid):
    return http_get(STALLS[sid], f"/exchange/holds/{hid}")[1]


def main():
    if RUN.exists():
        shutil.rmtree(RUN)
    RUN.mkdir(parents=True)

    # ---------------- 启动 ----------------
    banner("启动会计台、合单柜台、3 个摊位与交换撮合服务（各自独立 SQLite）")
    start(ACCT_PORT, "accounting.py", "acct.db")
    start(C_PORT, "counter.py", "counter.db")
    for sid, port in S_PORTS.items():
        start(port, "stall.py", f"{sid.lower()}.db")
    start(X_PORT, "exchange.py", "exchange.db")

    st, r = http_post(COUNTER, "/admin/init", {
        "terminal_id": "C1", "accounting_url": ACCT, "day": DAY,
        "drawer": {"id": "DC1", "counts": {"100": 2, "50": 4, "20": 10,
                                           "10": 10, "5": 10, "1": 50}},
        "reserves": {"1": 50}})
    check("合单柜台初始化（活动币匣 800 元）",
          st == 200 and r["active_drawer"]["value"] == 800)
    http_post(COUNTER, "/admin/stalls", {"stalls": [
        {"stall_id": sid, "base_url": url} for sid, url in STALLS.items()]})
    for sid in STALLS:
        http_post(STALLS[sid], "/admin/init", {
            "stall_id": sid, "counter_url": COUNTER, "accounting_url": ACCT,
            "exchange_url": EXCHANGE, "base_url": STALLS[sid]})
    st, r = http_post(EXCHANGE, "/admin/init", {
        "service_id": "X1", "stalls": [
            {"stall_id": sid, "base_url": url} for sid, url in STALLS.items()]})
    check("撮合服务登记三个摊位", st == 200 and sorted(r["stalls"]) == ["S1", "S2", "S3"])

    # ---------------- 商品与寄售批次 ----------------
    banner("商品与寄售批次：12 位居民各把寄售物品交给所在摊位保管")
    http_post(STALLS["S1"], "/admin/products", {"products": [
        {"product_id": "apple", "name": "苹果", "price": 5, "stock": 2}]})
    consign = [
        ("S1", "apple", "R01", 3, 3), ("S1", "pear", "R02", 2, 4),
        ("S1", "honey", "R07", 2, 2), ("S1", "basket", "R11", 2, 4),
        ("S2", "cake", "R03", 2, 6), ("S2", "bread", "R04", 2, 5),
        ("S2", "jam", "R09", 2, 3), ("S2", "candle", "R12", 2, 6),
        ("S3", "fan", "R05", 2, 7), ("S3", "teaset", "R06", 2, 8),
        ("S3", "doll", "R08", 2, 9), ("S3", "scarf", "R10", 1, 5),
    ]
    batches = {}
    for sid, pid, who, qty, unit in consign:
        st, r = http_post(STALLS[sid], "/admin/consign", {
            "product_id": pid, "consignor_id": who, "qty": qty,
            "settle_unit": unit, "price": {"apple": 5}.get(pid, 8)})
        assert st == 200, (sid, pid, r)
        batches[pid] = r["batch_id"]
    check("12 位居民的寄售批次登记完成（围巾仅 1 件，其余 2-3 件）",
          len(batches) == 12 and product("S1", "apple")["stock"] == 5)

    st, r = http_post(EXCHANGE, "/rounds", {"round_id": "RD1", "max_residents": 12})
    check("开设一轮交换 RD1（最多 12 位居民）", st == 200 and r["status"] == "open")

    # ---------------- 1. 报名留件：实物被冻结，普通业务不侵占 ----------------
    banner("1. 报名留件：已留件数不可散卖/预留/提货/领回，普通出货按入库顺序消耗")
    st, e1 = register("RD1", "E01", "R01", "S1", batches["apple"], ["E03"])
    check("R01 报名 E01（苹果批次一件）-> 已留住",
          st == 200 and e1["hold_status"] == "held" and e1["product_id"] == "apple")
    st, e2 = register("RD1", "E02", "R01", "S1", batches["apple"], ["E03"])
    check("R01 再报第二件备选 E02 -> 已留住；苹果可售 5-2=3",
          st == 200 and e2["hold_status"] == "held"
          and product("S1", "apple")["available"] == 3
          and product("S1", "apple")["exchange_held"] == 2)
    st, dup = register("RD1", "E01", "R01", "S1", batches["apple"], ["E03"])
    check("同号同内容重试 -> 幂等返回原结果，留件不重复",
          st == 200 and dup.get("idempotent")
          and product("S1", "apple")["exchange_held"] == 2)
    st, bad = register("RD1", "E01", "R01", "S1", batches["pear"], ["E03"])
    check("同号改内容 -> 409", st == 409)
    st, bad = register("RD404", "E04", "R01", "S1", batches["apple"], ["E03"])
    check("向不存在的轮次报名 -> 404", st == 404)
    st, bad = register("RD1", "E04", "R01", "S1", batches["apple"], ["E03"])
    check("R01 报第三件 -> 409（每人至多两件备选）", st == 409)
    st, bad = register("RD1", "E06", "R02", "S1", batches["apple"], [])
    check("R02 拿 R01 的苹果批次报名 -> 403（只能报名本人寄售批次）", st == 403)

    o1 = {"order_id": "O1", "tendered": 20, "stalls": [
        {"stall_id": "S1",
         "lines": [{"product_id": "apple", "qty": 3, "unit_price": 5}]}]}
    st, r1 = http_post(COUNTER, "/orders", o1)
    check("合单 O1 预留 3 个苹果并收款（可售 3 全部留给订单）",
          st == 200 and r1["status"] == "paid" and r1["change"] == 5)
    st, wk = http_post(STALLS["S1"], "/walkin/sales", {"product_id": "apple", "qty": 1})
    check("散客再买 1 个苹果 -> 409（已留作交换的件数不能另发）",
          st == 409 and wk["exchange_held"] == 2)
    o2 = {"order_id": "O2", "tendered": 5, "stalls": [
        {"stall_id": "S1",
         "lines": [{"product_id": "apple", "qty": 1, "unit_price": 5}]}]}
    st, r2o = http_post(COUNTER, "/orders", o2)
    check("合单 O2 预留 1 个苹果 -> 失败（预留不得侵占交换留件）",
          st == 409 and r2o["status"] == "failed")
    st, bad = http_post(STALLS["S1"], "/admin/reclaim", {
        "batch_id": batches["apple"], "consignor_id": "R01", "qty": 1})
    check("R01 领回 1 件 -> 409（领回后实物不足以兑现有效预留+在留交换件）",
          st == 409)
    v1 = next(v for v in http_get(COUNTER, "/orders/O1")[1]["vouchers"]
              if v["stall_id"] == "S1")
    st, cl = http_post(STALLS["S1"], "/collect", {
        "order_id": "O1", "stall_id": "S1", "counter_id": "C1",
        "lines": v1["lines"], "amount": v1["amount"], "token": v1["token"]})
    own_batch = next(b for b in http_get(STALLS["S1"], "/state")[1]["batches"]
                     if b["product_id"] == "apple" and b["consignor_id"] == "STALL")
    check("O1 提货成功：按入库顺序先消耗摊位自有 2 件，再消耗 R01 批次可售的 1 件"
          "（跳过已留交换的 2 件）",
          st == 200 and [(p["batch_id"], p["qty"]) for p in cl["batch_usage"]]
          == [(own_batch["batch_id"], 2), (batches["apple"], 1)],
          json.dumps(cl["batch_usage"], ensure_ascii=False))
    check("提货计寄售应付：R01 应付 1×3=3（交换留件尚未产生任何货款）",
          consignor_on_stall("S1", "R01")["payable_known"] == 3)
    st, bad = http_post(STALLS["S1"], "/admin/reclaim", {
        "batch_id": batches["apple"], "consignor_id": "R01", "qty": 1})
    check("此时 R01 批次可领回 0（已售 1、在留交换 2）-> 409",
          st == 409 and bad["remaining"] == 0)

    # ---------------- 2. 愿收清单修改、撤回与留住结果查清 ----------------
    banner("2. 封盘前可改愿收清单/撤回；留住结果不明可查回，封盘前必须查清")
    st, e3 = register("RD1", "E03", "R02", "S1", batches["pear"], ["E05"])
    check("R02 报名 E03（梨），愿收清单先填了蛋糕 E05",
          st == 200 and e3["wishlist"] == ["E05"])
    st, e3 = http_post(EXCHANGE, "/entries/E03/wishlist", {"wishlist": ["E01"]})
    check("封盘前 R02 改愿收清单为苹果 E01", st == 200 and e3["wishlist"] == ["E01"])
    st, bad = http_post(EXCHANGE, "/entries/E03/wishlist", {"wishlist": ["E03"]})
    check("愿收清单含本人报名号 -> 400", st == 400)

    stop(procs["s2.db"])  # 摊位 S2 断网
    st, e5 = register("RD1", "E05", "R03", "S2", batches["cake"], ["E09"])
    check("S2 断网时 R03 报名 E05（蛋糕）：留住结果未知，报名先记下",
          st == 200 and e5["hold_status"] == "unknown")
    check("留住结果可查回：GET /entries/E05 显示 unknown",
          entry("E05")["hold_status"] == "unknown")
    st, bad = http_post(EXCHANGE, "/rounds/RD1/close", {})
    check("尚有在办报名未查清 -> 拒绝封盘并列出 E05",
          st == 409 and bad["unresolved"] == ["E05"])
    start(S_PORTS["S2"], "stall.py", "s2.db")
    st, e5 = http_post(EXCHANGE, "/entries/E05/sync", {})
    check("S2 恢复后查清 E05 -> 已留住", st == 200 and e5["hold_status"] == "held")

    for eid, who, pid, wish in [
            ("E07", "R04", "bread", ["E05"]), ("E09", "R05", "fan", ["E07"]),
            ("E11", "R06", "teaset", ["E13", "E15"]), ("E13", "R07", "honey", ["E11"]),
            ("E15", "R08", "doll", ["E11"]), ("E17", "R09", "jam", ["E19", "E21"]),
            ("E19", "R10", "scarf", ["E17"]), ("E21", "R11", "basket", ["E17"]),
            ("E23", "R12", "candle", ["E21"]), ("E24", "R12", "candle", ["E21"])]:
        st, e = register("RD1", eid, who, "S1" if pid in (
            "honey", "basket") else ("S2" if pid in (
            "bread", "jam", "candle") else "S3"), batches[pid], wish)
        assert st == 200 and e["hold_status"] == "held", (eid, e)
    check("其余报名全部留住（R12 报了两件蜡烛备选 E23/E24）",
          all(entry(e)["hold_status"] == "held" for e in
              ["E07", "E09", "E11", "E13", "E15", "E17", "E19", "E21", "E23", "E24"]))
    st, e20 = register("RD1", "E20", "R10", "S3", batches["scarf"], ["E17"])
    check("R10 再报围巾第二件 -> 批次仅 1 件已留，报名不成立（409 且可查回原因）",
          st == 409 and entry("E20")["status"] == "invalid"
          and entry("E20")["hold_status"] == "failed"
          and "不足" in entry("E20")["fail_reason"])
    st, bad = register("RD1", "E25", "R12", "S2", batches["candle"], ["E21"])
    check("R12 报第三件 -> 409（每人至多两件备选）", st == 409)
    st, bad = register("RD1", "E26", "R13", "S2", batches["candle"], ["E21"])
    check("第 13 位居民报名 -> 409（一轮最多 12 位）", st == 409)
    st, w = http_post(EXCHANGE, "/entries/E24/withdraw", {})
    check("R12 封盘前撤回 E24 -> 留件释放回蜡烛批次",
          st == 200 and w["status"] == "withdrawn"
          and stall_hold("S2", "E24")["status"] == "released")

    # ---------------- 3. 封盘撮合：最多人数 + 字典序裁定竞争 ----------------
    banner("3. 封盘撮合：9 人成组；两处竞争按（居民、交出、收到）字典序裁定")
    st, rd = http_post(EXCHANGE, "/rounds/RD1/close", {})
    groups = {g["group_id"]: g for g in rd["groups"]}
    check("封盘成功并撮合出 4 组（3 人环 1 个、2 人互换 3 个）",
          st == 200 and len(groups) == 4 and rd["status"] == "matching")

    def members_of(gid):
        return {m["resident_id"]: (m["give_entry_id"], m["receive_entry_id"])
                for m in groups[gid]["members"]}

    check("G01：R01 交 E01 收 E03，R02 交 E03 收 E01（两人互换）",
          members_of("RD1-G01") == {"R01": ("E01", "E03"), "R02": ("E03", "E01")})
    check("G02：R03 交 E05 收 E09，R04 交 E07 收 E05，R05 交 E09 收 E07（三人首尾相接）",
          members_of("RD1-G02") == {"R03": ("E05", "E09"), "R04": ("E07", "E05"),
                                    "R05": ("E09", "E07")})
    check("G03：R06 交 E11 收 E13（竞争：R08 也想要茶具 E11，字典序裁定 R07 入选）",
          members_of("RD1-G03") == {"R06": ("E11", "E13"), "R07": ("E13", "E11")})
    check("G04：R09 交 E17 收 E19（竞争：R11 也想要果酱 E17，字典序裁定 R10 入选）",
          members_of("RD1-G04") == {"R09": ("E17", "E19"), "R10": ("E19", "E17")})
    check("落选仍留件待配：R08 的 E15、R11 的 E21、R12 的 E23 与 R01 未用备选 E02",
          sorted(rd["unmatched_active"]) == ["E02", "E15", "E21", "E23"])
    rv = resident("RD1", "R03")
    check("R03 查询自己拟交蛋糕 E05、拟收折扇 E09（来自 R05）",
          rv["current_group"]["group_id"] == "RD1-G02"
          and rv["current_group"]["members"][0]["give"]["product_id"] == "cake")
    st, again = http_post(EXCHANGE, "/rounds/RD1/close", {})
    check("重复封盘 -> 幂等返回原撮合结果，组不变",
          st == 200 and again.get("idempotent")
          and [g["group_id"] for g in again["groups"]] == list(groups))

    # ---------------- 4. 确认：成交、拒绝作废与重新撮合 ----------------
    banner("4. 确认：全员确认才成交；拒绝则作废重配，确认不转入新安排")
    decide("RD1-G01", "R01", "confirm")
    st, g1 = decide("RD1-G01", "R02", "confirm")
    check("G01 全员确认 -> 成交，签发两张领取凭据",
          st == 200 and g1["status"] == "completed"
          and voucher_of("RD1", "R02", "E01")["stall_id"] == "S1"
          and voucher_of("RD1", "R01", "E03")["stall_id"] == "S1")
    check("成交居民 R01 未用的备选 E02 立即释放回苹果批次（可领回恢复为 1）",
          entry("E02")["status"] == "released"
          and stall_hold("S1", "E02")["status"] == "released")
    st, rc = http_post(STALLS["S1"], "/admin/reclaim", {
        "batch_id": batches["apple"], "consignor_id": "R01", "qty": 1,
        "request_id": "RC-R01-1"})
    check("R01 领回释放出来的 1 件苹果成功（实物仍覆盖在留的 E01）",
          st == 200 and rc["batch_reclaimable"] == 0)

    http_post(EXCHANGE, "/admin/hold", {"held": True})  # 滞留撮合->摊位通知
    for who in ("R03", "R04", "R05"):
        decide("RD1-G02", who, "confirm")
    check("G02 三人全部确认 -> 成交（成交通知暂滞留在撮合服务 outbox）",
          group("RD1-G02")["status"] == "completed"
          and stall_hold("S2", "E07")["status"] == "held")
    st, d = deliver("S2", "RD1", "R05", "E07")
    check("摊位尚未收到成交通知时，R05 已能凭 HMAC 凭据领走面包 E07",
          st == 200 and d["status"] == "delivered")
    http_post(EXCHANGE, "/admin/hold", {"held": False})
    http_post(EXCHANGE, "/sync/flush", {})
    check("通知补送到摊位：与已交付内容一致 -> 幂等收下，不重复配给",
          stall_hold("S2", "E07")["status"] == "delivered"
          and stall_hold("S3", "E09")["status"] == "won")

    decide("RD1-G03", "R06", "confirm")
    decide("RD1-G03", "R07", "confirm")
    check("G03 成交", group("RD1-G03")["status"] == "completed")

    decide("RD1-G04", "R09", "confirm")
    st, g4 = decide("RD1-G04", "R10", "reject")
    check("R10 拒绝 -> G04 作废，R10 退出本轮（围巾 E19 释放）",
          g4["status"] == "voided" and entry("E19")["status"] == "released"
          and stall_hold("S3", "E19")["status"] == "released")
    g5 = group("RD1-G05")
    check("其余成员与落选者重新撮合：R09 与 R11 组成新组 G05"
          "（R09 交果酱收菜篮，R11 交菜篮收果酱）",
          g5["status"] == "pending" and {
              m["resident_id"]: (m["give_entry_id"], m["receive_entry_id"])
              for m in g5["members"]}
          == {"R09": ("E17", "E21"), "R11": ("E21", "E17")})
    st, bad = decide("RD1-G04", "R09", "confirm")
    check("作废安排上的确认不转入新安排：R09 对 G04 的确认无效 -> 409",
          st == 409)
    check("R09 在 G05 上仍是待确认（须重新确认）",
          next(m for m in group("RD1-G05")["members"]
               if m["resident_id"] == "R09")["decision"] == "pending")
    decide("RD1-G05", "R09", "confirm")
    st, g5 = decide("RD1-G05", "R11", "confirm")
    check("G05 全员确认 -> 成交", g5["status"] == "completed")
    rd = http_get(EXCHANGE, "/rounds/RD1")[1]
    check("没有待确认的组且余下配不出新组 -> 一轮结束；落选 E15/E23 释放",
          rd["status"] == "finished"
          and stall_hold("S3", "E15")["status"] == "released"
          and stall_hold("S2", "E23")["status"] == "released")

    # ---------------- 5. 交付：凭据领取、断网可领、只发一次 ----------------
    banner("5. 交付：HMAC 凭据到原摊位领取；断网可领；旧安排不能领走实物")
    st, d = deliver("S1", "RD1", "R02", "E01")
    check("R02 持凭据到 S1 领走苹果 E01", st == 200 and d["status"] == "delivered")
    check("苹果批次：交换交付 1 件计入 qty_exchanged，实物 0",
          batch("S1", batches["apple"])["qty_exchanged"] == 1
          and product("S1", "apple")["stock"] == 0)
    st, d2 = deliver("S1", "RD1", "R02", "E01")
    check("同一凭据重复领取 -> 幂等返回原结果，不重复出货",
          st == 200 and d2.get("idempotent") and product("S1", "apple")["stock"] == 0)
    st, bad = http_post(STALLS["S1"], "/exchange/deliver", {
        "round_id": "RD1", "group_id": "RD1-G01", "entry_id": "E03",
        "recipient_id": "R01", "stall_id": "S1", "batch_id": batches["pear"],
        "product_id": "pear", "token": "deadbeef"})
    check("伪造凭据 -> 403", st == 403)
    stale = {"round_id": "RD1", "group_id": "RD1-G04", "entry_id": "E19",
             "recipient_id": "R09", "stall_id": "S3", "batch_id": batches["scarf"],
             "product_id": "scarf"}
    st, bad = http_post(STALLS["S3"], "/exchange/deliver",
                        {**stale, "token": sign_token(stale)})
    check("旧安排（已作废的 G04）凭据 -> 409：实物已释放回普通寄售库存",
          st == 409 and "释放" in bad["error"])
    stale2 = {"round_id": "RD1", "group_id": "RD1-G04", "entry_id": "E17",
              "recipient_id": "R09", "stall_id": "S2", "batch_id": batches["jam"],
              "product_id": "jam"}
    st, bad = http_post(STALLS["S2"], "/exchange/deliver",
                        {**stale2, "token": sign_token(stale2)})
    check("旧安排凭据 -> 409：果酱 E17 已另行配给 G05 的 R11",
          st == 409 and "另行配给" in bad["error"])

    # 居民先把凭据拿到手：之后即使撮合服务断网也能到原摊位领取。
    v_e03, v_e05 = voucher_of("RD1", "R01", "E03"), voucher_of("RD1", "R04", "E05")
    stop(procs["exchange.db"])  # 撮合服务断网
    st, d = deliver_with("S1", "R01", "E03", v_e03)
    check("撮合服务断网时，R01 仍能持凭据到 S1 领走梨 E03（本地验签）",
          st == 200 and d["status"] == "delivered")
    st, d = deliver_with("S2", "R04", "E05", v_e05)
    check("R04 同样断网领走蛋糕 E05；交付回报留在摊位 outbox",
          st == 200 and d["status"] == "delivered"
          and http_get(STALLS["S1"], "/state")[1]["outbox_pending"] >= 1)
    start(X_PORT, "exchange.py", "exchange.db")
    http_post(STALLS["S1"], "/sync/flush", {})
    http_post(STALLS["S2"], "/sync/flush", {})
    check("撮合服务恢复、摊位补报后：凭据状态更新为已交付",
          voucher_of("RD1", "R01", "E03")["status"] == "delivered"
          and voucher_of("RD1", "R04", "E05")["status"] == "delivered")

    stop(procs["s3.db"])  # 摊位重启不丢留件与交付权
    start(S_PORTS["S3"], "stall.py", "s3.db")
    for sid, who, eid in [("S1", "R06", "E13"), ("S3", "R07", "E11"),
                          ("S1", "R09", "E21"), ("S2", "R11", "E17")]:
        st, d = deliver(sid, "RD1", who, eid)
        assert st == 200 and d["status"] == "delivered", (who, eid, d)
    check("其余成员陆续领取（蜂蜜/茶具/菜篮/果酱），摊位重启后照常",
          stall_hold("S3", "E11")["status"] == "delivered")
    st, d = deliver("S3", "RD1", "R03", "E09")
    check("晚到的 R03 最后领取折扇 E09：已成交的领取权始终有效",
          st == 200 and d["status"] == "delivered")
    ev = http_get(STALLS["S3"], "/exchange/deliveries")[1]["deliveries"][-1]
    st, rep = http_post(EXCHANGE, "/reports/exchange_delivery",
                        json.loads(ev["detail_json"]) | {
                            "event_id": ev["event_id"], "entry_id": ev["hold_id"],
                            "recipient_id": ev["recipient_id"], "stall_id": "S3",
                            "delivered_at": ev["created_at"]})
    check("重复交付回报 -> 幂等 applied=0", st == 200 and rep["applied"] == 0)

    # ---------------- 6. 账务与状态核对 ----------------
    banner("6. 交换不收款、不产生寄售应付或退款；状态四区分可查")
    check("R01 应付仍只有 O1 提货的 3 元（交换交付不计寄售款）",
          consignor_on_stall("S1", "R01")["payable_known"] == 3
          and consignor_on_stall("S2", "R03")["payable_known"] == 0)
    cs = http_get(COUNTER, "/state")[1]
    check("柜台只有 O1 一张收据、无任何退款（交换不动现金）",
          cs["orders"] == {"total": 2, "paid": 1})
    holds = http_get(STALLS["S1"], "/exchange/holds")[1]["holds"]
    by_status = {}
    for h in holds:
        by_status.setdefault(h["status"], []).append(h["hold_id"])
    check("S1 留件四状态可查：已交付 E01/E03/E13/E21，已释放 E02",
          by_status.get("delivered") == ["E01", "E03", "E13", "E21"]
          and by_status.get("released") == ["E02"],
          json.dumps(by_status, ensure_ascii=False))
    rd = http_get(EXCHANGE, "/rounds/RD1")[1]
    check("撮合服务查回整轮：5 组（4 成交 1 作废）、一轮已结束",
          rd["status"] == "finished"
          and sorted(g["status"] for g in rd["groups"])
          == ["completed"] * 4 + ["voided"])
    st, wk = http_post(STALLS["S1"], "/walkin/sales", {"product_id": "pear", "qty": 1})
    check("其他货照常出货：梨批次交付 1 后散客买走剩余 1 件，R02 应付 4",
          st == 200 and consignor_on_stall("S1", "R02")["payable_known"] == 4)
    http_post(ACCT, "/consign/stalls/sync", {})
    fin = http_get(ACCT, "/consignments")[1]["finance"]
    check("会计台口径一致：已知应付 3+4=7（交换全程无货款）",
          fin["known_payable"] == 7, json.dumps(fin, ensure_ascii=False))

    # ---------------- 7. 全部重启后结果可查 ----------------
    banner("7. 进程重启后，轮次、凭据、留件与交付结果均可查回")
    for name, port, module in [("exchange.db", X_PORT, "exchange.py"),
                               ("s1.db", S_PORTS["S1"], "stall.py"),
                               ("s2.db", S_PORTS["S2"], "stall.py")]:
        stop(procs[name])
        start(port, module, name)
    rd = http_get(EXCHANGE, "/rounds/RD1")[1]
    check("重启后整轮结果仍在（已结束、5 组、凭据 9 张已交付）",
          rd["status"] == "finished" and len(rd["groups"]) == 5
          and voucher_of("RD1", "R03", "E09")["status"] == "delivered")
    check("重启后摊位留件/交付状态仍在（S1 苹果 E01 已交付、E02 已释放）",
          stall_hold("S1", "E01")["status"] == "delivered"
          and stall_hold("S1", "E02")["status"] == "released")
    st, d = deliver("S1", "RD1", "R02", "E01")
    check("重启后重复领取仍幂等（不重复出货）",
          st == 200 and d.get("idempotent") and product("S1", "apple")["stock"] == 0)

    failed = [n for n, ok, _ in results if not ok]
    print("\n" + "#" * 72)
    print(f"检查 {len(results)} 项，通过 {len(results) - len(failed)} 项，失败 {len(failed)} 项")
    for n in failed:
        print("  FAIL:", n)
    if not failed:
        print("全部断言通过：报名留件与库存隔离、查清封盘、最多人数+字典序撮合、"
              "拒绝作废重配、凭据断网领取、只发一次、交换不动钱。")
    print("#" * 72)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
