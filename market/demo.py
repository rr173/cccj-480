"""端到端场景编排：两台独立终端进程 + 一台会计台（各自独立 SQLite）。

场景覆盖：
  A. 初始化、退款上限签发、找零储备约束（无合法组合则不成交、失败回滚）；
  B. 会计断线期间的离线付款/退款（本地 outbox 持久化，进程重启后补报）；
  C. 两台进程之间双向换匣：封存 -> HMAC 交接 -> 目标确认，在途不双算，
     迟到/重复交割不能让原台再用该匣，同实物不能换号重登；
  D. 日结：已核对交易、在途实物、未报离线退款金额上下界、锁定前置条件；
  E. 旧匣回执晚到/重报：幂等归原班次，不改成新台余额。

运行：python3 -I demo.py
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
ACCT_PORT, T1_PORT, T2_PORT = 8090, 8091, 8092
ACCT, T1, T2 = (f"http://127.0.0.1:{p}" for p in (ACCT_PORT, T1_PORT, T2_PORT))
DAY = "2026-12-07"

PASS, FAIL = "PASS", "FAIL"
results = []
procs = []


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
            return
        time.sleep(0.1)
    raise RuntimeError(f"{what} 未就绪")


def start(port, module, db_name):
    log = open(RUN / f"{Path(db_name).stem}.log", "ab")
    proc = subprocess.Popen(
        [sys.executable, "-I", str(ROOT / module), "--port", str(port),
         "--db", str(RUN / db_name)],
        cwd=ROOT, stdout=log, stderr=subprocess.STDOUT)
    procs.append(proc)
    wait(f"http://127.0.0.1:{port}", module)
    return proc


def stop(proc):
    if proc.poll() is None:
        proc.send_signal(signal.SIGTERM)
        proc.wait(timeout=10)


def cleanup():
    for p in procs:
        stop(p)


atexit.register(cleanup)


def acct_state():
    return http_get(ACCT, "/state")[1]


def settle(tid):
    return http_get(ACCT, f"/settlements?terminal_id={tid}&day={DAY}")[1]


def main():
    if RUN.exists():
        shutil.rmtree(RUN)
    RUN.mkdir(parents=True)

    # ---------------- 启动三个独立进程 ----------------
    banner("启动会计台与两台独立终端（每个进程一个 SQLite 文件）")
    acct = start(ACCT_PORT, "accounting.py", "accounting.db")
    t1 = start(T1_PORT, "terminal.py", "t1.db")
    t2 = start(T2_PORT, "terminal.py", "t2.db")

    # D101：2×100,4×50,5×20,6×10,10×5,40×1 = 650；D202 合计 355。
    # 1 元张数全部纳入最低储备 -> 任何需要 1 元的找零/退款都无合法组合。
    d101 = {"100": 2, "50": 4, "20": 5, "10": 6, "5": 10, "1": 40}
    d202 = {"100": 1, "50": 2, "20": 3, "10": 4, "5": 6, "1": 25}
    reserves_t1 = {"5": 5, "1": 40}
    reserves_t2 = {"5": 5, "1": 25}
    st, r = http_post(T1, "/admin/init", {
        "terminal_id": "T1", "accounting_url": ACCT, "day": DAY,
        "drawer": {"id": "D101", "counts": d101}, "reserves": reserves_t1})
    check("T1 初始化币匣 D101（650 元，1 元全额留作储备）",
          st == 200 and r["active_drawer"]["value"] == 650, json.dumps(r, ensure_ascii=False))
    st, r = http_post(T2, "/admin/init", {
        "terminal_id": "T2", "accounting_url": ACCT, "day": DAY,
        "drawer": {"id": "D202", "counts": d202}, "reserves": reserves_t2})
    check("T2 初始化币匣 D202（355 元，1 元全额留作储备）",
          st == 200 and r["active_drawer"]["value"] == 355, json.dumps(r, ensure_ascii=False))

    http_post(ACCT, "/caps/issue", {"terminal_id": "T1", "day": DAY, "cap": 100})
    http_post(ACCT, "/caps/issue", {"terminal_id": "T2", "day": DAY, "cap": 80})
    for base in (T1, T2):
        http_post(base, "/caps/refresh", {})
    check("两台终端均已取得当日离线退款上限（T1=100, T2=80）",
          http_get(T1, "/state")[1]["caps"].get(DAY) == 100
          and http_get(T2, "/state")[1]["caps"].get(DAY) == 80)

    # ---------------- A. 付款找零 / 退款 / 储备约束 ----------------
    banner("A. 义卖付款找零、部分退款与最低找零储备")
    st, p1 = http_post(T1, "/payments", {"price": 65, "tendered": 100})   # 找 35
    check("付款 65 收 100 找 35，真实扣减面额", st == 200 and p1["change"] == 35,
          json.dumps(p1, ensure_ascii=False))
    st, p2 = http_post(T1, "/payments", {"price": 40, "tendered": 50})    # 找 10
    check("付款 40 收 50 找 10", st == 200 and p2["change"] == 10,
          json.dumps(p2, ensure_ascii=False))
    rid1, rid2 = p1["receipt_id"], p2["receipt_id"]

    st, rf = http_post(T1, "/refunds", {"receipt_id": rid1, "amount": 30})
    check(f"{rid1} 部分退款 30", st == 200, json.dumps(rf, ensure_ascii=False))
    st, rf = http_post(T1, "/refunds", {"receipt_id": rid2, "amount": 20})
    check(f"{rid2} 部分退款 20", st == 200, json.dumps(rf, ensure_ascii=False))
    st, rf = http_post(T1, "/refunds", {"receipt_id": rid2, "amount": 25})
    check("单收据累计退款超实收被拒（20+25 > 40）", st == 409,
          json.dumps(rf, ensure_ascii=False))
    # 1 元储备 20 张、5 元储备 5 张：4 元无法凑出（1 元无可用量）。
    st, bad = http_post(T1, "/payments", {"price": 96, "tendered": 100})
    check("找零 4 元无合法组合 -> 交易不成立", st == 409, json.dumps(bad, ensure_ascii=False))
    st, bad = http_post(T1, "/refunds", {"receipt_id": rid1, "amount": 4})
    check("退款 4 元无合法组合 -> 退款不成立", st == 409, json.dumps(bad, ensure_ascii=False))
    s1 = http_get(T1, "/state")[1]
    check("失败交易全部回滚：净销售 105、退款 50、无积压报告",
          s1["today"]["sales_net"] == 105 and s1["today"]["refunds"] == 50
          and s1["outbox_pending"] == 0, json.dumps(s1, ensure_ascii=False))

    # ---------------- B. 断连退款 / 进程重启 / 补报 ----------------
    banner("B. 会计断线：离线付款退款、终端进程重启、恢复后补报")
    http_post(ACCT, "/caps/issue", {"terminal_id": "T1", "day": DAY, "cap": 200})
    http_post(T1, "/caps/refresh", {})
    stop(acct)
    check("会计台已停止（模拟链路中断）", http_get(ACCT, "/health")[0] is None)

    st, op = http_post(T1, "/payments", {"price": 35, "tendered": 50})    # 找 15
    check("离线付款成交，报告进入本地 outbox", st == 200 and op["offline"] is True,
          json.dumps(op, ensure_ascii=False))
    rid3 = http_get(T1, "/receipts")[1][-1]["receipt_id"]
    st, orf = http_post(T1, "/refunds", {"receipt_id": rid3, "amount": 20})
    check("离线上限内退款 20 成功并持久化", st == 200 and orf["offline"] is True,
          json.dumps(orf, ensure_ascii=False))
    st, bad = http_post(T1, "/refunds", {"receipt_id": rid3, "amount": 20})
    check("离线状态超收据实收（20+20>35）仍被拒", st == 409,
          json.dumps(bad, ensure_ascii=False))
    st, bad = http_post(T1, "/payments", {"price": 96, "tendered": 100})
    check("离线下无合法找零组合依然不成交", st == 409, json.dumps(bad, ensure_ascii=False))

    stop(t1)
    t1 = start(T1_PORT, "terminal.py", "t1.db")
    s1 = http_get(T1, "/state")[1]
    check("终端进程重启后币匣余额、回执、退款上限仍可查",
          s1["active_drawer"] is not None and s1["today"]["receipts"] == 3
          and s1["caps"].get(DAY) == 200, json.dumps(s1, ensure_ascii=False))
    check("重启后未报事件仍保留在 outbox", s1["outbox_pending"] >= 2)

    acct = start(ACCT_PORT, "accounting.py", "accounting.db")
    st, fl = http_post(T1, "/sync/flush", {})
    check("会计恢复后 outbox 全部补报成功", st == 200 and fl["pending"] == 0,
          json.dumps(fl, ensure_ascii=False))
    stl = settle("T1")
    check("会计已核对 3 张收据、3 笔退款共 70 元",
          stl["confirmed"]["receipt_count"] == 3
          and stl["confirmed"]["refund_total"] == 70,
          json.dumps(stl["confirmed"], ensure_ascii=False))
    check("未报离线退款区间 = [0, 200-70=130]",
          stl["unreported_offline_refunds"]["lower_bound"] == 0
          and stl["unreported_offline_refunds"]["upper_bound"] == 130
          and stl["unreported_offline_refunds"]["issued_cap"] == 200)

    # ---------------- C. 两台进程双向换匣（离线在途未知） ----------------
    banner("C. 换匣：封存 -> HMAC 交接 -> 目标确认；在途不双算")
    stop(acct)  # 全程离线，先验证“交接状态未知”
    v101 = http_get(T1, "/state")[1]["active_drawer"]["value"]
    v202 = http_get(T2, "/state")[1]["active_drawer"]["value"]
    st, seal1 = http_post(T1, "/handoffs/seal",
                          {"drawer_id": "D101", "target_terminal": "T2"})
    check("T1 封存 D101，签明交接编号/数量/目标并 HMAC 签名",
          st == 200 and seal1["qty_total"] == v101, json.dumps(seal1, ensure_ascii=False))
    st, seal2 = http_post(T2, "/handoffs/seal",
                          {"drawer_id": "D202", "target_terminal": "T1"})
    check("T2 封存 D202", st == 200 and seal2["qty_total"] == v202,
          json.dumps(seal2, ensure_ascii=False))
    check("封存后两台活动位均为空",
          http_get(T1, "/state")[1]["active_drawer"] is None
          and http_get(T2, "/state")[1]["active_drawer"] is None)
    st, bad = http_post(T1, "/payments", {"price": 10, "tendered": 10})
    check("无活动币匣收款被拒（原台不能再用已封存的匣）", st == 409,
          json.dumps(bad, ensure_ascii=False))

    h1 = {"handoff_id": seal1["handoff_id"], "drawer_id": "D101",
          "source_terminal": "T1", "qty_total": seal1["qty_total"],
          "counts": seal1["counts"], "token": seal1["token"]}
    h2 = {"handoff_id": seal2["handoff_id"], "drawer_id": "D202",
          "source_terminal": "T2", "qty_total": seal2["qty_total"],
          "counts": seal2["counts"], "token": seal2["token"]}
    st, rcv = http_post(T2, "/handoffs/receive", h1)
    check("T2 验签签收 D101；会计未确认前状态 unknown",
          st == 200 and rcv["accounting_status"] == "unknown",
          json.dumps(rcv, ensure_ascii=False))
    st, dup = http_post(T2, "/handoffs/receive", h1)
    check("重复交割幂等返回，不重复入账", st == 200 and "重复" in dup["note"])
    st, bad = http_post(T2, "/handoffs/receive", dict(h1, token="0" * 64))
    check("错误令牌被拒", st == 403, json.dumps(bad, ensure_ascii=False))
    st, rcv = http_post(T1, "/handoffs/receive", h2)
    check("T1 验签签收 D202", st == 200, json.dumps(rcv, ensure_ascii=False))

    acct = start(ACCT_PORT, "accounting.py", "accounting.db")
    st, dlv = http_post(T1, "/handoffs/deliver", {"handoff_id": seal1["handoff_id"]})
    check("T1 补送申报，会计把 D101 记为在途 declared",
          st == 200 and dlv["accounting_status"] == "declared",
          json.dumps(dlv, ensure_ascii=False))
    ov = acct_state()
    row101 = next(d for d in ov["drawers"] if d["drawer_id"] == "D101")
    check("确认前 D101 为 in_transit，不计入任何一台活动余额",
          row101["status"] == "in_transit", json.dumps(row101, ensure_ascii=False))
    http_post(T2, "/sync/flush", {})
    http_post(T1, "/sync/flush", {})  # 含 D202 的申报与确认（乱序到达自动重试）
    time.sleep(0.3)
    ov = acct_state()
    row101 = next(d for d in ov["drawers"] if d["drawer_id"] == "D101")
    row202 = next(d for d in ov["drawers"] if d["drawer_id"] == "D202")
    check("双向换匣确认完成：D101->T2、D202->T1，内容从未双算",
          row101["status"] == "active" and row101["terminal_id"] == "T2"
          and row202["status"] == "active" and row202["terminal_id"] == "T1",
          json.dumps(ov["drawers"], ensure_ascii=False))
    st, bad = http_post(T1, "/handoffs/seal",
                        {"drawer_id": "D101", "target_terminal": "T2"})
    check("原台再次封存已交出的 D101 被拒", st == 409, json.dumps(bad, ensure_ascii=False))
    st, alias = http_post(ACCT, "/drawers/register",
                          {"terminal_id": "T1", "drawer_id": "D777",
                           "counts": seal1["counts"]})
    check("同一实物（封存时 D101 的真实明细）换编号 D777 重登被内容哈希拦截",
          st == 409, json.dumps(alias, ensure_ascii=False))

    # ---------------- D. 日结上下界与锁定 ----------------
    banner("D. 日结：未报回执拒绝锁定，报齐后锁定最终日结")
    http_post(T2, "/payments", {"price": 20, "tendered": 50})  # 先有一笔正常回报
    http_post(T2, "/admin/hold", {"event_type": "receipt_report", "held": True})
    http_post(T2, "/payments", {"price": 10, "tendered": 10})  # 该单被滞留
    st, e1 = http_post(T2, "/day/end", {"day": DAY})
    check("回执未报齐时 T2 锁定被拒", st == 409, json.dumps(e1, ensure_ascii=False))
    check("锁定失败后 T2 自动回到受理状态",
          http_get(T2, "/state")[1]["state"] == "accepting")
    http_post(T2, "/admin/hold", {"held": False})
    st, e2 = http_post(T2, "/day/end", {"day": DAY})
    check("回执报齐后 T2 日结锁定成功", st == 200 and e2.get("locked"),
          json.dumps(e2, ensure_ascii=False))
    st, e3 = http_post(T1, "/day/end", {"day": DAY})
    check("T1 当日回执全部已回报，日结锁定成功", st == 200 and e3.get("locked"),
          json.dumps(e3, ensure_ascii=False))

    # ---------------- E. 旧匣迟报 / 重报 ----------------
    banner("E. 旧匣回执晚到/重报：幂等归原班次，不改成新台余额")
    t2_value_before = http_get(T2, "/state")[1]["active_drawer"]["value"]
    st, late = http_post(T1, "/admin/recover-late", {"drawer_id": "D101", "day": DAY})
    check("T1 从旧匣 D101 重放当日全部回执与退款（3+3=6 条）",
          st == 200 and late["replayed"] == 6, json.dumps(late, ensure_ascii=False))
    stl_t1, stl_t2 = settle("T1"), settle("T2")
    check("重报全部幂等：T1 锁定计数不变（3 收据/3 退款，无 late 新单）",
          stl_t1["confirmed"]["receipt_count"] == 3
          and stl_t1["confirmed"]["refund_count"] == 3
          and stl_t1["late_reports"] == {"receipts": 0, "refunds": 0},
          json.dumps(stl_t1, ensure_ascii=False))
    check("旧台迟报不改变新台 T2 余额与交易数",
          http_get(T2, "/state")[1]["active_drawer"]["value"] == t2_value_before
          and stl_t2["confirmed"]["receipt_count"] == 2,
          json.dumps(stl_t2, ensure_ascii=False))
    check("迟报回执归属仍是原终端原班次 T1，未挂到 T2",
          stl_t1["confirmed"]["receipt_count"] == 3
          and stl_t2["late_reports"] == {"receipts": 0, "refunds": 0})

    # 真正的晚到新单：锁定后补录，先滞留再补报，会计标记 is_late 仍归原班次。
    http_post(T1, "/admin/hold", {"held": True})
    http_post(T1, "/day/open", {"day": DAY})  # 教学演练：恢复受理做补录
    st, pe = http_post(T1, "/payments", {"price": 10, "tendered": 10})
    check("补录单在滞留状态下持久化", st == 200 and pe["offline"] is True)
    st, e4 = http_post(T1, "/day/end", {"day": DAY})
    check("存在未报补录单时重新锁定被拒", st == 409, json.dumps(e4, ensure_ascii=False))
    http_post(T1, "/admin/hold", {"held": False})
    st, e5 = http_post(T1, "/day/end", {"day": DAY})
    check("晚到单报出后锁定成功，会计标记 1 条 late 且仍归 T1 原班次",
          st == 200 and settle("T1")["late_reports"]["receipts"] == 1
          and settle("T2")["late_reports"] == {"receipts": 0, "refunds": 0},
          json.dumps(e5, ensure_ascii=False))

    # ---------------- 最终账实快照 ----------------
    banner("最终账实核对快照")
    snapshot = {
        "accounting_overview": acct_state(),
        "T1_settlement": settle("T1"),
        "T2_settlement": settle("T2"),
        "T1_local_state": http_get(T1, "/state")[1],
        "T2_local_state": http_get(T2, "/state")[1],
    }
    print(json.dumps(snapshot, ensure_ascii=False, indent=2, default=str))

    failed = [n for n, ok, _ in results if not ok]
    print("\n" + "#" * 72)
    print(f"检查 {len(results)} 项，通过 {len(results) - len(failed)} 项，失败 {len(failed)} 项")
    for n in failed:
        print("  FAIL:", n)
    if not failed:
        print("全部断言通过：账实相符、在途不双算、迟报归原班次、失败交易不成交。")
    print("#" * 72)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
