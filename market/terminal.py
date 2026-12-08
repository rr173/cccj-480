"""现金教学终端（独立进程 + 独立 SQLite）。

职责：
  * 义卖付款找零：真实扣减面额、保持每面额最低找零储备，无合法组合则不成交；
  * 部分退款：引用本台收据，累计不超实收，受会计签发的每日离线退款上限约束；
  * 币匣交接：源台封存实物、签发交接令牌，目标台 HMAC 核验后签收；
  * 断线可用：报告进入本地 outbox，恢复后补报；重启后余额与回执均可查；
  * 日结：结束受理并确认当日全部回执已报，才请求会计锁定最终日结。
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import (DENOMS, drawer_value, find_change, http_get, http_post, now_iso,
                    open_db, sign_token, verify_token)

DDL = """
CREATE TABLE IF NOT EXISTS meta(
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS drawers(
  drawer_id TEXT PRIMARY KEY,
  status TEXT NOT NULL,                 -- active / sealed / active_pending_confirm
  counts_json TEXT NOT NULL,
  reserves_json TEXT NOT NULL DEFAULT '{}',
  source_terminal TEXT,
  sealed_day TEXT,
  sealed_at TEXT,
  handoff_id TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS drawer_events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  drawer_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  detail_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS receipts(
  receipt_id TEXT PRIMARY KEY,
  day TEXT NOT NULL,
  seq INTEGER NOT NULL,
  price INTEGER NOT NULL,
  tendered INTEGER NOT NULL,
  change INTEGER NOT NULL,
  net_received INTEGER NOT NULL,
  refunded_total INTEGER NOT NULL DEFAULT 0,
  drawer_id TEXT NOT NULL,
  reported INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS refunds(
  refund_id TEXT PRIMARY KEY,
  receipt_id TEXT NOT NULL,
  day TEXT NOT NULL,
  amount INTEGER NOT NULL,
  drawer_id TEXT NOT NULL,
  reported INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS daily_caps(
  day TEXT PRIMARY KEY,
  cap INTEGER NOT NULL
);
CREATE TABLE IF NOT EXISTS handoffs(
  handoff_id TEXT PRIMARY KEY,
  drawer_id TEXT NOT NULL,
  source_terminal TEXT NOT NULL,
  target_terminal TEXT NOT NULL,
  qty_total INTEGER NOT NULL,
  counts_json TEXT NOT NULL,
  token TEXT NOT NULL,
  status TEXT NOT NULL,                 -- sealed / delivered / confirmed
  accounting_status TEXT NOT NULL,      -- unknown / declared / confirmed
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_type TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending', -- pending / sent
  held INTEGER NOT NULL DEFAULT 0,
  attempts INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL
);
-- 寄售结款：会计批准时绑定申请号/寄售人/金额/本台，批准后断线也能本地付款。
CREATE TABLE IF NOT EXISTS consign_payouts(
  request_id TEXT PRIMARY KEY,
  consignor_id TEXT NOT NULL,
  amount INTEGER NOT NULL,
  terminal_id TEXT NOT NULL,            -- 会计批准绑定的付款终端
  status TEXT NOT NULL,                 -- approved / paid / cancelled
  receipt_id TEXT,
  drawer_id TEXT,
  day TEXT,
  paid_at TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
-- 与顾客退款完全分离的结款凭据：独立编号、独立币匣归属与实际付款日期。
CREATE TABLE IF NOT EXISTS consign_payout_receipts(
  receipt_id TEXT PRIMARY KEY,
  request_id TEXT NOT NULL,
  consignor_id TEXT NOT NULL,
  amount INTEGER NOT NULL,
  day TEXT NOT NULL,
  drawer_id TEXT NOT NULL,
  combo_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);
"""


class Terminal:
    def __init__(self, db_path: str):
        self.db = open_db(db_path)
        self.db.executescript(DDL)
        self.lock = threading.RLock()

    # ---------- 基础辅助 ----------
    def meta_get(self, key, default=None):
        row = self.db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default

    def meta_set(self, key, value):
        self.db.execute(
            "INSERT INTO meta(key,value) VALUES(?,?) "
            "ON CONFLICT(key) DO UPDATE SET value=excluded.value", (key, str(value)))

    def next_seq(self, name) -> int:
        cur = self.db.execute(
            "INSERT INTO meta(key,value) VALUES(?,1) "
            "ON CONFLICT(key) DO UPDATE SET value=value+1", (f"seq_{name}",))
        row = self.db.execute("SELECT value FROM meta WHERE key=?", (f"seq_{name}",)).fetchone()
        return int(row["value"])

    def get_drawer(self, drawer_id):
        row = self.db.execute("SELECT * FROM drawers WHERE drawer_id=?", (drawer_id,)).fetchone()
        if not row:
            return None
        d = dict(row)
        d["counts"] = {int(k): v for k, v in json.loads(d["counts_json"]).items()}
        d["reserves"] = {int(k): v for k, v in json.loads(d["reserves_json"]).items()}
        return d

    def active_drawer(self):
        did = self.meta_get("active_drawer_id")
        return self.get_drawer(did) if did else None

    def save_counts(self, drawer_id, counts):
        self.db.execute("UPDATE drawers SET counts_json=? WHERE drawer_id=?",
                        (json.dumps(counts), drawer_id))

    def log_event(self, drawer_id, kind, detail):
        self.db.execute(
            "INSERT INTO drawer_events(drawer_id,kind,detail_json,created_at) VALUES(?,?,?,?)",
            (drawer_id, kind, json.dumps(detail, ensure_ascii=False), now_iso()))

    def enqueue(self, event_type, payload):
        held = 1 if self.meta_get("hold_new") == "1" else 0
        self.db.execute(
            "INSERT INTO outbox(event_type,payload_json,held,created_at) VALUES(?,?,?,?)",
            (event_type, json.dumps(payload, ensure_ascii=False), held, now_iso()))

    def accounting_url(self):
        return self.meta_get("accounting_url")

    # ---------- 初始化 / 班次 ----------
    def admin_init(self, p):
        with self.lock:
            existing = self.meta_get("terminal_id")
            if existing and existing != p["terminal_id"]:
                return 409, {"error": f"本库已属于终端 {existing}，不能改号"}
            if not existing:
                self.meta_set("terminal_id", p["terminal_id"])
                self.meta_set("state", "accepting")
                self.meta_set("business_day", p.get("day", "2026-12-07"))
                self.meta_set("accounting_url", p["accounting_url"])
                did = p["drawer"]["id"]
                counts = {int(k): int(v) for k, v in p["drawer"]["counts"].items()}
                reserves = {int(k): int(v) for k, v in p.get("reserves", {}).items()}
                self.db.execute(
                    "INSERT INTO drawers(drawer_id,status,counts_json,reserves_json,"
                    "source_terminal,created_at) VALUES(?,?,?,?,?,?)",
                    (did, "active", json.dumps(counts), json.dumps(reserves),
                     p["terminal_id"], now_iso()))
                self.meta_set("active_drawer_id", did)
                self.log_event(did, "registered", {"counts": counts})
                # 向会计登记终端与实物币匣；断线则入 outbox 补报。
                self.enqueue("terminal_register", {"terminal_id": p["terminal_id"]})
                self.enqueue("drawer_register", {
                    "terminal_id": p["terminal_id"], "drawer_id": did, "counts": counts})
                if p.get("base_url"):
                    self.meta_set("base_url", p["base_url"])
                    self.enqueue("terminal_url", {"terminal_id": p["terminal_id"],
                                                  "base_url": p["base_url"]})
                self.flush_outbox()
            return 200, self.state_payload()

    def open_day(self, p):
        with self.lock:
            self.meta_set("business_day", p["day"])
            self.meta_set("state", "accepting")
            self.refresh_cap()
            return 200, {"day": p["day"], "state": "accepting",
                         "caps": self.caps_payload()}

    def refresh_cap(self):
        url = self.accounting_url()
        tid = self.meta_get("terminal_id")
        day = self.meta_get("business_day")
        if not url:
            return None
        status, body = http_post(url, "/caps/query",
                                 {"terminal_id": tid, "day": day}, timeout=3)
        if status == 200 and body.get("cap") is not None:
            self.db.execute(
                "INSERT INTO daily_caps(day,cap) VALUES(?,?) "
                "ON CONFLICT(day) DO UPDATE SET cap=excluded.cap", (day, body["cap"]))
            return body["cap"]
        return None

    def caps_payload(self):
        return {r["day"]: r["cap"] for r in
                self.db.execute("SELECT day,cap FROM daily_caps").fetchall()}

    # ---------- 付款找零 ----------
    def payment(self, p):
        with self.lock:
            if self.meta_get("state") != "accepting":
                return 409, {"error": "终端未处于受理状态，不能收款"}
            drawer = self.active_drawer()
            if not drawer:
                return 409, {"error": "本机没有活动币匣，不能收款（封存后须等新匣）"}
            price, tendered = int(p["price"]), int(p["tendered"])
            if tendered < price:
                return 400, {"error": "付款不足"}
            # 顾客投入的面额组合：显式传入，否则按最大面额贪心拆解。
            paid = p.get("paid_breakdown")
            if paid is None:
                paid, remain = {}, tendered
                for d in DENOMS:
                    if remain >= d:
                        paid[d], remain = divmod(remain, d)
                paid = {d: n for d, n in paid.items() if n}
            else:
                paid = {int(k): int(v) for k, v in paid.items()}
                if sum(d * n for d, n in paid.items()) != tendered:
                    return 400, {"error": "投入面额合计与 tendered 不符"}
            change = tendered - price
            tentative = dict(drawer["counts"])
            for d, n in paid.items():
                tentative[d] = tentative.get(d, 0) + n
            combo = find_change(change, tentative, drawer["reserves"])
            if combo is None:
                return 409, {"error": f"无法在保持找零储备下凑出 {change} 元，交易不成立",
                             "change_required": change}
            # 成交：先入账投入，再真实扣减找零面额。
            counts = tentative
            for d, n in combo.items():
                counts[d] -= n
            self.save_counts(drawer["drawer_id"], counts)
            seq = self.next_seq("receipt")
            rid = f"R{self.meta_get('terminal_id')}-{seq}"
            day = self.meta_get("business_day")
            self.db.execute(
                "INSERT INTO receipts(receipt_id,day,seq,price,tendered,change,"
                "net_received,drawer_id,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                (rid, day, seq, price, tendered, change, price,
                 drawer["drawer_id"], now_iso()))
            self.log_event(drawer["drawer_id"], "payment",
                           {"receipt_id": rid, "price": price, "tendered": tendered,
                            "change": change, "change_combo": combo})
            before = self.db.execute(
                "SELECT COUNT(*) c FROM outbox WHERE status='pending' "
                "AND event_type='receipt_report'").fetchone()["c"]
            payload = {"receipt_id": rid, "terminal_id": self.meta_get("terminal_id"),
                       "day": day, "price": price, "tendered": tendered,
                       "change": change, "net_received": price,
                       "drawer_id": drawer["drawer_id"], "created_at": now_iso()}
            self.enqueue("receipt_report", payload)
            self.flush_outbox()
            return 200, {"receipt_id": rid, "change": change,
                        "change_combo": combo,
                        "drawer_value": drawer_value(counts),
                        "offline": self._event_offline("receipt_report", before)}

    # ---------- 部分退款 ----------
    def refund(self, p):
        with self.lock:
            if self.meta_get("state") != "accepting":
                return 409, {"error": "终端未处于受理状态，不能退款"}
            drawer = self.active_drawer()
            if not drawer:
                return 409, {"error": "本机没有活动币匣，无法退付现金"}
            rid, amount = p["receipt_id"], int(p["amount"])
            if amount <= 0:
                return 400, {"error": "退款金额必须为正"}
            rec = self.db.execute("SELECT * FROM receipts WHERE receipt_id=?", (rid,)).fetchone()
            if not rec:
                return 404, {"error": f"本台查无收据 {rid}"}
            if rec["refunded_total"] + amount > rec["net_received"]:
                return 409, {"error": "该收据累计退款将超过实收金额",
                             "refunded": rec["refunded_total"],
                             "net_received": rec["net_received"]}
            day = self.meta_get("business_day")
            cap_row = self.db.execute("SELECT cap FROM daily_caps WHERE day=?", (day,)).fetchone()
            if not cap_row:
                return 409, {"error": "会计尚未签发当日离线退款上限，不能退款"}
            used = self.db.execute(
                "SELECT COALESCE(SUM(amount),0) s FROM refunds WHERE day=?", (day,)).fetchone()["s"]
            if used + amount > cap_row["cap"]:
                return 409, {"error": "超过当日离线退款上限",
                             "cap": cap_row["cap"], "used_today": used}
            combo = find_change(amount, drawer["counts"], drawer["reserves"])
            if combo is None:
                return 409, {"error": f"无法在保持找零储备下凑出退款 {amount} 元，退款不成立"}
            counts = dict(drawer["counts"])
            for d, n in combo.items():
                counts[d] -= n
            self.save_counts(drawer["drawer_id"], counts)
            fseq = self.next_seq("refund")
            fid = f"F{self.meta_get('terminal_id')}-{fseq}"
            self.db.execute(
                "INSERT INTO refunds(refund_id,receipt_id,day,amount,drawer_id,created_at)"
                " VALUES(?,?,?,?,?,?)",
                (fid, rid, day, amount, drawer["drawer_id"], now_iso()))
            self.db.execute("UPDATE receipts SET refunded_total=refunded_total+? WHERE receipt_id=?",
                            (amount, rid))
            self.log_event(drawer["drawer_id"], "refund",
                           {"refund_id": fid, "receipt_id": rid, "amount": amount,
                            "combo": combo})
            before = self.db.execute(
                "SELECT COUNT(*) c FROM outbox WHERE status='pending' "
                "AND event_type='refund_report'").fetchone()["c"]
            payload = {"refund_id": fid, "receipt_id": rid,
                       "terminal_id": self.meta_get("terminal_id"), "day": day,
                       "amount": amount, "drawer_id": drawer["drawer_id"],
                       "created_at": now_iso()}
            self.enqueue("refund_report", payload)
            self.flush_outbox()
            return 200, {"refund_id": fid, "combo": combo,
                        "drawer_value": drawer_value(counts),
                        "offline": self._event_offline("refund_report", before)}

    # ---------- 寄售结款：本台申请、本地付款、取消 ----------
    def _payout_local(self, rid):
        return self.db.execute("SELECT * FROM consign_payouts WHERE request_id=?",
                               (rid,)).fetchone()

    def _payout_out(self, row):
        d = dict(row)
        z = self.db.execute(
            "SELECT receipt_id,amount,day,drawer_id,combo_json,created_at "
            "FROM consign_payout_receipts WHERE request_id=?", (row["request_id"],)).fetchone()
        d["payment_receipt"] = (None if not z else {
            **dict(z), "combo": json.loads(z["combo_json"])})
        return d

    def _accounting_finance(self, cid):
        """尽力从会计取寄售人当前金额视图；断线时返回本地可推断的空视图。"""
        url = self.accounting_url()
        if url:
            st, body = http_get(url, f"/consignments?consignor_id={cid}", timeout=3)
            if st == 200:
                return body.get("finance")
        return None

    def apply_consign_payout(self, p):
        """普通现金终端申请结款：由会计批准并占用寄售人可付余额。

        会计批准即绑定本台；本台把批准结果落到本地后返回，之后会计断线也能付款。
        同号重试（含批准后回包丢失重试）走会计幂等，拿回同一批准。
        """
        with self.lock:
            rid, cid, amount = p["request_id"], p["consignor_id"], int(p["amount"])
            local = self._payout_local(rid)
            if local:
                if (local["consignor_id"] != cid or local["amount"] != amount):
                    return 409, {"error": "本台已有同号结款但内容不一致，拒绝",
                                 "request_id": rid}
                out = self._payout_out(local)
                out["idempotent"] = True
                out["query"] = self._accounting_finance(cid)
                return 200, out
            url = self.accounting_url()
            if not url:
                return 409, {"error": "本台未配置会计台，无法申请结款"}
            status, body = http_post(url, "/consign/payouts", {
                "request_id": rid, "consignor_id": cid, "amount": amount,
                "terminal_id": self.meta_get("terminal_id")}, timeout=5)
            if status is None:
                return 503, {"error": "会计台不可达，无法批准（未占用余额），可稍后重试",
                             "offline": True}
            if status != 200:
                return status, body
            local = self._payout_local(rid)
            if not local:
                if body.get("terminal_id") != self.meta_get("terminal_id"):
                    return 409, {"error": "会计批准绑定的付款终端不是本台，拒绝受理"}
                self.db.execute(
                    "INSERT INTO consign_payouts(request_id,consignor_id,amount,terminal_id,"
                    "status,created_at,updated_at) VALUES(?,?,?,?,'approved',?,?)",
                    (rid, cid, amount, self.meta_get("terminal_id"), now_iso(), now_iso()))
            row = self._payout_local(rid)
            return 200, {**self._payout_out(row),
                         "query": body.get("query"),
                         "note": "会计已批准并占用该寄售人可付余额；会计断线仍可本台付款"}

    def pay_consign_payout(self, rid):
        """按原币匣面额与最低找零储备实际付款，独立凭据，不占顾客每日退款额度。"""
        with self.lock:
            row = self._payout_local(rid)
            if not row:
                return 404, {"error": f"本台无此批准授权 {rid}"}
            if row["status"] == "cancelled":
                return 409, {"error": "该授权已取消，永久不能再付款", "status": "cancelled"}
            if row["status"] == "paid":
                return 200, {**self._payout_out(row), "note": "重复付款请求，幂等返回"}
            if self.meta_get("state") != "accepting":
                return 409, {"error": "终端未处于受理状态，不能付款"}
            drawer = self.active_drawer()
            if not drawer:
                return 409, {"error": "本机没有活动币匣，无法支付结款"}
            amount = row["amount"]
            combo = find_change(amount, drawer["counts"], drawer["reserves"])
            if combo is None:
                return 409, {"error": f"币匣无法在保持最低找零储备下凑出 {amount} 元，"
                                      "可稍后继续或由会计取消", "requested": amount}
            counts = dict(drawer["counts"])
            for d, n in combo.items():
                counts[d] -= n
            ts = now_iso()
            day = self.meta_get("business_day")
            seq = self.next_seq("consign_payout")
            prc = f"PC{self.meta_get('terminal_id')}-{seq}"
            self.db.execute("BEGIN IMMEDIATE")
            try:
                self.save_counts(drawer["drawer_id"], counts)
                self.db.execute(
                    "INSERT INTO consign_payout_receipts(receipt_id,request_id,consignor_id,"
                    "amount,day,drawer_id,combo_json,created_at) VALUES(?,?,?,?,?,?,?,?)",
                    (prc, rid, row["consignor_id"], amount, day, drawer["drawer_id"],
                     json.dumps(combo), ts))
                self.db.execute(
                    "UPDATE consign_payouts SET status='paid',receipt_id=?,drawer_id=?,day=?,"
                    "paid_at=?,updated_at=? WHERE request_id=?",
                    (prc, drawer["drawer_id"], day, ts, ts, rid))
                self.enqueue("consign_payout_receipt", {
                    "request_id": rid, "consignor_id": row["consignor_id"],
                    "amount": amount, "terminal_id": self.meta_get("terminal_id"),
                    "receipt_id": prc, "drawer_id": drawer["drawer_id"],
                    "day": day, "paid_at": ts})
                self.log_event(drawer["drawer_id"], "consign_payout",
                               {"request_id": rid, "receipt_id": prc, "amount": amount,
                                "combo": combo})
                self.db.execute("COMMIT")
            except Exception:
                self.db.execute("ROLLBACK")
                raise
            self.flush_outbox()
            reported = self.db.execute(
                "SELECT COUNT(*) c FROM outbox WHERE status='pending' "
                "AND event_type='consign_payout_receipt' AND "
                "json_extract(payload_json,'$.request_id')=? ", (rid,)).fetchone()["c"]
            out = self._payout_out(self._payout_local(rid))
            out["drawer_value"] = drawer_value(counts)
            out["reported"] = reported == 0
            return 200, out

    def cancel_consign_payout(self, rid):
        """会计取消（指定终端生效）：付过则拒；未付则本地作废，原授权永久失效。"""
        with self.lock:
            row = self._payout_local(rid)
            if not row:
                return 404, {"error": f"本台无此结款授权 {rid}"}
            if row["status"] == "paid":
                z = self._payout_out(row)["payment_receipt"]
                return 409, {"error": "付款已完成，取消无效（以实际先发生的付款为准）",
                             "status": "paid", **(z or {})}
            if row["status"] == "cancelled":
                return 200, {**self._payout_out(row), "note": "已取消，幂等"}
            ts = now_iso()
            self.db.execute(
                "UPDATE consign_payouts SET status='cancelled',updated_at=? "
                "WHERE request_id=? AND status='approved'", (ts, rid))
            self.enqueue("consign_payout_cancel", {
                "request_id": rid, "terminal_id": self.meta_get("terminal_id"),
                "cancelled_at": ts})
            # 不在此同步 flush：会计可能正阻塞等待本请求的取消结果，
            # 由此回连会计会造成互等；取消结果下次 sync/flush 时补报即可。
            return 200, {**self._payout_out(self._payout_local(rid)), "status": "cancelled"}

    def consign_payouts_list(self, consignor_id=None):
        with self.lock:
            rows = self.db.execute(
                "SELECT * FROM consign_payouts "
                + ("WHERE consignor_id=? " if consignor_id else "")
                + "ORDER BY created_at,request_id",
                ((consignor_id,) if consignor_id else ())).fetchall()
            return 200, {"terminal_id": self.meta_get("terminal_id"),
                         "payouts": [self._payout_out(r) for r in rows]}

    def consign_payout_get(self, rid):
        with self.lock:
            row = self._payout_local(rid)
            if not row:
                return 404, {"error": f"本台无此结款申请 {rid}"}
            return 200, self._payout_out(row)

    # ---------- 币匣交接 ----------
    def seal(self, p):
        with self.lock:
            drawer = self.active_drawer()
            if not drawer or drawer["drawer_id"] != p["drawer_id"]:
                return 409, {"error": "指定币匣不在本机活动位，无法封存"}
            did = drawer["drawer_id"]
            counts = drawer["counts"]
            qty = drawer_value(counts)
            hseq = self.next_seq("handoff")
            hid = f"H{self.meta_get('terminal_id')}-{hseq}"
            target = p["target_terminal"]
            source = self.meta_get("terminal_id")
            token = sign_token({"handoff_id": hid, "drawer_id": did,
                                 "source": source, "target": target, "qty_total": qty})
            self.db.execute(
                "INSERT INTO handoffs(handoff_id,drawer_id,source_terminal,target_terminal,"
                "qty_total,counts_json,token,status,accounting_status,created_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?)",
                (hid, did, source, target, qty, json.dumps(counts), token,
                 "sealed", "unknown", now_iso()))
            self.db.execute("UPDATE drawers SET status='sealed',sealed_at=?,sealed_day=?,"
                            "handoff_id=? WHERE drawer_id=?",
                            (now_iso(), self.meta_get("business_day"), hid, did))
            self.meta_set("active_drawer_id", "")
            self.meta_set("state", "awaiting_drawer")
            self.log_event(did, "sealed", {"handoff_id": hid, "target": target, "qty_total": qty})
            self.enqueue("handoff_declare", {
                "handoff_id": hid, "drawer_id": did, "source": source, "target": target,
                "qty_total": qty, "counts": counts, "token": token})
            self.flush_outbox()
            return 200, {"handoff_id": hid, "drawer_id": did, "qty_total": qty,
                        "counts": counts, "token": token,
                        "accounting_status": self._handoff_acct_status(hid)}

    def deliver(self, p):
        """源台补送交接申报（实物已封存，网络恢复后让会计转入在途）。"""
        with self.lock:
            row = self.db.execute("SELECT * FROM handoffs WHERE handoff_id=?",
                                  (p["handoff_id"],)).fetchone()
            if not row:
                return 404, {"error": "交接单不存在"}
            self.flush_outbox()
            return 200, {"handoff_id": row["handoff_id"],
                        "accounting_status": self._handoff_acct_status(row["handoff_id"])}

    def receive(self, p):
        with self.lock:
            hid, did = p["handoff_id"], p["drawer_id"]
            fields = {"handoff_id": hid, "drawer_id": did, "source": p["source_terminal"],
                      "target": self.meta_get("terminal_id"), "qty_total": p["qty_total"]}
            if not verify_token(fields, p["token"]):
                return 403, {"error": "交接令牌签名核验失败，拒收"}
            existing = self.db.execute("SELECT * FROM handoffs WHERE handoff_id=?", (hid,)).fetchone()
            if existing:
                return 200, {"handoff_id": hid, "note": "重复交割，幂等返回既有记录",
                            "accounting_status": existing["accounting_status"]}
            if self.active_drawer():
                return 409, {"error": "本机活动位已有币匣，不能同时签收第二只"}
            counts = {int(k): int(v) for k, v in p["counts"].items()}
            if drawer_value(counts) != p["qty_total"]:
                return 400, {"error": "交接数量与面额明细不符"}
            local = self.db.execute("SELECT * FROM drawers WHERE drawer_id=?", (did,)).fetchone()
            if local and local["status"] != "sealed":
                return 409, {"error": "该编号币匣已在本机使用，不能作为新匣重复入账"}
            # 目标台本地签收：离线也先据 HMAC 令牌收下实物，会计状态保持未知。
            if local:
                self.db.execute("UPDATE drawers SET status='active',source_terminal=? WHERE drawer_id=?",
                                (p["source_terminal"], did))
            else:
                self.db.execute(
                    "INSERT INTO drawers(drawer_id,status,counts_json,reserves_json,"
                    "source_terminal,created_at) VALUES(?,?,?,?,?,?)",
                    (did, "active", json.dumps(counts), "{}",
                     p["source_terminal"], now_iso()))
            self.db.execute(
                "INSERT INTO handoffs(handoff_id,drawer_id,source_terminal,target_terminal,"
                "qty_total,counts_json,token,status,accounting_status,created_at)"
                " VALUES(?,?,?,?,?,?,?,?,?,?)",
                (hid, did, p["source_terminal"], fields["target"], p["qty_total"],
                 json.dumps(counts), p["token"], "confirmed", "unknown", now_iso()))
            self.meta_set("active_drawer_id", did)
            self.meta_set("state", "accepting")
            self.log_event(did, "received", {"handoff_id": hid,
                                             "from": p["source_terminal"]})
            self.enqueue("handoff_confirm", {
                "handoff_id": hid, "drawer_id": did, "source": p["source_terminal"],
                "target": fields["target"], "qty_total": p["qty_total"],
                "counts": counts, "token": p["token"]})
            base = self.meta_get("base_url")
            if base:
                self.enqueue("terminal_url", {"terminal_id": fields["target"],
                                              "base_url": base})
            self.flush_outbox()
            status = self._handoff_acct_status(hid)
            return 200, {"handoff_id": hid, "drawer_id": did,
                        "accounting_status": status,
                        "note": "会计未确认前该匣在会计账上为在途/未知，不计入本台余额"}

    # ---------- 外发队列 / 同步 ----------
    def _route(self, event_type):
        return {
            "terminal_register": ("/terminals/register", "terminal_register"),
            "drawer_register": ("/drawers/register", "drawer_register"),
            "receipt_report": ("/reports/receipts", "receipt_report"),
            "refund_report": ("/reports/refunds", "refund_report"),
            "handoff_declare": ("/handoffs/declare", "handoff_declare"),
            "handoff_confirm": ("/handoffs/confirm", "handoff_confirm"),
            "terminal_url": ("/terminals/url", "terminal_url"),
            "consign_payout_receipt": ("/consign/payouts/report", "consign_payout_receipt"),
            "consign_payout_cancel": ("/consign/payouts/cancel_result",
                                      "consign_payout_cancel"),
        }[event_type]

    def flush_outbox(self):
        """尝试发送所有未滞留的待发事件；会计不可达则保留待补，返回是否全部成功。"""
        url = self.accounting_url()
        if not url:
            return False
        rows = self.db.execute(
            "SELECT * FROM outbox WHERE status='pending' AND held=0 ORDER BY id").fetchall()
        all_ok = True
        for row in rows:
            path, _ = self._route(row["event_type"])
            payload = json.loads(row["payload_json"])
            status, body = http_post(url, path, payload, timeout=3)
            self.db.execute("UPDATE outbox SET attempts=attempts+1 WHERE id=?", (row["id"],))
            if status is not None and status < 500:
                # 4xx 视为会计已受理并给出业务裁决（含幂等重复），标记 sent。
                self.db.execute("UPDATE outbox SET status='sent' WHERE id=?", (row["id"],))
                if row["event_type"] == "receipt_report":
                    self.db.execute("UPDATE receipts SET reported=1 WHERE receipt_id=?",
                                    (payload["receipt_id"],))
                elif row["event_type"] == "refund_report":
                    self.db.execute("UPDATE refunds SET reported=1 WHERE refund_id=?",
                                    (payload["refund_id"],))
                elif row["event_type"] == "handoff_declare":
                    self.db.execute("UPDATE handoffs SET accounting_status='declared' "
                                    "WHERE handoff_id=? AND accounting_status='unknown'",
                                    (payload["handoff_id"],))
                elif row["event_type"] == "handoff_confirm":
                    self.db.execute("UPDATE handoffs SET accounting_status='confirmed' "
                                    "WHERE handoff_id=?", (payload["handoff_id"],))
                elif row["event_type"] == "consign_payout_receipt":
                    if status == 200:
                        aid = payload["request_id"]
                        self.db.execute(
                            "UPDATE consign_payouts SET status='paid',receipt_id=?,"
                            "drawer_id=?,day=?,paid_at=?,updated_at=? "
                            "WHERE request_id=? AND status<>'cancelled'",
                            (payload["receipt_id"], payload["drawer_id"],
                             payload.get("day"), payload.get("paid_at"), now_iso(), aid))
                elif row["event_type"] == "consign_payout_cancel":
                    if status == 200:
                        self.db.execute(
                            "UPDATE consign_payouts SET status='cancelled',updated_at=? "
                            "WHERE request_id=?", (now_iso(), payload["request_id"]))
            else:
                all_ok = False
        return all_ok

    def _handoff_acct_status(self, hid):
        row = self.db.execute("SELECT accounting_status FROM handoffs WHERE handoff_id=?",
                              (hid,)).fetchone()
        return row["accounting_status"] if row else None

    def _event_offline(self, event_type, before_pending):
        """本次新事件是否未成功送出（队列积压增加即视为离线/滞留）。"""
        after = self.db.execute(
            "SELECT COUNT(*) c FROM outbox WHERE status='pending' AND event_type=?",
            (event_type,)).fetchone()["c"]
        return after > before_pending

    def sync_flush(self, _p=None):
        with self.lock:
            ok = self.flush_outbox()
            pending = self.db.execute(
                "SELECT COUNT(*) c FROM outbox WHERE status='pending'").fetchone()["c"]
            return 200, {"flushed": ok, "pending": pending}

    # ---------- 日结 ----------
    def end_day(self, p):
        with self.lock:
            day = p["day"]
            self.meta_set("state", "day_closed")
            self.flush_outbox()
            missing_r = self.db.execute(
                "SELECT receipt_id FROM receipts WHERE day=? AND reported=0", (day,)).fetchall()
            missing_f = self.db.execute(
                "SELECT refund_id FROM refunds WHERE day=? AND reported=0", (day,)).fetchall()
            held = self.db.execute(
                "SELECT COUNT(*) c FROM outbox WHERE held=1 AND status='pending'").fetchone()["c"]
            if missing_r or missing_f or held:
                # 锁定前置条件不满足：回退为受理状态，终端仍可继续办单。
                self.meta_set("state", "accepting")
                return 409, {"error": "仍有已受理回执未回报，不能锁定最终日结",
                             "missing_receipts": [r["receipt_id"] for r in missing_r],
                             "missing_refunds": [r["refund_id"] for r in missing_f],
                             "held_events": held}
            r_ids = [r["receipt_id"] for r in self.db.execute(
                "SELECT receipt_id FROM receipts WHERE day=? ORDER BY seq", (day,)).fetchall()]
            f_ids = [r["refund_id"] for r in self.db.execute(
                "SELECT refund_id FROM refunds WHERE day=? ORDER BY refund_id", (day,)).fetchall()]
            status, body = http_post(self.accounting_url(), "/settlements/lock", {
                "terminal_id": self.meta_get("terminal_id"), "day": day,
                "receipt_ids": r_ids, "refund_ids": f_ids}, timeout=5)
            if status != 200:
                self.meta_set("state", "accepting")
                return status or 503, {"error": "会计锁定失败", "detail": body}
            return 200, {"locked": True, "day": day, "receipt_count": len(r_ids),
                        "refund_count": len(f_ids)}

    # ---------- 迟报演练 / 故障注入 ----------
    def admin_hold(self, p):
        """故障注入：held=true 后，所有待发与新产生的事件一律滞留，模拟持续断线。"""
        with self.lock:
            if p["held"]:
                self.meta_set("hold_new", "1")
                et = p.get("event_type")
                if et:
                    self.db.execute(
                        "UPDATE outbox SET held=1 WHERE event_type=? AND status='pending'", (et,))
                else:
                    self.db.execute("UPDATE outbox SET held=1 WHERE status='pending'")
            else:
                self.meta_set("hold_new", "0")
                self.db.execute("UPDATE outbox SET held=0")
            c = self.db.execute("SELECT COUNT(*) c FROM outbox WHERE held=1").fetchone()["c"]
            return 200, {"held": c, "hold_new": self.meta_get("hold_new") == "1"}

    def admin_recover_late(self, p):
        """从旧匣本地记录重放报告：模拟旧匣回执晚到/重复投递。"""
        with self.lock:
            did, day = p["drawer_id"], p["day"]
            n = 0
            for r in self.db.execute("SELECT * FROM receipts WHERE drawer_id=? AND day=?",
                                     (did, day)).fetchall():
                self.enqueue("receipt_report", {
                    "receipt_id": r["receipt_id"], "terminal_id": self.meta_get("terminal_id"),
                    "day": r["day"], "price": r["price"], "tendered": r["tendered"],
                    "change": r["change"], "net_received": r["net_received"],
                    "drawer_id": did, "created_at": r["created_at"]})
                n += 1
            for f in self.db.execute("SELECT * FROM refunds WHERE drawer_id=? AND day=?",
                                     (did, day)).fetchall():
                self.enqueue("refund_report", {
                    "refund_id": f["refund_id"], "receipt_id": f["receipt_id"],
                    "terminal_id": self.meta_get("terminal_id"), "day": f["day"],
                    "amount": f["amount"], "drawer_id": did,
                    "created_at": f["created_at"]})
                n += 1
            self.flush_outbox()
            return 200, {"replayed": n, "drawer_id": did, "day": day}

    # ---------- 查询 ----------
    def state_payload(self):
        drawer = self.active_drawer()
        day = self.meta_get("business_day")
        today = self.db.execute(
            "SELECT COALESCE(SUM(net_received),0) sales, COUNT(*) n FROM receipts WHERE day=?",
            (day,)).fetchone()
        refunds = self.db.execute(
            "SELECT COALESCE(SUM(amount),0) amt, COUNT(*) n FROM refunds WHERE day=?",
            (day,)).fetchone()
        pending = self.db.execute(
            "SELECT COUNT(*) c FROM outbox WHERE status='pending'").fetchone()["c"]
        consign = self.db.execute(
            "SELECT COALESCE(SUM(CASE WHEN status='paid' THEN amount ELSE 0 END),0) paid, "
            "COALESCE(SUM(CASE WHEN status='approved' THEN amount ELSE 0 END),0) approved, "
            "COALESCE(SUM(CASE WHEN status='cancelled' THEN amount ELSE 0 END),0) cancelled "
            "FROM consign_payouts").fetchone()
        return {
            "terminal_id": self.meta_get("terminal_id"),
            "state": self.meta_get("state"),
            "business_day": day,
            "base_url": self.meta_get("base_url"),
            "active_drawer": None if not drawer else {
                "drawer_id": drawer["drawer_id"], "counts": drawer["counts"],
                "reserves": drawer["reserves"], "value": drawer_value(drawer["counts"])},
            "today": {"sales_net": today["sales"], "receipts": today["n"],
                      "refunds": refunds["amt"], "refund_count": refunds["n"]},
            "consign_payouts": {"paid": consign["paid"], "approved_open": consign["approved"],
                               "cancelled": consign["cancelled"]},
            "caps": self.caps_payload(),
            "outbox_pending": pending,
        }

    def receipts_list(self):
        rows = self.db.execute("SELECT * FROM receipts ORDER BY day,seq").fetchall()
        return 200, [dict(r) for r in rows]

    def receipt_detail(self, rid):
        r = self.db.execute("SELECT * FROM receipts WHERE receipt_id=?", (rid,)).fetchone()
        if not r:
            return 404, {"error": "收据不存在"}
        fs = self.db.execute("SELECT * FROM refunds WHERE receipt_id=? ORDER BY refund_id",
                             (rid,)).fetchall()
        d = dict(r)
        d["refunds"] = [dict(f) for f in fs]
        return 200, d

    def handoffs_list(self):
        rows = self.db.execute("SELECT * FROM handoffs ORDER BY created_at").fetchall()
        return 200, [dict(r) for r in rows]

    def drawers_list(self):
        rows = self.db.execute(
            "SELECT drawer_id,status,counts_json,source_terminal,sealed_day,"
            "sealed_at,handoff_id,created_at FROM drawers ORDER BY created_at").fetchall()
        out = []
        for r in rows:
            d = dict(r)
            d["counts"] = json.loads(d.pop("counts_json"))
            out.append(d)
        return 200, out


class Handler(BaseHTTPRequestHandler):
    server_version = "MarketTerminal/1.0"

    def _send(self, status, body):
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _body(self):
        n = int(self.headers.get("Content-Length", 0))
        if not n:
            return {}
        return json.loads(self.rfile.read(n).decode("utf-8"))

    def log_message(self, *args):
        pass

    def do_GET(self):
        t: Terminal = self.server.term
        try:
            if self.path == "/health":
                self._send(200, {"ok": True, "terminal": t.meta_get("terminal_id")})
            elif self.path == "/state":
                with t.lock:
                    self._send(200, t.state_payload())
            elif self.path == "/receipts":
                with t.lock:
                    st, body = t.receipts_list()
                self._send(st, body)
            elif self.path.startswith("/receipts/"):
                with t.lock:
                    st, body = t.receipt_detail(self.path.rsplit("/", 1)[1])
                self._send(st, body)
            elif self.path == "/handoffs":
                with t.lock:
                    st, body = t.handoffs_list()
                self._send(st, body)
            elif self.path == "/drawers":
                with t.lock:
                    st, body = t.drawers_list()
                self._send(st, body)
            elif self.path.startswith("/consign/payouts"):
                from urllib.parse import parse_qs, urlparse
                q = parse_qs(urlparse(self.path).query)
                with t.lock:
                    if self.path.endswith("/payouts") or self.path.startswith("/consign/payouts?"):
                        st, body = t.consign_payouts_list(q.get("consignor_id", [None])[0])
                    elif "/payouts/" in self.path:
                        rid = self.path.split("/payouts/")[1].split("?")[0]
                        st, body = t.consign_payout_get(rid)
                    else:
                        st, body = 404, {"error": "unknown path"}
                self._send(st, body)
            else:
                self._send(404, {"error": "unknown path"})
        except Exception as e:  # noqa: BLE001
            self._send(500, {"error": str(e)})

    def do_POST(self):
        t: Terminal = self.server.term
        p = self._body()
        routes = {
            "/admin/init": t.admin_init,
            "/day/open": t.open_day,
            "/caps/refresh": lambda _p: (200, {"cap": t.refresh_cap()}),
            "/payments": t.payment,
            "/refunds": t.refund,
            "/handoffs/seal": t.seal,
            "/handoffs/deliver": t.deliver,
            "/handoffs/receive": t.receive,
            "/sync/flush": t.sync_flush,
            "/day/end": t.end_day,
            "/admin/hold": t.admin_hold,
            "/admin/recover-late": t.admin_recover_late,
            "/consign/payouts/apply": t.apply_consign_payout,
        }
        fn = routes.get(self.path)
        try:
            if self.path.startswith("/consign/payouts/") and self.path.endswith("/pay"):
                rid = self.path.split("/consign/payouts/")[1][:-len("/pay")]
                with t.lock:
                    st, body = t.pay_consign_payout(rid)
                self._send(st, body)
                return
            if self.path.startswith("/consign/payouts/") and self.path.endswith("/cancel"):
                rid = self.path.split("/consign/payouts/")[1][:-len("/cancel")]
                with t.lock:
                    st, body = t.cancel_consign_payout(rid)
                self._send(st, body)
                return
        except Exception as e:  # noqa: BLE001
            self._send(500, {"error": str(e)})
            return
        if not fn:
            self._send(404, {"error": "unknown path"})
            return
        try:
            with t.lock:
                st, body = fn(p)
            self._send(st, body)
        except Exception as e:  # noqa: BLE001
            self._send(500, {"error": str(e)})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--db", required=True)
    args = ap.parse_args()
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    srv.term = Terminal(args.db)
    print(f"terminal on http://127.0.0.1:{args.port} db={args.db}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
