"""合单柜台（独立进程 + 独立 SQLite，自带现金币匣）。

业务流程（跨摊订单状态机，全程按订单号幂等、可续跑）：
  1. 校验同号内容指纹：同号改商品/数量/面额一律 409；同号同内容重试继续原订单。
  2. 逐摊预留：任一摊缺货/不可达即整单失败，已预留者尽力释放（断网则入 outbox，
     恢复后补送释放），绝不留下半截占用。
  3. 全部摊库存保证到手后才动钱：沿用现金终端既有规则——投入面额真实入匣、
     find_change 保持最低找零储备，凑不出则不成交并释放全部预留。
  4. 款收妥才生成各摊 HMAC 提货凭据；收款与出票各只生效一次（收据/凭据按订单持久化）。
  5. 提货/停领结果以摊位为准回报：迟到的提货回报仍算已领；确认停领且未领的部分
     释放回摊位库存，并按原订单单价累计可退款金额，各摊互不等待、可先退先付。
  6. 退款只在本柜台按现有现金约束（活动币匣、每日离线退款上限、找零储备）支付；
     本次付不出的可退未退金额保留，之后可再办；原 /refunds 收据入口同样受该单
     可退余额约束。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import sys
import threading
import time
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import (DENOMS, drawer_value, find_change, http_post, now_iso,
                    open_db, sign_token)

DDL = """
CREATE TABLE IF NOT EXISTS meta(
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS drawers(
  drawer_id TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  counts_json TEXT NOT NULL,
  reserves_json TEXT NOT NULL DEFAULT '{}',
  source_terminal TEXT,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS drawer_events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  drawer_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  detail_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS stalls(
  stall_id TEXT PRIMARY KEY,
  base_url TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS receipts(
  receipt_id TEXT PRIMARY KEY,
  day TEXT NOT NULL,
  seq INTEGER NOT NULL,
  order_id TEXT,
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
  order_id TEXT,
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
-- 合单订单主表。status: pending/reserved/failed/paid
CREATE TABLE IF NOT EXISTS orders(
  order_id TEXT PRIMARY KEY,
  request_hash TEXT NOT NULL,
  status TEXT NOT NULL,
  total INTEGER NOT NULL DEFAULT 0,
  tendered INTEGER NOT NULL DEFAULT 0,
  paid_json TEXT NOT NULL DEFAULT '{}',
  fail_reason TEXT,
  receipt_id TEXT,
  refundable_total INTEGER NOT NULL DEFAULT 0,
  refunded_total INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS order_lines(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  order_id TEXT NOT NULL,
  stall_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL,
  unit_price INTEGER NOT NULL,
  line_amount INTEGER NOT NULL,
  status TEXT NOT NULL,          -- reserved / stop_pending / collected / stopped
  updated_at TEXT NOT NULL,
  UNIQUE(order_id, stall_id, product_id)
);
CREATE TABLE IF NOT EXISTS order_vouchers(
  order_id TEXT NOT NULL,
  stall_id TEXT NOT NULL,
  token TEXT NOT NULL,
  amount INTEGER NOT NULL,
  lines_json TEXT NOT NULL,
  created_at TEXT NOT NULL,
  PRIMARY KEY(order_id, stall_id)
);
CREATE TABLE IF NOT EXISTS inbound_events(
  event_id TEXT PRIMARY KEY,
  event_type TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);
-- target_type: accounting / stall；target 存会计 URL 或摊位号（发送时解析）。
CREATE TABLE IF NOT EXISTS outbox(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_type TEXT NOT NULL,
  target_type TEXT NOT NULL,
  target TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending', -- pending / sent
  held INTEGER NOT NULL DEFAULT 0,
  attempts INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL
);
"""


class Counter:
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
        self.db.execute(
            "INSERT INTO meta(key,value) VALUES(?,1) "
            "ON CONFLICT(key) DO UPDATE SET value=value+1", (f"seq_{name}",))
        row = self.db.execute("SELECT value FROM meta WHERE key=?",
                              (f"seq_{name}",)).fetchone()
        return int(row["value"])

    def get_drawer(self, drawer_id):
        row = self.db.execute("SELECT * FROM drawers WHERE drawer_id=?",
                              (drawer_id,)).fetchone()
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

    def enqueue(self, event_type, target_type, target, payload):
        held = 1 if self.meta_get("hold_new") == "1" else 0
        self.db.execute(
            "INSERT INTO outbox(event_type,target_type,target,payload_json,held,created_at)"
            " VALUES(?,?,?,?,?,?)",
            (event_type, target_type, target,
             json.dumps(payload, ensure_ascii=False), held, now_iso()))

    def accounting_url(self):
        return self.meta_get("accounting_url")

    def stall_url(self, stall_id):
        row = self.db.execute("SELECT base_url FROM stalls WHERE stall_id=?",
                              (stall_id,)).fetchone()
        return row["base_url"] if row else None

    # ---------- 初始化 / 摊位登记 / 班次 ----------
    def admin_init(self, p):
        with self.lock:
            existing = self.meta_get("terminal_id")
            if existing and existing != p["terminal_id"]:
                return 409, {"error": f"本库已属于柜台 {existing}，不能改号"}
            if not existing:
                self.meta_set("terminal_id", p["terminal_id"])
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
                # 柜台在会计台处按普通终端登记，沿用同一套对账与退款上限机制。
                self.enqueue("terminal_register", "accounting",
                             self.accounting_url(), {"terminal_id": p["terminal_id"]})
                self.enqueue("drawer_register", "accounting", self.accounting_url(), {
                    "terminal_id": p["terminal_id"], "drawer_id": did, "counts": counts})
                self.flush_outbox()
            return 200, self.state_payload()

    def register_stalls(self, p):
        with self.lock:
            out = []
            acct = self.accounting_url()
            for s in p["stalls"]:
                self.db.execute(
                    "INSERT INTO stalls(stall_id,base_url,created_at) VALUES(?,?,?) "
                    "ON CONFLICT(stall_id) DO UPDATE SET base_url=excluded.base_url",
                    (s["stall_id"], s["base_url"], now_iso()))
                out.append(s["stall_id"])
                # 会计台也要知道摊位地址，才能拉取寄售批次并识别断线摊位。
                if acct:
                    http_post(acct, "/stalls/register",
                              {"stall_id": s["stall_id"], "base_url": s["base_url"]},
                              timeout=3)
            return 200, {"stalls": out}

    def open_day(self, p):
        with self.lock:
            self.meta_set("business_day", p["day"])
            self.refresh_cap()
            return 200, {"day": p["day"], "caps": self.caps_payload()}

    def refresh_cap(self):
        url = self.accounting_url()
        tid, day = self.meta_get("terminal_id"), self.meta_get("business_day")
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

    # ---------- 合单下单 ----------
    @staticmethod
    def _request_hash(p, total, paid):
        stalls = []
        for s in sorted(p["stalls"], key=lambda x: x["stall_id"]):
            lines = sorted((ln["product_id"], int(ln["qty"]), int(ln["unit_price"]))
                           for ln in s["lines"])
            stalls.append({"stall_id": s["stall_id"], "lines": lines})
        canon = json.dumps(
            {"tendered": int(p["tendered"]),
             "paid": {str(d): paid[d] for d in sorted(paid)},
             "stalls": stalls}, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(canon.encode("utf-8")).hexdigest()

    def submit_order(self, p):
        with self.lock:
            order_id = p["order_id"]
            # 1) 基础校验与内容指纹
            tendered = int(p["tendered"])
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
            total = 0
            norm_stalls = []
            seen_stalls = set()
            for s in p["stalls"]:
                sid = s["stall_id"]
                if sid in seen_stalls:
                    return 400, {"error": f"摊位 {sid} 重复，请合并该摊明细"}
                seen_stalls.add(sid)
                if not self.stall_url(sid):
                    return 404, {"error": f"柜台未登记摊位 {sid}"}
                lines, seen_p = [], set()
                for ln in s["lines"]:
                    qty, price = int(ln["qty"]), int(ln["unit_price"])
                    if qty <= 0 or price < 0:
                        return 400, {"error": "数量须为正、单价须非负"}
                    if ln["product_id"] in seen_p:
                        return 400, {"error": f"摊位 {sid} 商品 {ln['product_id']} 重复"}
                    seen_p.add(ln["product_id"])
                    total += qty * price
                    lines.append({"product_id": ln["product_id"], "qty": qty,
                                  "unit_price": price})
                norm_stalls.append({"stall_id": sid, "lines": lines})
            if tendered < total:
                return 400, {"error": "投入现金不足", "total": total, "tendered": tendered}
            req_hash = self._request_hash(p, total, paid)

            row = self.db.execute("SELECT * FROM orders WHERE order_id=?",
                                  (order_id,)).fetchone()
            if row and row["request_hash"] != req_hash:
                return 409, {"error": "相同订单号的商品、数量或投入面额与原单不一致，拒绝改单",
                             "order_id": order_id}
            if not row:
                ts = now_iso()
                self.db.execute(
                    "INSERT INTO orders(order_id,request_hash,status,total,tendered,"
                    "paid_json,created_at,updated_at) VALUES(?,?, 'pending', ?,?,?,?,?)",
                    (order_id, req_hash, total, tendered,
                     json.dumps(paid), ts, ts))
                for s in norm_stalls:
                    for ln in s["lines"]:
                        self.db.execute(
                            "INSERT INTO order_lines(order_id,stall_id,product_id,qty,"
                            "unit_price,line_amount,status,updated_at) "
                            "VALUES(?,?,?,?,?,?, 'reserved', ?)",
                            (order_id, s["stall_id"], ln["product_id"], ln["qty"],
                             ln["unit_price"], ln["qty"] * ln["unit_price"], ts))
            return self._advance_order(order_id)

    def _stall_lines(self, order_id, stall_id):
        return [{"product_id": r["product_id"], "qty": r["qty"],
                 "unit_price": r["unit_price"]} for r in self.db.execute(
                    "SELECT * FROM order_lines WHERE order_id=? AND stall_id=? "
                    "ORDER BY product_id", (order_id, stall_id)).fetchall()]

    def _release_reservation(self, order_id, stall_id):
        """尽力释放某摊预留；不可达则入 outbox，恢复后补送。"""
        url = self.stall_url(stall_id)
        status, _ = http_post(url, f"/reservations/{order_id}/release", {}, timeout=3)
        if status is None:
            self.enqueue("stall_release", "stall", stall_id,
                         {"order_id": order_id, "stall_id": stall_id})
            return False
        return True

    def _fail_order(self, order_id, reason):
        self.db.execute(
            "UPDATE orders SET status='failed',fail_reason=?,updated_at=? WHERE order_id=?",
            (reason, now_iso(), order_id))
        stalls = [r["stall_id"] for r in self.db.execute(
            "SELECT DISTINCT stall_id FROM order_lines WHERE order_id=?",
            (order_id,)).fetchall()]
        for sid in stalls:
            self._release_reservation(order_id, sid)
        return 409, {"error": reason, "order_id": order_id, "status": "failed"}

    def _advance_order(self, order_id):
        """把订单从当前状态尽力向前推进；同号重试与重启后续跑都走这里。"""
        order = self.db.execute("SELECT * FROM orders WHERE order_id=?",
                                (order_id,)).fetchone()
        if order["status"] == "paid":
            return 200, self.order_view(order_id)
        if order["status"] == "failed":
            # 同号同内容重试：失败单允许再试（库存可能已补充、找零可能已可凑）。
            self.db.execute(
                "UPDATE orders SET status='pending',fail_reason=NULL,updated_at=? "
                "WHERE order_id=?", (now_iso(), order_id))
        # 2) 逐摊预留，全部成功才继续。
        for sid in [r["stall_id"] for r in self.db.execute(
                "SELECT DISTINCT stall_id FROM order_lines WHERE order_id=? ORDER BY stall_id",
                (order_id,)).fetchall()]:
            payload = {"order_id": order_id, "lines": self._stall_lines(order_id, sid)}
            status, body = http_post(self.stall_url(sid), "/reservations", payload, timeout=3)
            if status is None:
                return self._fail_order(
                    order_id, f"摊位 {sid} 不可达，无法取得库存保证，订单不成交（已预留部分将释放）")
            if status == 200:
                continue
            if status == 409 and "内容不一致" in str(body.get("error", "")):
                self.db.execute(
                    "UPDATE orders SET status='failed',fail_reason=?,updated_at=? WHERE order_id=?",
                    (body["error"], now_iso(), order_id))
                return 409, body
            return self._fail_order(
                order_id, f"摊位 {sid} 预留失败：{body.get('error', status)}，订单不成交")
        self.db.execute(
            "UPDATE orders SET status='reserved',updated_at=? WHERE order_id=?",
            (now_iso(), order_id))

        # 3) 全部库存保证到手后才动钱。
        drawer = self.active_drawer()
        if not drawer:
            return self._fail_order(order_id, "柜台无活动币匣，不能收款，预留全部释放")
        existing_receipt = self.db.execute(
            "SELECT * FROM receipts WHERE order_id=?", (order_id,)).fetchone()
        if existing_receipt:
            # 重启/超时续跑：收款已生效，绝不二次扣款；只补齐凭据并回到 paid。
            vouchers = self._issue_vouchers(order_id)
            self.db.execute(
                "UPDATE orders SET status='paid',receipt_id=?,updated_at=? WHERE order_id=?",
                (existing_receipt["receipt_id"], now_iso(), order_id))
            view = self.order_view(order_id)
            view.update({"receipt_id": existing_receipt["receipt_id"],
                         "change": existing_receipt["change"],
                         "change_combo": None, "resumed": True,
                         "note": "收款已在此前生效，本次为幂等续跑，未重复收款"})
            return 200, view
        total, tendered = order["total"], order["tendered"]
        paid = {int(k): int(v) for k, v in json.loads(order["paid_json"]).items()}
        change = tendered - total
        tentative = dict(drawer["counts"])
        for d, n in paid.items():
            tentative[d] = tentative.get(d, 0) + n
        combo = find_change(change, tentative, drawer["reserves"])
        if combo is None:
            return self._fail_order(
                order_id, f"无法在保持找零储备下凑出 {change} 元，订单不成交，预留全部释放")
        counts = tentative
        for d, n in combo.items():
            counts[d] -= n
        # 扣面额、写收据、出凭据、置 paid 放进同一事务：要么全成要么全回滚，
        # 保证收款与出票各只生效一次。
        self.db.execute("BEGIN IMMEDIATE")
        try:
            self.save_counts(drawer["drawer_id"], counts)
            seq = self.next_seq("receipt")
            rid = f"R{self.meta_get('terminal_id')}-{seq}"
            day = self.meta_get("business_day")
            self.db.execute(
                "INSERT INTO receipts(receipt_id,day,seq,order_id,price,tendered,change,"
                "net_received,drawer_id,created_at) VALUES(?,?,?,?,?,?,?,?,?,?)",
                (rid, day, seq, order_id, total, tendered, change, total,
                 drawer["drawer_id"], now_iso()))
            self.log_event(drawer["drawer_id"], "order_payment",
                           {"order_id": order_id, "receipt_id": rid, "total": total,
                            "tendered": tendered, "change": change, "change_combo": combo})
            self.enqueue("receipt_report", "accounting", self.accounting_url(), {
                "receipt_id": rid, "terminal_id": self.meta_get("terminal_id"),
                "day": day, "price": total, "tendered": tendered, "change": change,
                "net_received": total, "drawer_id": drawer["drawer_id"],
                "created_at": now_iso()})
            vouchers = self._issue_vouchers(order_id)
            self.db.execute(
                "UPDATE orders SET status='paid',receipt_id=?,updated_at=? WHERE order_id=?",
                (rid, now_iso(), order_id))
            self.db.execute("COMMIT")
        except Exception:
            self.db.execute("ROLLBACK")
            raise
        self.flush_outbox()
        view = self.order_view(order_id)
        view.update({"receipt_id": rid, "change": change, "change_combo": combo,
                     "drawer_value": drawer_value(counts)})
        return 200, view

    def _issue_vouchers(self, order_id):
        """款收妥后为每个摊位签发提货凭据（出票只生效一次，按主键幂等）。"""
        out = []
        counter_id = self.meta_get("terminal_id")
        for sid in [r["stall_id"] for r in self.db.execute(
                "SELECT DISTINCT stall_id FROM order_lines WHERE order_id=? ORDER BY stall_id",
                (order_id,)).fetchall()]:
            if self.db.execute(
                    "SELECT 1 FROM order_vouchers WHERE order_id=? AND stall_id=?",
                    (order_id, sid)).fetchone():
                continue
            lines = self._stall_lines(order_id, sid)
            amount = sum(ln["qty"] * ln["unit_price"] for ln in lines)
            fields = {"order_id": order_id, "stall_id": sid, "counter_id": counter_id,
                      "lines": sorted([ln["product_id"], ln["qty"], ln["unit_price"]]
                                      for ln in lines), "amount": amount}
            token = sign_token(fields)
            self.db.execute(
                "INSERT INTO order_vouchers(order_id,stall_id,token,amount,lines_json,"
                "created_at) VALUES(?,?,?,?,?,?)",
                (order_id, sid, token, amount,
                 json.dumps(lines, ensure_ascii=False), now_iso()))
            out.append({"stall_id": sid, "token": token, "amount": amount, "lines": lines})
        return out

    # ---------- 提货回报（摊位为权威结果，迟到仍算已领） ----------
    def collection_report(self, p):
        with self.lock:
            event_id = p["event_id"]
            if self.db.execute("SELECT 1 FROM inbound_events WHERE event_id=?",
                               (event_id,)).fetchone():
                return 200, {"event_id": event_id, "note": "重复回报，幂等忽略"}
            self.db.execute(
                "INSERT INTO inbound_events(event_id,event_type,payload_json,created_at)"
                " VALUES(?, 'collection_report', ?,?)",
                (event_id, json.dumps(p, ensure_ascii=False), now_iso()))
            order_id, sid = p["order_id"], p["stall_id"]
            order = self.db.execute("SELECT * FROM orders WHERE order_id=?",
                                    (order_id,)).fetchone()
            if not order:
                return 404, {"error": f"柜台查无订单 {order_id}"}
            ts = now_iso()
            for product_id, qty in p["lines"]:
                # 摊位已实际出货：即使柜台此前挂着 stop_pending，也以提货为准。
                self.db.execute(
                    "UPDATE order_lines SET status='collected',updated_at=? "
                    "WHERE order_id=? AND stall_id=? AND product_id=? AND qty=?",
                    (ts, order_id, sid, product_id, qty))
            self._recompute_refundable(order_id)
            return 200, {"event_id": event_id, "order_id": order_id, "applied": True}

    def _recompute_refundable(self, order_id):
        """可退款金额 = 所有已确认停领且未领行按原订单单价之和。"""
        total = self.db.execute(
            "SELECT COALESCE(SUM(line_amount),0) s FROM order_lines "
            "WHERE order_id=? AND status='stopped'", (order_id,)).fetchone()["s"]
        self.db.execute(
            "UPDATE orders SET refundable_total=?,updated_at=? WHERE order_id=?",
            (total, now_iso(), order_id))

    def _apply_stop_result(self, order_id, sid, body):
        ts = now_iso()
        for ln in body.get("stopped", []):
            self.db.execute(
                "UPDATE order_lines SET status='stopped',updated_at=? "
                "WHERE order_id=? AND stall_id=? AND product_id=? AND qty=?",
                (ts, order_id, sid, ln["product_id"], ln["qty"]))
        for ln in body.get("collected", []):
            self.db.execute(
                "UPDATE order_lines SET status='collected',updated_at=? "
                "WHERE order_id=? AND stall_id=? AND product_id=? AND qty=?",
                (ts, order_id, sid, ln["product_id"], ln["qty"]))
        self._recompute_refundable(order_id)

    # ---------- 停领申请 ----------
    def stop_order(self, order_id):
        with self.lock:
            order = self.db.execute("SELECT * FROM orders WHERE order_id=?",
                                    (order_id,)).fetchone()
            if not order:
                return 404, {"error": f"查无订单 {order_id}"}
            if order["status"] != "paid":
                return 409, {"error": "只有已收款订单可申请停领",
                             "status": order["status"]}
            results, any_pending = [], False
            for sid in [r["stall_id"] for r in self.db.execute(
                    "SELECT DISTINCT stall_id FROM order_lines WHERE order_id=? ORDER BY stall_id",
                    (order_id,)).fetchall()]:
                # 已出终态的摊不再打扰。
                active = self.db.execute(
                    "SELECT DISTINCT status FROM order_lines WHERE order_id=? AND stall_id=?",
                    (order_id, sid)).fetchall()
                statuses = {r["status"] for r in active}
                if statuses <= {"collected", "stopped"}:
                    results.append({"stall_id": sid, "state": "settled",
                                    "statuses": sorted(statuses)})
                    continue
                self.db.execute(
                    "UPDATE order_lines SET status='stop_pending',updated_at=? "
                    "WHERE order_id=? AND stall_id=? AND status='reserved'",
                    (now_iso(), order_id, sid))
                status, body = http_post(
                    self.stall_url(sid), f"/orders/{order_id}/stop", {}, timeout=3)
                if status is None:
                    any_pending = True
                    self.enqueue("stall_stop", "stall", sid,
                                 {"order_id": order_id, "stall_id": sid})
                    results.append({"stall_id": sid, "state": "pending_confirmation"})
                else:
                    self._apply_stop_result(order_id, sid, body)
                    results.append({"stall_id": sid, "state": "confirmed",
                                    "stopped": body.get("stopped", []),
                                    "collected": body.get("collected", [])})
            view = self.order_view(order_id)
            view["stop_request"] = {"all_confirmed": not any_pending, "stalls": results}
            return 200, view

    # ---------- 退款（现有现金约束 + 订单可退余额） ----------
    def _pay_refund(self, order_id, receipt_id, amount):
        if amount <= 0:
            return 400, {"error": "退款金额必须为正"}
        order = self.db.execute("SELECT * FROM orders WHERE order_id=?",
                                (order_id,)).fetchone()
        if not order or order["status"] != "paid":
            return 409, {"error": "订单未收款，无退款可办"}
        available = order["refundable_total"] - order["refunded_total"]
        if amount > available:
            return 409, {"error": "超过该订单当前可退未退余额",
                         "refundable_total": order["refundable_total"],
                         "refunded_total": order["refunded_total"],
                         "payable_now": available}
        drawer = self.active_drawer()
        if not drawer:
            return 409, {"error": "柜台没有活动币匣，无法退付现金"}
        day = self.meta_get("business_day")
        cap_row = self.db.execute("SELECT cap FROM daily_caps WHERE day=?", (day,)).fetchone()
        if not cap_row:
            return 409, {"error": "会计尚未签发当日离线退款上限，不能退款"}
        used = self.db.execute(
            "SELECT COALESCE(SUM(amount),0) s FROM refunds WHERE day=?", (day,)).fetchone()["s"]
        if used + amount > cap_row["cap"]:
            return 409, {"error": "超过当日离线退款上限",
                         "cap": cap_row["cap"], "used_today": used,
                         "payable_now": available}
        combo = find_change(amount, drawer["counts"], drawer["reserves"])
        if combo is None:
            return 409, {"error": f"无法在保持找零储备下凑出退款 {amount} 元，本次不付，"
                                  "可退未退金额保留，之后可再办",
                         "payable_now": available}
        counts = dict(drawer["counts"])
        for d, n in combo.items():
            counts[d] -= n
        self.save_counts(drawer["drawer_id"], counts)
        fseq = self.next_seq("refund")
        fid = f"F{self.meta_get('terminal_id')}-{fseq}"
        self.db.execute(
            "INSERT INTO refunds(refund_id,receipt_id,order_id,day,amount,drawer_id,"
            "created_at) VALUES(?,?,?,?,?,?,?)",
            (fid, receipt_id, order_id, day, amount, drawer["drawer_id"], now_iso()))
        self.db.execute("UPDATE receipts SET refunded_total=refunded_total+? WHERE receipt_id=?",
                        (amount, receipt_id))
        self.db.execute("UPDATE orders SET refunded_total=refunded_total+? WHERE order_id=?",
                        (amount, order_id))
        self.log_event(drawer["drawer_id"], "order_refund",
                       {"refund_id": fid, "order_id": order_id,
                        "receipt_id": receipt_id, "amount": amount, "combo": combo})
        self.enqueue("refund_report", "accounting", self.accounting_url(), {
            "refund_id": fid, "receipt_id": receipt_id,
            "terminal_id": self.meta_get("terminal_id"), "day": day,
            "amount": amount, "drawer_id": drawer["drawer_id"],
            "created_at": now_iso()})
        self.flush_outbox()
        return 200, {"refund_id": fid, "order_id": order_id, "receipt_id": receipt_id,
                     "amount": amount, "combo": combo,
                     "drawer_value": drawer_value(counts),
                     "refundable_remaining":
                         order["refundable_total"] - order["refunded_total"] - amount}

    def order_refund(self, order_id, p):
        with self.lock:
            order = self.db.execute("SELECT * FROM orders WHERE order_id=?",
                                    (order_id,)).fetchone()
            if not order:
                return 404, {"error": f"查无订单 {order_id}"}
            amount = p.get("amount")
            if amount is None:
                amount = order["refundable_total"] - order["refunded_total"]
                if amount == 0:
                    return 409, {"error": "当前没有已确认可退的金额",
                                 "refundable_total": order["refundable_total"],
                                 "refunded_total": order["refunded_total"]}
            return self._pay_refund(order_id, order["receipt_id"], int(amount))

    def receipt_refund(self, p):
        """原收据退款入口：同样受该订单可退余额约束。"""
        with self.lock:
            rec = self.db.execute("SELECT * FROM receipts WHERE receipt_id=?",
                                  (p["receipt_id"],)).fetchone()
            if not rec:
                return 404, {"error": f"本台查无收据 {p['receipt_id']}"}
            if not rec["order_id"]:
                return 409, {"error": "该收据非合单订单收据，请走普通终端流程"}
            return self._pay_refund(rec["order_id"], rec["receipt_id"], int(p["amount"]))

    # ---------- outbox：会计事件 + 摊位事件 ----------
    def _route(self, row):
        if row["target_type"] == "accounting":
            path = {
                "terminal_register": "/terminals/register",
                "drawer_register": "/drawers/register",
                "receipt_report": "/reports/receipts",
                "refund_report": "/reports/refunds",
            }[row["event_type"]]
            return row["target"], path
        sid = row["target"]
        url = self.stall_url(sid)
        if not url:
            return None, None
        oid = json.loads(row["payload_json"])["order_id"]
        if row["event_type"] == "stall_stop":
            return url, f"/orders/{oid}/stop"
        if row["event_type"] == "stall_release":
            return url, f"/reservations/{oid}/release"
        raise ValueError(f"未知摊位事件 {row['event_type']}")

    def flush_outbox(self):
        all_ok = True
        for row in self.db.execute(
                "SELECT * FROM outbox WHERE status='pending' AND held=0 ORDER BY id").fetchall():
            base, path = self._route(row)
            payload = json.loads(row["payload_json"])
            if base is None:
                all_ok = False
                continue
            status, body = http_post(base, path, payload, timeout=3)
            self.db.execute("UPDATE outbox SET attempts=attempts+1 WHERE id=?", (row["id"],))
            if status is not None and status < 500:
                self.db.execute("UPDATE outbox SET status='sent' WHERE id=?", (row["id"],))
                if row["event_type"] == "receipt_report":
                    self.db.execute("UPDATE receipts SET reported=1 WHERE receipt_id=?",
                                    (payload["receipt_id"],))
                elif row["event_type"] == "refund_report":
                    self.db.execute("UPDATE refunds SET reported=1 WHERE refund_id=?",
                                    (payload["refund_id"],))
                elif row["event_type"] == "stall_stop" and status == 200:
                    self._apply_stop_result(payload["order_id"], payload["stall_id"], body)
            else:
                all_ok = False
        return all_ok

    def sync_flush(self, _p=None):
        with self.lock:
            ok = self.flush_outbox()
            pending = self.db.execute(
                "SELECT COUNT(*) c FROM outbox WHERE status='pending'").fetchone()["c"]
            return 200, {"flushed": ok, "pending": pending}

    def admin_hold(self, p):
        with self.lock:
            if p["held"]:
                self.meta_set("hold_new", "1")
                self.db.execute("UPDATE outbox SET held=1 WHERE status='pending'")
            else:
                self.meta_set("hold_new", "0")
                self.db.execute("UPDATE outbox SET held=0")
            c = self.db.execute("SELECT COUNT(*) c FROM outbox WHERE held=1").fetchone()["c"]
            return 200, {"held": c, "hold_new": self.meta_get("hold_new") == "1"}

    # ---------- 查询 ----------
    def order_view(self, order_id):
        order = self.db.execute("SELECT * FROM orders WHERE order_id=?",
                                (order_id,)).fetchone()
        if not order:
            return None
        stalls = {}
        for r in self.db.execute(
                "SELECT * FROM order_lines WHERE order_id=? ORDER BY stall_id,product_id",
                (order_id,)).fetchall():
            stalls.setdefault(r["stall_id"], []).append(dict(r))
        stall_views = []
        for sid, lines in stalls.items():
            stat = sorted({ln["status"] for ln in lines})
            vrow = self.db.execute("SELECT token,amount FROM order_vouchers "
                                   "WHERE order_id=? AND stall_id=?", (order_id, sid)).fetchone()
            stall_views.append({
                "stall_id": sid, "line_statuses": stat, "lines": lines,
                "voucher": None if not vrow else {"token": vrow["token"],
                                                   "amount": vrow["amount"]}})
        vouchers = [{"stall_id": r["stall_id"], "token": r["token"], "amount": r["amount"],
                     "lines": json.loads(r["lines_json"])} for r in self.db.execute(
                    "SELECT * FROM order_vouchers WHERE order_id=? ORDER BY stall_id",
                    (order_id,)).fetchall()]
        refunds = [dict(r) for r in self.db.execute(
            "SELECT refund_id,amount,created_at FROM refunds WHERE order_id=? ORDER BY refund_id",
            (order_id,)).fetchall()]
        return {
            "order_id": order_id, "status": order["status"],
            "fail_reason": order["fail_reason"],
            "total": order["total"], "tendered": order["tendered"],
            "receipt_id": order["receipt_id"],
            "stalls": stall_views, "vouchers": vouchers,
            "refundable_total": order["refundable_total"],
            "refunded_total": order["refunded_total"],
            "payable_now": order["refundable_total"] - order["refunded_total"],
            "refunds": refunds,
        }

    def get_order(self, order_id):
        with self.lock:
            view = self.order_view(order_id)
            return (200, view) if view else (404, {"error": f"查无订单 {order_id}"})

    def orders_list(self):
        rows = self.db.execute(
            "SELECT order_id,status,total,tendered,receipt_id,refundable_total,"
            "refunded_total,fail_reason,created_at FROM orders ORDER BY created_at").fetchall()
        return 200, [dict(r) for r in rows]

    def state_payload(self):
        drawer = self.active_drawer()
        day = self.meta_get("business_day")
        orders = self.db.execute(
            "SELECT COUNT(*) n, COALESCE(SUM(CASE WHEN status='paid' THEN 1 ELSE 0 END),0) paid "
            "FROM orders").fetchone()
        pending = self.db.execute(
            "SELECT COUNT(*) c FROM outbox WHERE status='pending'").fetchone()["c"]
        return {
            "terminal_id": self.meta_get("terminal_id"),
            "business_day": day,
            "active_drawer": None if not drawer else {
                "drawer_id": drawer["drawer_id"], "counts": drawer["counts"],
                "reserves": drawer["reserves"], "value": drawer_value(drawer["counts"])},
            "orders": {"total": orders["n"], "paid": orders["paid"]},
            "caps": self.caps_payload(),
            "outbox_pending": pending,
        }


def _reconcile_loop(counter: "Counter"):
    """恢复通信后继续处理未结事项：补送停领/释放/会计报告，收敛停领结果。"""
    while True:
        time.sleep(1.0)
        try:
            with counter.lock:
                counter.flush_outbox()
        except Exception:  # noqa: BLE001
            pass


class Handler(BaseHTTPRequestHandler):
    server_version = "MarketOrderCounter/1.0"

    def _send(self, status, body):
        data = json.dumps(body, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def _body(self):
        n = int(self.headers.get("Content-Length", 0))
        return json.loads(self.rfile.read(n).decode("utf-8")) if n else {}

    def log_message(self, *args):
        pass

    def do_GET(self):
        c: Counter = self.server.counter
        try:
            if self.path == "/health":
                self._send(200, {"ok": True, "counter": c.meta_get("terminal_id")})
            elif self.path == "/state":
                with c.lock:
                    self._send(200, c.state_payload())
            elif self.path == "/orders":
                with c.lock:
                    st, body = c.orders_list()
                self._send(st, body)
            elif self.path.startswith("/orders/"):
                oid = self.path.rsplit("/", 1)[1]
                with c.lock:
                    st, body = c.get_order(oid)
                self._send(st, body)
            else:
                self._send(404, {"error": "unknown path"})
        except Exception as e:  # noqa: BLE001
            self._send(500, {"error": str(e)})

    def do_POST(self):
        c: Counter = self.server.counter
        p = self._body()
        path = self.path
        try:
            with c.lock:
                if path == "/admin/init":
                    st, body = c.admin_init(p)
                elif path == "/admin/stalls":
                    st, body = c.register_stalls(p)
                elif path == "/admin/hold":
                    st, body = c.admin_hold(p)
                elif path == "/day/open":
                    st, body = c.open_day(p)
                elif path == "/caps/refresh":
                    st, body = 200, {"cap": c.refresh_cap()}
                elif path == "/orders":
                    st, body = c.submit_order(p)
                elif path == "/refunds":
                    st, body = c.receipt_refund(p)
                elif path == "/reports/collections":
                    st, body = c.collection_report(p)
                elif path == "/sync/flush":
                    st, body = c.sync_flush(p)
                elif (path.startswith("/orders/") and path.endswith("/stop")):
                    st, body = c.stop_order(path.split("/")[2])
                elif (path.startswith("/orders/") and path.endswith("/refunds")):
                    st, body = c.order_refund(path.split("/")[2], p)
                else:
                    st, body = 404, {"error": "unknown path"}
            self._send(st, body)
        except Exception as e:  # noqa: BLE001
            self._send(500, {"error": str(e)})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--db", required=True)
    args = ap.parse_args()
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    srv.counter = Counter(args.db)
    threading.Thread(target=_reconcile_loop, args=(srv.counter,),
                     daemon=True).start()
    print(f"order counter on http://127.0.0.1:{args.port} db={args.db}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
