"""会计台（独立进程 + 独立 SQLite）。

职责：
  * 为每台终端签发每日可离线退款上限；
  * 登记币匣，靠内容哈希阻止同一实物换号重登；
  * 交接状态机：申报 -> 在途 -> 目标确认；确认前绝不把内容同时算给两台；
  * 汇总已核对交易，给出尚未回报离线退款的上下界：
      下界 0，上界 = 已发上限 - 已确认退款；
  * 仅当终端结束受理且该日全部已受理回执均已回报，才锁定最终日结；
  * 锁定后的迟报/重报：幂等去重，真实新单标记 late，仍归原班次，不改新台余额。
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

from common import now_iso, open_db, verify_token, http_post, http_get, find_change

DDL = """
CREATE TABLE IF NOT EXISTS terminals(
  terminal_id TEXT PRIMARY KEY,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS drawers(
  drawer_id TEXT PRIMARY KEY,
  terminal_id TEXT,
  content_hash TEXT NOT NULL,
  counts_json TEXT NOT NULL,
  status TEXT NOT NULL,          -- active / in_transit
  source_terminal TEXT,
  handoff_id TEXT,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS daily_caps(
  terminal_id TEXT NOT NULL,
  day TEXT NOT NULL,
  cap INTEGER NOT NULL,
  PRIMARY KEY(terminal_id, day)
);
CREATE TABLE IF NOT EXISTS receipts(
  receipt_id TEXT PRIMARY KEY,
  terminal_id TEXT NOT NULL,
  day TEXT NOT NULL,
  price INTEGER NOT NULL,
  tendered INTEGER NOT NULL,
  change INTEGER NOT NULL,
  net_received INTEGER NOT NULL,
  drawer_id TEXT NOT NULL,
  created_at TEXT NOT NULL,
  reported_at TEXT NOT NULL,
  is_late INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS refunds(
  refund_id TEXT PRIMARY KEY,
  terminal_id TEXT NOT NULL,
  day TEXT NOT NULL,
  receipt_id TEXT NOT NULL,
  amount INTEGER NOT NULL,
  drawer_id TEXT NOT NULL,
  created_at TEXT NOT NULL,
  reported_at TEXT NOT NULL,
  is_late INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS handoffs(
  handoff_id TEXT PRIMARY KEY,
  drawer_id TEXT NOT NULL,
  source_terminal TEXT NOT NULL,
  target_terminal TEXT NOT NULL,
  qty_total INTEGER NOT NULL,
  counts_json TEXT NOT NULL,
  token TEXT NOT NULL,
  status TEXT NOT NULL,          -- declared / confirmed
  created_at TEXT NOT NULL,
  confirmed_at TEXT
);
CREATE TABLE IF NOT EXISTS settlements(
  terminal_id TEXT NOT NULL,
  day TEXT NOT NULL,
  locked INTEGER NOT NULL DEFAULT 0,
  receipt_count INTEGER NOT NULL DEFAULT 0,
  refund_count INTEGER NOT NULL DEFAULT 0,
  locked_at TEXT,
  PRIMARY KEY(terminal_id, day)
);
-- 摊位登记（用于寄售批次/库存查询与断线识别）。
CREATE TABLE IF NOT EXISTS stalls(
  stall_id TEXT PRIMARY KEY,
  base_url TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
-- 摊位实际出货形成的寄售应收明细。主键 event_key=出货事件号+批次号，天然幂等：
-- 重复、乱序、断线后补报都只记一件一次，不会多计；未报的批次不会先计。
CREATE TABLE IF NOT EXISTS consign_sales(
  event_key TEXT PRIMARY KEY,
  event_id TEXT NOT NULL,
  stall_id TEXT NOT NULL,
  consignor_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  qty INTEGER NOT NULL,
  settle_unit INTEGER NOT NULL,
  payable INTEGER NOT NULL,
  order_id TEXT,
  created_at TEXT NOT NULL,
  reported_at TEXT NOT NULL,
  is_late INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS terminal_urls(
  terminal_id TEXT PRIMARY KEY,
  base_url TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
-- 寄售结款申请/授权/结果。status: approved / cancel_pending / paid / cancelled
CREATE TABLE IF NOT EXISTS consign_payouts(
  request_id TEXT PRIMARY KEY,
  consignor_id TEXT NOT NULL,
  amount INTEGER NOT NULL,
  terminal_id TEXT NOT NULL,
  status TEXT NOT NULL,
  receipt_id TEXT,
  drawer_id TEXT,
  payment_day TEXT,
  paid_at TEXT,
  cancel_requested_at TEXT,
  cancelled_at TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS consign_payout_events(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  request_id TEXT NOT NULL,
  kind TEXT NOT NULL,
  detail_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);
-- 摊位摘要缓存：上次成功同步的批次信息，配合 sync_status 区分未同步数据。
CREATE TABLE IF NOT EXISTS consign_snapshots(
  stall_id TEXT PRIMARY KEY,
  data_json TEXT NOT NULL,
  fetched_at TEXT NOT NULL,
  ok INTEGER NOT NULL
);
"""


def content_hash(counts: dict) -> str:
    raw = json.dumps(counts, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()[:16]


class Accounting:
    def __init__(self, db_path: str):
        self.db = open_db(db_path)
        self.db.executescript(DDL)
        self.lock = threading.RLock()

    def is_locked(self, terminal_id, day):
        row = self.db.execute(
            "SELECT locked FROM settlements WHERE terminal_id=? AND day=?",
            (terminal_id, day)).fetchone()
        return bool(row and row["locked"])

    def register_terminal(self, p):
        with self.lock:
            self.db.execute(
                "INSERT OR IGNORE INTO terminals(terminal_id,created_at) VALUES(?,?)",
                (p["terminal_id"], now_iso()))
            return 200, {"terminal_id": p["terminal_id"]}

    def register_drawer(self, p):
        with self.lock:
            tid, did = p["terminal_id"], p["drawer_id"]
            counts = {int(k): int(v) for k, v in p["counts"].items()}
            h = content_hash(counts)
            dup_hash = self.db.execute(
                "SELECT drawer_id,terminal_id,status FROM drawers WHERE content_hash=? "
                "AND drawer_id<>?", (h, did)).fetchone()
            if dup_hash:
                return 409, {"error": "该实物内容已登记为编号 "
                                     f"{dup_hash['drawer_id']}，不能作为另一编号的新匣",
                             "existing_drawer": dup_hash["drawer_id"]}
            row = self.db.execute("SELECT * FROM drawers WHERE drawer_id=?", (did,)).fetchone()
            if row:
                if row["terminal_id"] != tid or row["status"] != "active":
                    return 409, {"error": f"币匣 {did} 当前不归属本台活动位"
                                          f"（状态 {row['status']}，归属 {row['terminal_id']}）",
                                 "status": row["status"]}
                return 200, {"drawer_id": did, "note": "幂等：币匣已登记"}
            self.db.execute(
                "INSERT INTO drawers(drawer_id,terminal_id,content_hash,counts_json,status,"
                "source_terminal,updated_at) VALUES(?,?,?,?,?,?,?)",
                (did, tid, h, json.dumps(counts), "active", tid, now_iso()))
            self.register_terminal({"terminal_id": tid})
            return 200, {"drawer_id": did, "content_hash": h}

    def issue_cap(self, p):
        with self.lock:
            tid, day, cap = p["terminal_id"], p["day"], int(p["cap"])
            self.register_terminal({"terminal_id": tid})
            self.db.execute(
                "INSERT INTO daily_caps(terminal_id,day,cap) VALUES(?,?,?) "
                "ON CONFLICT(terminal_id,day) DO UPDATE SET cap=excluded.cap", (tid, day, cap))
            return 200, {"terminal_id": tid, "day": day, "cap": cap}

    def query_cap(self, p):
        with self.lock:
            row = self.db.execute("SELECT cap FROM daily_caps WHERE terminal_id=? AND day=?",
                                  (p["terminal_id"], p["day"])).fetchone()
            return 200, {"cap": row["cap"] if row else None}

    def report_receipt(self, p):
        with self.lock:
            rid = p["receipt_id"]
            late = 1 if self.is_locked(p["terminal_id"], p["day"]) else 0
            row = self.db.execute("SELECT * FROM receipts WHERE receipt_id=?", (rid,)).fetchone()
            if row:
                return 200, {"receipt_id": rid, "note": "重复回报，幂等忽略",
                             "is_late": row["is_late"]}
            self.db.execute(
                "INSERT INTO receipts(receipt_id,terminal_id,day,price,tendered,change,"
                "net_received,drawer_id,created_at,reported_at,is_late)"
                " VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (rid, p["terminal_id"], p["day"], p["price"], p["tendered"], p["change"],
                 p["net_received"], p["drawer_id"], p["created_at"], now_iso(), late))
            return 200, {"receipt_id": rid, "is_late": late}

    def report_refund(self, p):
        with self.lock:
            fid, tid, day = p["refund_id"], p["terminal_id"], p["day"]
            late = 1 if self.is_locked(tid, day) else 0
            row = self.db.execute("SELECT refund_id,is_late FROM refunds WHERE refund_id=?",
                                  (fid,)).fetchone()
            if row:
                return 200, {"refund_id": fid, "note": "重复回报，幂等忽略",
                             "is_late": row["is_late"]}
            rec = self.db.execute("SELECT * FROM receipts WHERE receipt_id=?",
                                  (p["receipt_id"],)).fetchone()
            if rec:
                already = self.db.execute(
                    "SELECT COALESCE(SUM(amount),0) s FROM refunds WHERE receipt_id=?",
                    (p["receipt_id"],)).fetchone()["s"]
                if already + p["amount"] > rec["net_received"]:
                    return 409, {"error": "退款累计超过该收据实收"}
            self.db.execute(
                "INSERT INTO refunds(refund_id,terminal_id,day,receipt_id,amount,drawer_id,"
                "created_at,reported_at,is_late) VALUES(?,?,?,?,?,?,?,?,?)",
                (fid, tid, day, p["receipt_id"], p["amount"], p["drawer_id"],
                 p["created_at"], now_iso(), late))
            return 200, {"refund_id": fid, "is_late": late}

    def declare_handoff(self, p):
        with self.lock:
            hid, did = p["handoff_id"], p["drawer_id"]
            fields = {"handoff_id": hid, "drawer_id": did, "source": p["source"],
                      "target": p["target"], "qty_total": p["qty_total"]}
            if not verify_token(fields, p["token"]):
                return 403, {"error": "交接令牌签名核验失败"}
            existing = self.db.execute("SELECT * FROM handoffs WHERE handoff_id=?",
                                       (hid,)).fetchone()
            if existing:
                if existing["status"] == "confirmed":
                    return 409, {"error": "交接已确认完成，迟到的重复申报不能让原台重新使用该匣"}
                return 200, {"handoff_id": hid, "status": existing["status"],
                            "note": "幂等申报"}
            drawer = self.db.execute("SELECT * FROM drawers WHERE drawer_id=?", (did,)).fetchone()
            if not drawer:
                return 404, {"error": "会计账上无此币匣，源台可能从未登记"}
            if drawer["status"] == "in_transit":
                return 409, {"error": "该币匣已在途，不能重复发起交割"}
            if drawer["terminal_id"] != p["source"]:
                return 409, {"error": "只有归属源台能发起交接"}
            self.db.execute(
                "INSERT INTO handoffs(handoff_id,drawer_id,source_terminal,target_terminal,"
                "qty_total,counts_json,token,status,created_at) VALUES(?,?,?,?,?,?,?,?,?)",
                (hid, did, p["source"], p["target"], p["qty_total"],
                 json.dumps(p["counts"]), p["token"], "declared", now_iso()))
            # 关键：一旦申报，实物即转为在途，从源台活动余额中移除；
            # 同时按封存时的真实面额明细刷新内容哈希，供后续换号重登拦截。
            self.db.execute(
                "UPDATE drawers SET status='in_transit',handoff_id=?,counts_json=?,"
                "content_hash=?,updated_at=? WHERE drawer_id=?",
                (hid, json.dumps(p["counts"]), content_hash(
                    {int(k): int(v) for k, v in p["counts"].items()}), now_iso(), did))
            return 200, {"handoff_id": hid, "status": "declared",
                        "note": "币匣转为在途，确认前不计入任何一台余额"}

    def confirm_handoff(self, p):
        with self.lock:
            hid, did = p["handoff_id"], p["drawer_id"]
            fields = {"handoff_id": hid, "drawer_id": did, "source": p["source"],
                      "target": p["target"], "qty_total": p["qty_total"]}
            if not verify_token(fields, p["token"]):
                return 403, {"error": "交接令牌签名核验失败"}
            h = self.db.execute("SELECT * FROM handoffs WHERE handoff_id=?", (hid,)).fetchone()
            if not h:
                # 目标确认先于源台申报到达：给可重试状态，终端 outbox 会保留补投。
                return 503, {"error": "会计尚无该交接的在途记录（申报可能仍在途中），请稍后重试",
                             "handoff_id": hid}
            if h["status"] == "confirmed":
                return 200, {"handoff_id": hid, "status": "confirmed",
                            "note": "重复确认，幂等返回"}
            if h["drawer_id"] != did or h["qty_total"] != p["qty_total"]:
                return 409, {"error": "确认内容与在途申报不符，拒收"}
            self.db.execute(
                "UPDATE drawers SET status='active',terminal_id=?,source_terminal=?,"
                "handoff_id=?,updated_at=? WHERE drawer_id=?",
                (p["target"], p["source"], hid, now_iso(), did))
            self.db.execute(
                "UPDATE handoffs SET status='confirmed',confirmed_at=? WHERE handoff_id=?",
                (now_iso(), hid))
            return 200, {"handoff_id": hid, "status": "confirmed",
                        "drawer_id": did, "owner": p["target"]}

    # ---------- 摊位登记 / 寄售台账 ----------
    def register_stall(self, p):
        with self.lock:
            sid = p["stall_id"]
            self.db.execute(
                "INSERT INTO stalls(stall_id,base_url,updated_at) VALUES(?,?,?) "
                "ON CONFLICT(stall_id) DO UPDATE SET base_url=excluded.base_url,"
                "updated_at=excluded.updated_at",
                (sid, p["base_url"], now_iso()))
            return 200, {"stall_id": sid, "base_url": p["base_url"]}

    def report_consign_sale(self, p):
        """摊位实际出货的批次明细：event_id+批次号 幂等，同一件出货绝不重计。"""
        with self.lock:
            sid = p["stall_id"]
            added = 0
            for part in p.get("parts", []):
                if int(part.get("qty", 0)) <= 0:
                    continue
                key = f"{p['event_id']}:{part['batch_id']}"
                if self.db.execute("SELECT 1 FROM consign_sales WHERE event_key=?",
                                   (key,)).fetchone():
                    continue
                self.db.execute(
                    "INSERT INTO consign_sales(event_key,event_id,stall_id,consignor_id,"
                    "product_id,batch_id,qty,settle_unit,payable,order_id,created_at,"
                    "reported_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
                    (key, p["event_id"], sid, part["consignor_id"],
                     p["product_id"], part["batch_id"], int(part["qty"]),
                     int(part["settle_unit"]), int(part["payable"]),
                     p.get("order_id"), p.get("created_at", now_iso()), now_iso()))
                added += 1
            return 200, {"stall_id": sid, "event_id": p["event_id"], "applied": added,
                         "note": "重复/乱序/补报均幂等，同一件出货只计一次"}

    def _pull_stall(self, sid, url):
        """从摊位拉取批次摘要 + 尚未报到的寄售出货事件。"""
        status, body = http_get(url, "/consignments", timeout=2.5)
        if status != 200:
            self.db.execute(
                "INSERT INTO consign_snapshots(stall_id,data_json,fetched_at,ok) "
                "VALUES(?,'{}',?,0) ON CONFLICT(stall_id) DO UPDATE SET "
                "fetched_at=excluded.fetched_at,ok=0", (sid, now_iso()))
            return False
        self.db.execute(
            "INSERT INTO consign_snapshots(stall_id,data_json,fetched_at,ok) VALUES(?,?,?,1) "
            "ON CONFLICT(stall_id) DO UPDATE SET data_json=excluded.data_json,"
            "fetched_at=excluded.fetched_at,ok=1",
            (sid, json.dumps(body, ensure_ascii=False), now_iso()))
        st, pend = http_get(url, "/reports/consign_sales/pending", timeout=2.5)
        if st == 200:
            for ev in pend.get("events", []):
                self.report_consign_sale(ev)
        return True

    def sync_stalls(self):
        with self.lock:
            out = []
            for r in self.db.execute("SELECT stall_id,base_url FROM stalls ORDER BY stall_id"):
                ok = self._pull_stall(r["stall_id"], r["base_url"])
                out.append({"stall_id": r["stall_id"], "synced": ok})
            return 200, {"stalls": out}

    def _stall_status(self):
        """各摊位同步状态：可区分尚未同步/断线的摊位信息。"""
        out = []
        snap = {r["stall_id"]: r for r in self.db.execute(
            "SELECT stall_id,data_json,fetched_at,ok FROM consign_snapshots")}
        for r in self.db.execute("SELECT stall_id,base_url FROM stalls ORDER BY stall_id"):
            s = snap.get(r["stall_id"])
            out.append({
                "stall_id": r["stall_id"], "base_url": r["base_url"],
                "sync_status": "unknown" if not s else ("synced" if s["ok"] else "unreachable"),
                "last_synced_at": s["fetched_at"] if s else None,
                "note": (None if s and s["ok"] else
                         "摊位当前不可达；以下批次/入库信息来自上次成功同步，"
                         "可能已落后于摊位实物") if s else "尚未同步过该摊位",
            })
        return out

    def _snapshot_batches(self):
        batches = []
        for r in self.db.execute(
                "SELECT stall_id,data_json,fetched_at,ok FROM consign_snapshots ORDER BY stall_id"):
            data = json.loads(r["data_json"]) if r["ok"] else {}
            for c in data.get("consignors", []):
                for b in c.get("batches", []):
                    batches.append({**b, "stall_id": r["stall_id"],
                                    "consignor_id": c["consignor_id"],
                                    "snapshot_ok": bool(r["ok"])})
        return batches

    def _consign_finance(self, consignor_id=None):
        where, args = "", []
        if consignor_id:
            where, args = "WHERE consignor_id=?", [consignor_id]
        known = self.db.execute(
            f"SELECT COALESCE(SUM(payable),0) s FROM consign_sales {where}", args).fetchone()["s"]
        paid = self.db.execute(
            "SELECT COALESCE(SUM(amount),0) s FROM consign_payouts WHERE status='paid' "
            + ("AND consignor_id=?" if consignor_id else ""),
            ([consignor_id] if consignor_id else [])).fetchone()["s"]
        occupied = self.db.execute(
            "SELECT COALESCE(SUM(amount),0) s FROM consign_payouts "
            "WHERE status IN ('approved','cancel_pending') "
            + ("AND consignor_id=?" if consignor_id else ""),
            ([consignor_id] if consignor_id else [])).fetchone()["s"]
        return {"known_payable": known, "paid": paid, "occupied": occupied,
                "available": max(0, known - paid - occupied)}

    def consignment_query(self, consignor_id=None):
        with self.lock:
            stalls = self._stall_status()
            batches = self._snapshot_batches()
            if consignor_id:
                batches = [b for b in batches if b["consignor_id"] == consignor_id]
            # 会计已收到、摊位摘要尚未反映的出货（如摊位断线），单独按寄售人计入。
            by_consignor = {}
            for b in batches:
                c = by_consignor.setdefault(b["consignor_id"], {
                    "consignor_id": b["consignor_id"], "qty_in": 0, "qty_sold": 0,
                    "qty_reclaimed": 0, "qty_remaining": 0, "batches": [],
                    "stalls_seen": []})
                c["qty_in"] += b["qty_in"]
                c["qty_sold"] += b["qty_sold"]
                c["qty_reclaimed"] += b["qty_reclaimed"]
                c["qty_remaining"] += b["qty_remaining"]
                if b["stall_id"] not in c["stalls_seen"]:
                    c["stalls_seen"].append(b["stall_id"])
                c["batches"].append(b)
            sales = self.db.execute(
                "SELECT consignor_id, stall_id, product_id, batch_id, "
                "SUM(qty) qty, SUM(payable) payable FROM consign_sales "
                + ("WHERE consignor_id=? " if consignor_id else "")
                + "GROUP BY consignor_id,stall_id,product_id,batch_id "
                  "ORDER BY consignor_id,stall_id,product_id,batch_id",
                ([consignor_id] if consignor_id else [])).fetchall()
            for r in sales:
                c = by_consignor.setdefault(r["consignor_id"], {
                    "consignor_id": r["consignor_id"], "qty_in": 0, "qty_sold": 0,
                    "qty_reclaimed": 0, "qty_remaining": 0, "batches": [],
                    "stalls_seen": []})
                c.setdefault("reported_sales", []).append(dict(r))
            if consignor_id and consignor_id not in by_consignor:
                by_consignor[consignor_id] = {
                    "consignor_id": consignor_id, "qty_in": 0, "qty_sold": 0,
                    "qty_reclaimed": 0, "qty_remaining": 0, "batches": [],
                    "stalls_seen": []}
            payload = []
            for cid in sorted(by_consignor):
                c = by_consignor[cid]
                c.update(self._consign_finance(cid))
                payload.append(c)
            return 200, {
                "stalls": stalls,
                "consignors": payload,
                "finance": self._consign_finance(consignor_id),
                "note": "已知应付来自摊位实际出货回报；未同步摊位的信息可能滞后，"
                        "其已售数量以摊位回报为准，未回报前不形成应付。",
            }

    # ---------- 寄售结款：申请 -> 批准占用 -> 终端付款 / 取消 ----------
    def _payout_view(self, r):
        d = dict(r)
        d["events"] = [dict(e) for e in self.db.execute(
            "SELECT kind,detail_json,created_at FROM consign_payout_events "
            "WHERE request_id=? ORDER BY id", (r["request_id"],)).fetchall()]
        return d

    def _log_payout(self, request_id, kind, detail):
        self.db.execute(
            "INSERT INTO consign_payout_events(request_id,kind,detail_json,created_at) "
            "VALUES(?,?,?,?)", (request_id, kind, json.dumps(detail, ensure_ascii=False),
                                now_iso()))

    def request_payout(self, p):
        """申请结款/批准。同号同内容幂等返回原结果；同号改内容一律 409。"""
        with self.lock:
            rid, cid = p["request_id"], p["consignor_id"]
            amount, tid = int(p["amount"]), p["terminal_id"]
            if amount <= 0:
                return 400, {"error": "结款金额必须为正整数"}
            row = self.db.execute("SELECT * FROM consign_payouts WHERE request_id=?",
                                  (rid,)).fetchone()
            if row:
                if (row["consignor_id"] != cid or row["amount"] != amount
                        or row["terminal_id"] != tid):
                    return 409, {"error": "相同申请号的内容（寄售人/金额/付款终端）不一致，拒绝",
                                 "request_id": rid}
                return 200, {**self._payout_view(row), "idempotent": True,
                             "query": self._consign_finance(cid)}
            fin = self._consign_finance(cid)
            if amount > fin["available"]:
                return 409, {"error": "超过该寄售人当前可申请金额（已知应付-已付-占用）",
                             **fin, "requested": amount}
            ts = now_iso()
            self.db.execute(
                "INSERT INTO consign_payouts(request_id,consignor_id,amount,terminal_id,"
                "status,created_at,updated_at) VALUES(?,?,?,?,'approved',?,?)",
                (rid, cid, amount, tid, ts, ts))
            self._log_payout(rid, "approved", {
                "consignor_id": cid, "amount": amount, "terminal_id": tid})
            row = self.db.execute("SELECT * FROM consign_payouts WHERE request_id=?",
                                  (rid,)).fetchone()
            return 200, {**self._payout_view(row), "query": self._consign_finance(cid)}

    def payout_report(self, p):
        """付款终端回报实际付款结果（断线后可迟到）。"""
        with self.lock:
            rid = p["request_id"]
            row = self.db.execute("SELECT * FROM consign_payouts WHERE request_id=?",
                                  (rid,)).fetchone()
            if not row:
                return 404, {"error": f"会计查无结款申请 {rid}"}
            if row["status"] == "cancelled":
                # 取消已在指定终端生效：原授权永久不能再付款；迟到的付款回报无效。
                return 409, {"error": "该授权已取消，付款回报无效", "status": "cancelled"}
            if row["status"] == "paid":
                return 200, {"request_id": rid, "status": "paid",
                             "note": "重复付款回报，幂等忽略"}
            if row["terminal_id"] != p["terminal_id"] or row["amount"] != int(p["amount"]):
                return 409, {"error": "付款回报与批准绑定的终端/金额不符"}
            receipt = p.get("receipt_id")
            self.db.execute(
                "UPDATE consign_payouts SET status='paid',receipt_id=?,drawer_id=?,"
                "payment_day=?,paid_at=?,updated_at=? WHERE request_id=?",
                (receipt, p.get("drawer_id"), p.get("day"), p.get("paid_at", now_iso()),
                 now_iso(), rid))
            self._log_payout(rid, "paid", {
                "receipt_id": receipt, "drawer_id": p.get("drawer_id"),
                "day": p.get("day"), "amount": row["amount"],
                "terminal_id": p["terminal_id"], "paid_at": p.get("paid_at")})
            return 200, {"request_id": rid, "status": "paid", "receipt_id": receipt,
                         "payment_day": p.get("day"), "drawer_id": p.get("drawer_id")}

    def cancel_payout(self, p):
        """会计发起取消：尚未确认取消前继续占用余额；由指定终端生效。"""
        with self.lock:
            rid = p["request_id"]
            row = self.db.execute("SELECT * FROM consign_payouts WHERE request_id=?",
                                  (rid,)).fetchone()
            if not row:
                return 404, {"error": f"会计查无结款申请 {rid}"}
            if row["status"] in ("paid", "cancelled"):
                return 200, {**self._payout_view(row),
                             "note": "已有最终结果，取消不改变"}
            self.db.execute(
                "UPDATE consign_payouts SET status='cancel_pending',cancel_requested_at=?,"
                "updated_at=? WHERE request_id=? AND status IN ('approved','cancel_pending')",
                (now_iso(), now_iso(), rid))
            self._log_payout(rid, "cancel_requested", {"terminal_id": row["terminal_id"]})
            url = self._terminal_url(row["terminal_id"])
            if not url:
                return 200, {**self._payout_view(self.db.execute(
                    "SELECT * FROM consign_payouts WHERE request_id=?", (rid,)).fetchone()),
                    "cancel": "pending", "note": "未知付款终端地址，余额继续占用"}
            status, body = http_post(url, f"/consign/payouts/{rid}/cancel", {}, timeout=3)
            if status is None:
                return 200, {**self._payout_view(self.db.execute(
                    "SELECT * FROM consign_payouts WHERE request_id=?", (rid,)).fetchone()),
                    "cancel": "pending",
                    "note": "付款终端不可达，余额继续占用；稍后补发取消"}
            if status == 200 and body.get("status") == "cancelled":
                self.db.execute(
                    "UPDATE consign_payouts SET status='cancelled',cancelled_at=?,"
                    "updated_at=? WHERE request_id=?", (now_iso(), now_iso(), rid))
                self._log_payout(rid, "cancelled", body)
                return 200, {**self._payout_view(self.db.execute(
                    "SELECT * FROM consign_payouts WHERE request_id=?", (rid,)).fetchone()),
                    "cancel": "cancelled"}
            if status == 409 and body.get("status") == "paid":
                # 付款先完成：即使取消/回报迟到，也算已付。
                self.db.execute(
                    "UPDATE consign_payouts SET status='paid',receipt_id=?,drawer_id=?,"
                    "payment_day=?,paid_at=?,updated_at=? WHERE request_id=?",
                    (body.get("receipt_id"), body.get("drawer_id"), body.get("day"),
                     body.get("paid_at"), now_iso(), rid))
                self._log_payout(rid, "paid", {**body, "note": "付款先于取消完成"})
                return 200, {**self._payout_view(self.db.execute(
                    "SELECT * FROM consign_payouts WHERE request_id=?", (rid,)).fetchone()),
                    "cancel": "paid_first"}
            return 200, {**self._payout_view(self.db.execute(
                "SELECT * FROM consign_payouts WHERE request_id=?", (rid,)).fetchone()),
                "cancel": "pending", "detail": body}

    def cancel_result(self, p):
        """指定终端回报取消已在本地生效（断线补报）。"""
        with self.lock:
            rid = p["request_id"]
            row = self.db.execute("SELECT * FROM consign_payouts WHERE request_id=?",
                                  (rid,)).fetchone()
            if not row:
                return 404, {"error": f"会计查无结款申请 {rid}"}
            if row["status"] == "paid":
                return 409, {"error": "付款已完成，取消回报无效", "status": "paid"}
            if row["status"] == "cancelled":
                return 200, {"request_id": rid, "status": "cancelled",
                             "note": "重复取消回报，幂等"}
            self.db.execute(
                "UPDATE consign_payouts SET status='cancelled',cancelled_at=?,updated_at=? "
                "WHERE request_id=?", (p.get("cancelled_at", now_iso()), now_iso(), rid))
            self._log_payout(rid, "cancelled", p)
            return 200, {"request_id": rid, "status": "cancelled"}

    def _terminal_url(self, tid):
        row = self.db.execute("SELECT base_url FROM terminal_urls WHERE terminal_id=?",
                              (tid,)).fetchone()
        return row["base_url"] if row else None

    def register_terminal_url(self, p):
        with self.lock:
            self.db.execute(
                "INSERT INTO terminal_urls(terminal_id,base_url,updated_at) VALUES(?,?,?) "
                "ON CONFLICT(terminal_id) DO UPDATE SET base_url=excluded.base_url,"
                "updated_at=excluded.updated_at",
                (p["terminal_id"], p["base_url"], now_iso()))
            return 200, {"terminal_id": p["terminal_id"]}

    def payouts_query(self, consignor_id=None, request_id=None):
        with self.lock:
            if request_id:
                row = self.db.execute("SELECT * FROM consign_payouts WHERE request_id=?",
                                      (request_id,)).fetchone()
                if not row:
                    return 404, {"error": f"查无结款申请 {request_id}"}
                return 200, {**self._payout_view(row),
                             "query": self._consign_finance(row["consignor_id"])}
            rows = self.db.execute(
                "SELECT * FROM consign_payouts "
                + ("WHERE consignor_id=? " if consignor_id else "")
                + "ORDER BY created_at,request_id",
                ([consignor_id] if consignor_id else [])).fetchall()
            return 200, {"payouts": [self._payout_view(r) for r in rows],
                         "finance": self._consign_finance(consignor_id)}

    def lock_settlement(self, p):
        with self.lock:
            tid, day = p["terminal_id"], p["day"]
            have_r = {r["receipt_id"] for r in self.db.execute(
                "SELECT receipt_id FROM receipts WHERE terminal_id=? AND day=?", (tid, day))}
            have_f = {r["refund_id"] for r in self.db.execute(
                "SELECT refund_id FROM refunds WHERE terminal_id=? AND day=?", (tid, day))}
            missing_r = sorted(set(p["receipt_ids"]) - have_r)
            missing_f = sorted(set(p["refund_ids"]) - have_f)
            extra_r = sorted(have_r - set(p["receipt_ids"]))
            extra_f = sorted(have_f - set(p["refund_ids"]))
            if missing_r or missing_f or extra_r or extra_f:
                return 409, {"error": "终端报告的回执集合与会计已核对集合不一致，拒绝锁定",
                             "missing_receipts": missing_r, "missing_refunds": missing_f,
                             "extra_receipts": extra_r, "extra_refunds": extra_f}
            self.db.execute(
                "INSERT INTO settlements(terminal_id,day,locked,receipt_count,refund_count,"
                "locked_at) VALUES(?,?,1,?,?,?) "
                "ON CONFLICT(terminal_id,day) DO UPDATE SET locked=1,receipt_count=excluded.receipt_count,"
                "refund_count=excluded.refund_count,locked_at=excluded.locked_at",
                (tid, day, len(have_r), len(have_f), now_iso()))
            return 200, {"locked": True, "terminal_id": tid, "day": day,
                        "receipt_count": len(have_r), "refund_count": len(have_f)}

    def settlement(self, tid, day):
        with self.lock:
            sales = self.db.execute(
                "SELECT COUNT(*) n, COALESCE(SUM(net_received),0) s, "
                "COALESCE(SUM(is_late),0) late_n FROM receipts WHERE terminal_id=? AND day=?",
                (tid, day)).fetchone()
            refunds = self.db.execute(
                "SELECT COUNT(*) n, COALESCE(SUM(amount),0) s, "
                "COALESCE(SUM(is_late),0) late_n FROM refunds WHERE terminal_id=? AND day=?",
                (tid, day)).fetchone()
            cap_row = self.db.execute("SELECT cap FROM daily_caps WHERE terminal_id=? AND day=?",
                                      (tid, day)).fetchone()
            cap = cap_row["cap"] if cap_row else 0
            in_transit = [dict(r) for r in self.db.execute(
                "SELECT drawer_id,terminal_id,source_terminal,handoff_id,counts_json "
                "FROM drawers WHERE status='in_transit' AND "
                "(terminal_id=? OR source_terminal=? OR handoff_id IN "
                "(SELECT handoff_id FROM handoffs WHERE source_terminal=? OR target_terminal=?))",
                (tid, tid, tid, tid)).fetchall()]
            for d in in_transit:
                d["counts"] = json.loads(d.pop("counts_json"))
            active = [dict(r) for r in self.db.execute(
                "SELECT drawer_id,counts_json FROM drawers WHERE status='active' AND terminal_id=?",
                (tid,)).fetchall()]
            for d in active:
                d["counts"] = json.loads(d.pop("counts_json"))
                d["value"] = sum(int(k) * v for k, v in d["counts"].items())
            lock_row = self.db.execute(
                "SELECT * FROM settlements WHERE terminal_id=? AND day=?", (tid, day)).fetchone()
            confirmed_refunds = refunds["s"]
            return {
                "terminal_id": tid, "day": day,
                "locked": bool(lock_row and lock_row["locked"]),
                "locked_at": lock_row["locked_at"] if lock_row else None,
                "locked_receipt_count": lock_row["receipt_count"] if lock_row else None,
                "locked_refund_count": lock_row["refund_count"] if lock_row else None,
                "confirmed": {
                    "receipt_count": sales["n"], "net_sales": sales["s"],
                    "refund_count": refunds["n"], "refund_total": confirmed_refunds,
                    "net_cash_sales": sales["s"] - confirmed_refunds,
                },
                "late_reports": {"receipts": sales["late_n"], "refunds": refunds["late_n"]},
                "unreported_offline_refunds": {
                    "lower_bound": 0,
                    "upper_bound": max(0, cap - confirmed_refunds),
                    "issued_cap": cap,
                    "note": "上界=已发退款上限-已确认退款；下界为 0（未报部分可能为零）",
                },
                "active_drawers": active,
                "in_transit_drawers": in_transit,
            }

    def overview(self):
        with self.lock:
            terms = [r["terminal_id"] for r in
                     self.db.execute("SELECT terminal_id FROM terminals ORDER BY terminal_id")]
            drawers = [dict(r) for r in self.db.execute(
                "SELECT drawer_id,terminal_id,status,source_terminal,handoff_id,counts_json "
                "FROM drawers ORDER BY drawer_id")]
            for d in drawers:
                d["counts"] = json.loads(d.pop("counts_json"))
                d["value"] = sum(int(k) * v for k, v in d["counts"].items())
            handoffs = [dict(r) for r in self.db.execute(
                "SELECT handoff_id,drawer_id,source_terminal,target_terminal,qty_total,status,"
                "created_at,confirmed_at FROM handoffs ORDER BY created_at")]
            locks = [dict(r) for r in self.db.execute(
                "SELECT terminal_id,day,locked,receipt_count,refund_count FROM settlements")]
            return {"terminals": terms, "drawers": drawers, "handoffs": handoffs,
                    "settlements": locks,
                    "consignment": self._consign_finance(),
                    "consignment_stalls": self._stall_status()}


class Handler(BaseHTTPRequestHandler):
    server_version = "MarketAccounting/1.0"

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
        a: Accounting = self.server.acct
        try:
            if self.path == "/health":
                self._send(200, {"ok": True})
            elif self.path == "/state":
                with a.lock:
                    self._send(200, a.overview())
            elif self.path.startswith("/settlements?"):
                from urllib.parse import parse_qs, urlparse
                q = parse_qs(urlparse(self.path).query)
                with a.lock:
                    self._send(200, a.settlement(q["terminal_id"][0], q["day"][0]))
            elif self.path.startswith("/consignments"):
                from urllib.parse import parse_qs, urlparse
                q = parse_qs(urlparse(self.path).query)
                cid = q.get("consignor_id", [None])[0]
                with a.lock:
                    st, body = a.consignment_query(cid)
                self._send(st, body)
            elif self.path.startswith("/payouts"):
                from urllib.parse import parse_qs, urlparse
                q = parse_qs(urlparse(self.path).query)
                with a.lock:
                    st, body = a.payouts_query(q.get("consignor_id", [None])[0],
                                               q.get("request_id", [None])[0])
                self._send(st, body)
            else:
                self._send(404, {"error": "unknown path"})
        except Exception as e:  # noqa: BLE001
            self._send(500, {"error": str(e)})

    def do_POST(self):
        a: Accounting = self.server.acct
        p = self._body()
        routes = {
            "/terminals/register": a.register_terminal,
            "/drawers/register": a.register_drawer,
            "/caps/issue": a.issue_cap,
            "/caps/query": a.query_cap,
            "/reports/receipts": a.report_receipt,
            "/reports/refunds": a.report_refund,
            "/handoffs/declare": a.declare_handoff,
            "/handoffs/confirm": a.confirm_handoff,
            "/settlements/lock": a.lock_settlement,
            "/stalls/register": a.register_stall,
            "/terminals/url": a.register_terminal_url,
            "/reports/consign_sales": a.report_consign_sale,
            "/consign/stalls/sync": lambda _p: a.sync_stalls(),
            "/consign/payouts": a.request_payout,
            "/consign/payouts/report": a.payout_report,
            "/consign/payouts/cancel": a.cancel_payout,
            "/consign/payouts/cancel_result": a.cancel_result,
        }
        fn = routes.get(self.path)
        if not fn:
            self._send(404, {"error": "unknown path"})
            return
        try:
            with a.lock:
                st, body = fn(p)
            self._send(st, body)
        except Exception as e:  # noqa: BLE001
            self._send(500, {"error": str(e)})


def _payout_retry_loop(acct: "Accounting"):
    """会计重启后自动补发未生效的取消，并向摊位拉取尚未报到的寄售出货事件。"""
    while True:
        time.sleep(2.0)
        try:
            with acct.lock:
                for row in acct.db.execute(
                        "SELECT request_id,terminal_id FROM consign_payouts "
                        "WHERE status='cancel_pending'").fetchall():
                    url = acct._terminal_url(row["terminal_id"])
                    if not url:
                        continue
                    st, body = http_post(url, f"/consign/payouts/{row['request_id']}/cancel",
                                         {}, timeout=2)
                    if st == 200 and body.get("status") == "cancelled":
                        acct.db.execute(
                            "UPDATE consign_payouts SET status='cancelled',cancelled_at=?,"
                            "updated_at=? WHERE request_id=?",
                            (now_iso(), now_iso(), row["request_id"]))
                        acct._log_payout(row["request_id"], "cancelled", body)
                    elif st == 409 and body.get("status") == "paid":
                        acct.db.execute(
                            "UPDATE consign_payouts SET status='paid',receipt_id=?,"
                            "drawer_id=?,payment_day=?,paid_at=?,updated_at=? "
                            "WHERE request_id=?",
                            (body.get("receipt_id"), body.get("drawer_id"),
                             body.get("day"), body.get("paid_at"), now_iso(),
                             row["request_id"]))
                        acct._log_payout(row["request_id"], "paid",
                                         {**body, "note": "付款先于取消完成"})
                acct.sync_stalls()
        except Exception:  # noqa: BLE001
            pass


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--db", required=True)
    args = ap.parse_args()
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    srv.acct = Accounting(args.db)
    threading.Thread(target=_payout_retry_loop, args=(srv.acct,), daemon=True).start()
    print(f"accounting on http://127.0.0.1:{args.port} db={args.db}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
