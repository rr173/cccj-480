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
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import now_iso, open_db, verify_token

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
                    "settlements": locks}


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


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, required=True)
    ap.add_argument("--db", required=True)
    args = ap.parse_args()
    srv = ThreadingHTTPServer(("127.0.0.1", args.port), Handler)
    srv.acct = Accounting(args.db)
    print(f"accounting on http://127.0.0.1:{args.port} db={args.db}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
