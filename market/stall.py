"""市集摊位（独立进程 + 独立 SQLite）。

职责：
  * 配置本摊商品、整数元单价与实物库存；预订单与现场出货共用同一份库存；
  * 接收合单柜台的预留：预留商品从可售量中冻结，缺货时整单拒绝、不留半截；
  * 凭柜台 HMAC 提货凭据一次交齐该单在本摊的商品，重试/重启绝不重复出货；
  * 柜台或会计断网时仍可现场出货（凭有效凭据），回报先入本地 outbox，恢复后补报；
  * 停领与提货按实际先发生者赢：已预留 -> 提货(Collected) 或 停领(Stopped)，
    停领确认后释放库存；迟到的提货回报仍算已领；
  * 现场散客出货同样不得动用已为订单留出的库存。
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import http_post, now_iso, open_db, verify_token

DDL = """
CREATE TABLE IF NOT EXISTS meta(
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS products(
  product_id TEXT PRIMARY KEY,
  name TEXT NOT NULL,
  price INTEGER NOT NULL,           -- 下单时单价被快照进预留行，改价不影响老订单
  stock INTEGER NOT NULL            -- 实物库存（含已预留尚未提走的部分）
);
CREATE TABLE IF NOT EXISTS reserve_lines(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  order_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL,
  unit_price INTEGER NOT NULL,
  status TEXT NOT NULL,             -- reserved / collected / stopped / released
  updated_at TEXT NOT NULL,
  UNIQUE(order_id, product_id)
);
CREATE TABLE IF NOT EXISTS collect_events(
  event_id TEXT PRIMARY KEY,
  order_id TEXT NOT NULL,
  detail_json TEXT NOT NULL,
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
"""

# 预留行的终态/活跃态。
ACTIVE_HOLD = "reserved"


class Stall:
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

    def enqueue(self, event_type, payload):
        held = 1 if self.meta_get("hold_new") == "1" else 0
        self.db.execute(
            "INSERT INTO outbox(event_type,payload_json,held,created_at) VALUES(?,?,?,?)",
            (event_type, json.dumps(payload, ensure_ascii=False), held, now_iso()))

    def reserved_qty(self, product_id):
        row = self.db.execute(
            "SELECT COALESCE(SUM(qty),0) q FROM reserve_lines "
            "WHERE product_id=? AND status='reserved'", (product_id,)).fetchone()
        return row["q"]

    # ---------- 初始化 / 商品配置 ----------
    def admin_init(self, p):
        with self.lock:
            existing = self.meta_get("stall_id")
            if existing and existing != p["stall_id"]:
                return 409, {"error": f"本库已属于摊位 {existing}，不能改号"}
            if not existing:
                self.meta_set("stall_id", p["stall_id"])
                self.meta_set("counter_url", p.get("counter_url", ""))
            elif p.get("counter_url"):
                self.meta_set("counter_url", p["counter_url"])
            return 200, self.state_payload()

    def configure_products(self, p):
        with self.lock:
            if not self.meta_get("stall_id"):
                return 409, {"error": "请先 /admin/init 初始化摊位"}
            out = []
            for item in p["products"]:
                pid = item["product_id"]
                price, stock = int(item["price"]), int(item["stock"])
                if price < 0 or stock < 0:
                    return 400, {"error": "单价与库存必须为非负整数"}
                row = self.db.execute(
                    "SELECT * FROM products WHERE product_id=?", (pid,)).fetchone()
                if row:
                    if price != row["price"] and self.reserved_qty(pid) > 0:
                        return 409, {"error": f"商品 {pid} 尚有在途预留，不能改单价"}
                    self.db.execute(
                        "UPDATE products SET name=?, price=?, stock=? WHERE product_id=?",
                        (item["name"], price, stock, pid))
                else:
                    self.db.execute(
                        "INSERT INTO products(product_id,name,price,stock) VALUES(?,?,?,?)",
                        (pid, item["name"], price, stock))
                out.append(pid)
            return 200, {"configured": out, "products": self.products_payload()}

    def products_payload(self):
        out = []
        for r in self.db.execute("SELECT * FROM products ORDER BY product_id").fetchall():
            reserved = self.reserved_qty(r["product_id"])
            d = dict(r)
            d["reserved"] = reserved
            d["available"] = r["stock"] - reserved
            out.append(d)
        return out

    # ---------- 预留（柜台下单时调用，按订单号幂等） ----------
    def reserve(self, p):
        with self.lock:
            order_id = p["order_id"]
            want = {}
            for ln in p["lines"]:
                pid, qty, price = ln["product_id"], int(ln["qty"]), int(ln["unit_price"])
                if qty <= 0:
                    return 400, {"error": "数量必须为正整数"}
                if pid in want:
                    return 400, {"error": f"商品 {pid} 在同一订单中重复出现，请合并数量"}
                want[pid] = (qty, price)
            existing = self.db.execute(
                "SELECT product_id,qty,unit_price,status FROM reserve_lines WHERE order_id=?",
                (order_id,)).fetchall()
            if existing:
                cur = {r["product_id"]: (r["qty"], r["unit_price"], r["status"])
                       for r in existing}
                # 同号同内容重试：幂等返回当前状态；同号改内容一律拒绝。
                if set(cur) != set(want) or any(
                        cur[pid][0] != want[pid][0] or cur[pid][1] != want[pid][1]
                        for pid in want):
                    return 409, {"error": "订单号已存在但商品/数量/单价内容不一致，拒绝改单",
                                 "order_id": order_id}
                statuses = {r["status"] for r in existing}
                if statuses == {"collected"}:
                    return 200, {"order_id": order_id, "status": "collected",
                                 "note": "该单已在本摊提货，幂等返回"}
                if "stopped" in statuses:
                    return 409, {"error": "该订单在本摊已停领，不能重新预留",
                                 "order_id": order_id}
                if statuses <= {"released"}:
                    # 先前失败订单的预留已释放：同号重试允许重新冻结。
                    self.db.execute(
                        "DELETE FROM reserve_lines WHERE order_id=? AND status='released'",
                        (order_id,))
                else:
                    return 200, {"order_id": order_id, "status": "reserved",
                                 "note": "预留已存在，幂等返回"}
            # 全新预留：先整单校验，全部满足才一次性写入，绝不留半截。
            for pid, (qty, price) in want.items():
                prod = self.db.execute(
                    "SELECT * FROM products WHERE product_id=?", (pid,)).fetchone()
                if not prod:
                    return 404, {"error": f"本摊无商品 {pid}", "order_id": order_id}
                if prod["price"] != price:
                    return 409, {"error": f"商品 {pid} 单价已变化，需按当前单价重新下单",
                                 "order_id": order_id}
                if prod["stock"] - self.reserved_qty(pid) < qty:
                    return 409, {"error": f"商品 {pid} 可售库存不足",
                                 "order_id": order_id, "product_id": pid,
                                 "available": prod["stock"] - self.reserved_qty(pid),
                                 "requested": qty}
            ts = now_iso()
            for pid, (qty, price) in want.items():
                self.db.execute(
                    "INSERT INTO reserve_lines(order_id,product_id,qty,unit_price,status,"
                    "updated_at) VALUES(?,?,?,?, 'reserved', ?)",
                    (order_id, pid, qty, price, ts))
            return 200, {"order_id": order_id, "status": "reserved", "lines": p["lines"]}

    def release(self, order_id):
        """失败订单释放预留：只影响仍处于 reserved 的行，提货/停领过的行不动。"""
        with self.lock:
            rows = self.db.execute(
                "SELECT product_id,qty FROM reserve_lines WHERE order_id=? AND status='reserved'",
                (order_id,)).fetchall()
            ts = now_iso()
            for r in rows:
                self.db.execute(
                    "UPDATE reserve_lines SET status='released',updated_at=? "
                    "WHERE order_id=? AND product_id=? AND status='reserved'",
                    (ts, order_id, r["product_id"]))
            return 200, {"order_id": order_id, "released": len(rows)}

    # ---------- 凭据提货（断网可用，HMAC 本地验签，一次交齐） ----------
    def collect(self, p):
        with self.lock:
            order_id = p["order_id"]
            rows = self.db.execute(
                "SELECT * FROM reserve_lines WHERE order_id=?", (order_id,)).fetchall()
            if not rows:
                return 404, {"error": "本摊查无该订单预留", "order_id": order_id}
            statuses = {r["status"] for r in rows}
            if statuses == {"collected"}:
                ev = self.db.execute(
                    "SELECT detail_json FROM collect_events WHERE order_id=?",
                    (order_id,)).fetchone()
                return 200, {"order_id": order_id, "status": "collected",
                             "note": "重复提货请求，幂等返回，未重复出货",
                             "detail": json.loads(ev["detail_json"]) if ev else None}
            if "stopped" in statuses:
                return 409, {"error": "该订单在本摊已（部分）停领，预留不再保留，不能提货",
                             "order_id": order_id}
            if statuses != {"reserved"}:
                return 409, {"error": "预留状态异常，不能提货",
                             "order_id": order_id, "statuses": sorted(statuses)}
            # 提货凭据由柜台按与预留完全一致的明细签发；此处本地 HMAC 验签，
            # 柜台离线也能据凭据出货。
            lines_in = p.get("lines")
            if not isinstance(lines_in, list) or not lines_in:
                return 400, {"error": "凭据缺少商品明细 lines", "order_id": order_id}
            canon = sorted([ln["product_id"], int(ln["qty"]), int(ln["unit_price"])]
                           for ln in lines_in)
            fields = {"order_id": order_id, "stall_id": self.meta_get("stall_id"),
                      "counter_id": p.get("counter_id"),
                      "lines": canon, "amount": int(p["amount"])}
            if not verify_token(fields, p["token"]):
                return 403, {"error": "提货凭据签名核验失败，拒收", "order_id": order_id}
            # 凭据明细必须与本摊预留完全一致。
            have = {r["product_id"]: (r["qty"], r["unit_price"]) for r in rows}
            want = {ln[0]: (ln[1], ln[2]) for ln in canon}
            if have != want:
                return 409, {"error": "凭据商品明细与本摊预留不符，拒收",
                             "order_id": order_id}
            expect_amount = sum(r["qty"] * r["unit_price"] for r in rows)
            if fields["amount"] != expect_amount:
                return 409, {"error": "凭据金额与本摊预留合计不符", "order_id": order_id}
            # 原子地一次交齐：扣实物库存、预留行置 collected、登记提货事件。
            ts = now_iso()
            self.db.execute("BEGIN IMMEDIATE")
            try:
                for r in rows:
                    cur = self.db.execute(
                        "SELECT stock FROM products WHERE product_id=?",
                        (r["product_id"],)).fetchone()["stock"]
                    if cur < r["qty"]:
                        raise RuntimeError(f"实物库存不足：{r['product_id']}")
                    self.db.execute(
                        "UPDATE products SET stock=stock-? WHERE product_id=?",
                        (r["qty"], r["product_id"]))
                    self.db.execute(
                        "UPDATE reserve_lines SET status='collected',updated_at=? "
                        "WHERE order_id=? AND product_id=?",
                        (ts, order_id, r["product_id"]))
                event_id = f"CL-{self.meta_get('stall_id')}-{order_id}"
                detail = {"lines": [[r["product_id"], r["qty"]] for r in rows],
                          "amount": expect_amount}
                self.db.execute(
                    "INSERT INTO collect_events(event_id,order_id,detail_json,created_at)"
                    " VALUES(?,?,?,?)",
                    (event_id, order_id, json.dumps(detail, ensure_ascii=False), ts))
                self.db.execute("COMMIT")
            except Exception:
                self.db.execute("ROLLBACK")
                raise
            # 回报柜台；柜台不可达则留 outbox，恢复后补报，迟到仍算已领。
            self.enqueue("collection_report", {
                "event_id": event_id, "order_id": order_id,
                "stall_id": self.meta_get("stall_id"),
                "lines": detail["lines"], "amount": expect_amount, "created_at": ts})
            self.flush_outbox()
            return 200, {"order_id": order_id, "status": "collected",
                        "collected": detail, "event_id": event_id}

    # ---------- 停领（与提货先发生者赢，幂等） ----------
    def stop_order(self, order_id):
        with self.lock:
            rows = self.db.execute(
                "SELECT * FROM reserve_lines WHERE order_id=?", (order_id,)).fetchall()
            if not rows:
                return 404, {"error": "本摊查无该订单预留", "order_id": order_id}
            ts = now_iso()
            stopped, collected = [], []
            for r in rows:
                if r["status"] == "reserved":
                    self.db.execute(
                        "UPDATE reserve_lines SET status='stopped',updated_at=? "
                        "WHERE id=? AND status='reserved'", (ts, r["id"]))
                    stopped.append({"product_id": r["product_id"], "qty": r["qty"],
                                    "unit_price": r["unit_price"],
                                    "amount": r["qty"] * r["unit_price"]})
                elif r["status"] == "collected":
                    collected.append({"product_id": r["product_id"], "qty": r["qty"],
                                      "unit_price": r["unit_price"],
                                      "amount": r["qty"] * r["unit_price"]})
                # stopped / released 幂等保持
            refundable = sum(x["amount"] for x in stopped)
            return 200, {"order_id": order_id, "stall_id": self.meta_get("stall_id"),
                        "stopped": stopped, "collected": collected,
                        "refundable_amount": refundable}

    def order_detail(self, order_id):
        with self.lock:
            rows = self.db.execute(
                "SELECT * FROM reserve_lines WHERE order_id=? ORDER BY product_id",
                (order_id,)).fetchall()
            if not rows:
                return 404, {"error": "本摊查无该订单", "order_id": order_id}
            lines = [dict(r) for r in rows]
            refundable = sum(r["qty"] * r["unit_price"] for r in rows
                             if r["status"] == "stopped")
            collected = sum(r["qty"] * r["unit_price"] for r in rows
                            if r["status"] == "collected")
            return 200, {"order_id": order_id, "stall_id": self.meta_get("stall_id"),
                        "lines": lines, "refundable_amount": refundable,
                        "collected_amount": collected}

    # ---------- 现场散客出货（断网可用，不得侵占预留） ----------
    def walkin_sale(self, p):
        with self.lock:
            pid, qty = p["product_id"], int(p["qty"])
            if qty <= 0:
                return 400, {"error": "数量必须为正整数"}
            prod = self.db.execute(
                "SELECT * FROM products WHERE product_id=?", (pid,)).fetchone()
            if not prod:
                return 404, {"error": f"无商品 {pid}"}
            available = prod["stock"] - self.reserved_qty(pid)
            if available < qty:
                return 409, {"error": "可售库存不足（已预留商品不能另发）",
                             "product_id": pid, "available": available,
                             "reserved": self.reserved_qty(pid), "requested": qty}
            self.db.execute("UPDATE products SET stock=stock-? WHERE product_id=?",
                            (qty, pid))
            return 200, {"product_id": pid, "qty": qty,
                        "remaining_available": available - qty}

    # ---------- outbox：向柜台补报提货 ----------
    def flush_outbox(self):
        url = self.meta_get("counter_url")
        if not url:
            return False
        ok_all = True
        for row in self.db.execute(
                "SELECT * FROM outbox WHERE status='pending' AND held=0 ORDER BY id").fetchall():
            payload = json.loads(row["payload_json"])
            status, _body = http_post(url, "/reports/collections", payload, timeout=3)
            self.db.execute("UPDATE outbox SET attempts=attempts+1 WHERE id=?", (row["id"],))
            if status is not None and status < 500:
                self.db.execute("UPDATE outbox SET status='sent' WHERE id=?", (row["id"],))
            else:
                ok_all = False
        return ok_all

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
    def state_payload(self):
        pending = self.db.execute(
            "SELECT COUNT(*) c FROM outbox WHERE status='pending'").fetchone()["c"]
        return {"stall_id": self.meta_get("stall_id"),
                "counter_url": self.meta_get("counter_url"),
                "products": self.products_payload(), "outbox_pending": pending}

    def orders_list(self):
        rows = self.db.execute(
            "SELECT order_id, GROUP_CONCAT(DISTINCT status) statuses FROM reserve_lines "
            "GROUP BY order_id ORDER BY order_id").fetchall()
        return 200, [dict(r) for r in rows]


class Handler(BaseHTTPRequestHandler):
    server_version = "MarketStall/1.0"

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
        s: Stall = self.server.stall
        try:
            if self.path == "/health":
                self._send(200, {"ok": True, "stall": s.meta_get("stall_id")})
            elif self.path == "/state":
                with s.lock:
                    self._send(200, s.state_payload())
            elif self.path == "/products":
                with s.lock:
                    self._send(200, s.products_payload())
            elif self.path == "/orders":
                with s.lock:
                    st, body = s.orders_list()
                self._send(st, body)
            elif self.path.startswith("/orders/"):
                oid = self.path.rsplit("/", 1)[1]
                with s.lock:
                    st, body = s.order_detail(oid)
                self._send(st, body)
            else:
                self._send(404, {"error": "unknown path"})
        except Exception as e:  # noqa: BLE001
            self._send(500, {"error": str(e)})

    def do_POST(self):
        s: Stall = self.server.stall
        p = self._body()
        path = self.path
        try:
            with s.lock:
                if path == "/admin/init":
                    st, body = s.admin_init(p)
                elif path == "/admin/products":
                    st, body = s.configure_products(p)
                elif path == "/admin/hold":
                    st, body = s.admin_hold(p)
                elif path == "/reservations":
                    st, body = s.reserve(p)
                elif path.startswith("/reservations/") and path.endswith("/release"):
                    oid = path.split("/")[2]
                    st, body = s.release(oid)
                elif path == "/collect":
                    st, body = s.collect(p)
                elif path.startswith("/orders/") and path.endswith("/stop"):
                    oid = path.split("/")[2]
                    st, body = s.stop_order(oid)
                elif path == "/walkin/sales":
                    st, body = s.walkin_sale(p)
                elif path == "/sync/flush":
                    st, body = s.sync_flush(p)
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
    srv.stall = Stall(args.db)
    print(f"stall on http://127.0.0.1:{args.port} db={args.db}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
