"""市集摊位（独立进程 + 独立 SQLite）。

职责：
  * 配置本摊商品、整数元单价与实物库存；预订单与现场出货共用同一份库存；
  * 接收合单柜台的预留：预留商品从可售量中冻结，缺货时整单拒绝、不留半截；
  * 凭柜台 HMAC 提货凭据一次交齐该单在本摊的商品，重试/重启绝不重复出货；
  * 柜台或会计断网时仍可现场出货（凭有效凭据），回报先入本地 outbox，恢复后补报；
  * 停领与提货按实际先发生者赢：已预留 -> 提货(Collected) 或 停领(Stopped)，
    停领确认后释放库存；迟到的提货回报仍算已领；
  * 现场散客出货同样不得动用已为订单留出的库存；
  * 寄售批次台账：同一商品可分多批登记寄售人、入库数量与每件结款单价；寄售货与
    摊位自有货同进一份实物库存，实际出货（现场或合单提货）按入库先后（同序按
    批次号）逐批消耗；仅实际出货才产生寄售应收，预留与停领都不产生货款；
  * 寄售物品交换：撮合服务按报名号在本摊留住批次中的一件实物（exchange hold）。
    已留件数不参与散客出货、合单预留与提货，也不能经原领回入口取出；普通出货
    仍按入库顺序消耗各批次中可用于普通销售的部分。成交后凭撮合服务的 HMAC
    领取凭据在本摊本地验签交付（撮合服务断网也可领取），每件只发给指定居民
    一次；交换交付不计寄售应付、不收货款。留住/成交待领/已交付/已释放均可查。
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import http_post, now_iso, open_db, sign_token, verify_token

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
-- 寄售/自有实物批次。自有批次 consignor_id='STALL'、settle_unit=0，不产生货款。
-- 不变量：sum(qty_in - qty_sold - qty_reclaimed - qty_exchanged) == products.stock。
-- qty_exchanged 记录经交换交付离摊的件数（不收货款、不产生寄售应付）。
CREATE TABLE IF NOT EXISTS batches(
  batch_id TEXT PRIMARY KEY,
  product_id TEXT NOT NULL,
  consignor_id TEXT NOT NULL,       -- 寄售人；摊位自有货固定为 STALL
  qty_in INTEGER NOT NULL,
  qty_sold INTEGER NOT NULL DEFAULT 0,
  qty_reclaimed INTEGER NOT NULL DEFAULT 0,
  qty_exchanged INTEGER NOT NULL DEFAULT 0,
  settle_unit INTEGER NOT NULL DEFAULT 0,
  seq INTEGER NOT NULL,             -- 入库先后；同序再按 batch_id
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS batch_consumptions(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  batch_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL,
  source_kind TEXT NOT NULL,        -- walkin / collect
  order_id TEXT,
  event_id TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sale_events(
  event_id TEXT PRIMARY KEY,
  kind TEXT NOT NULL,               -- walkin / collect
  order_id TEXT,
  detail_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS reclaim_events(
  request_id TEXT PRIMARY KEY,
  event_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  consignor_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  qty INTEGER NOT NULL,
  created_at TEXT NOT NULL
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
-- 交换报名留件：每个报名号（hold_id）锁定批次中的一件实物。
-- status: held(仍在保管) / won(已成交待领) / delivered(已交付) / released(已释放)。
CREATE TABLE IF NOT EXISTS exchange_holds(
  hold_id TEXT PRIMARY KEY,         -- = 撮合服务的报名号
  round_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  resident_id TEXT NOT NULL,        -- 交出方（须为该批次寄售人）
  recipient_id TEXT,                -- 成交后固定的领取人
  group_id TEXT,
  status TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS exchange_deliveries(
  event_id TEXT PRIMARY KEY,
  hold_id TEXT NOT NULL,
  recipient_id TEXT NOT NULL,
  detail_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);
"""

# 预留行的终态/活跃态。
ACTIVE_HOLD = "reserved"


class Stall:
    def __init__(self, db_path: str):
        self.db = open_db(db_path)
        self.db.executescript(DDL)
        self._migrate()
        self.lock = threading.RLock()

    def _migrate(self):
        """兼容老库：batches 缺 qty_exchanged 列时补上。"""
        cols = [r["name"] for r in self.db.execute("PRAGMA table_info(batches)")]
        if "qty_exchanged" not in cols:
            self.db.execute(
                "ALTER TABLE batches ADD COLUMN qty_exchanged "
                "INTEGER NOT NULL DEFAULT 0")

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

    # ---------- 寄售批次台账 ----------
    def _insert_batch(self, product_id, consignor_id, qty, settle_unit):
        """登记一个实物批次并同步商品库存；批次序号单调递增。"""
        seq = self.next_seq("batch")
        bid = f"B{self.meta_get('stall_id') or 'X'}-{seq:04d}"
        self.db.execute(
            "INSERT INTO batches(batch_id,product_id,consignor_id,qty_in,qty_sold,"
            "qty_reclaimed,settle_unit,seq,created_at) VALUES(?,?,?,?,0,0,?,?,?)",
            (bid, product_id, consignor_id, qty, settle_unit, seq, now_iso()))
        if consignor_id != "STALL":
            self.db.execute(
                "UPDATE products SET stock=stock+? WHERE product_id=?", (qty, product_id))
        return bid

    def next_seq(self, name) -> int:
        self.db.execute(
            "INSERT INTO meta(key,value) VALUES(?,1) "
            "ON CONFLICT(key) DO UPDATE SET value=value+1", (f"seq_{name}",))
        row = self.db.execute("SELECT value FROM meta WHERE key=?",
                              (f"seq_{name}",)).fetchone()
        return int(row["value"])

    def batch_remaining(self, batch_id):
        """批次中仍在摊位的实物件数（含已留作交换尚未交付的）。"""
        row = self.db.execute(
            "SELECT qty_in, qty_sold, qty_reclaimed, qty_exchanged "
            "FROM batches WHERE batch_id=?", (batch_id,)).fetchone()
        if not row:
            return 0
        return (row["qty_in"] - row["qty_sold"] - row["qty_reclaimed"]
                - row["qty_exchanged"])

    def exchange_held_batch(self, batch_id):
        """该批次已留作交换、尚未交付或释放的件数。"""
        return self.db.execute(
            "SELECT COUNT(*) c FROM exchange_holds WHERE batch_id=? "
            "AND status IN ('held','won')", (batch_id,)).fetchone()["c"]

    def exchange_held_product(self, product_id):
        """该商品已留作交换、尚未交付或释放的件数。"""
        return self.db.execute(
            "SELECT COUNT(*) c FROM exchange_holds WHERE product_id=? "
            "AND status IN ('held','won')", (product_id,)).fetchone()["c"]

    def batch_reclaimable(self, batch_id):
        """批次中可经原领回入口取出的件数：未交货部分减去已留作交换的件数。"""
        return self.batch_remaining(batch_id) - self.exchange_held_batch(batch_id)

    def _batch_total(self, product_id):
        row = self.db.execute(
            "SELECT COALESCE(SUM(qty_in-qty_sold-qty_reclaimed-qty_exchanged),0) s "
            "FROM batches WHERE product_id=?", (product_id,)).fetchone()
        return row["s"]

    def _ensure_batches(self, product_id):
        """兼容老库：实物多于批次台账时补登一个摊位自有批次。"""
        stock = self.db.execute("SELECT stock FROM products WHERE product_id=?",
                                (product_id,)).fetchone()["stock"]
        total = self._batch_total(product_id)
        if total < stock:
            self._insert_batch(product_id, "STALL", stock - total, 0)
        return stock

    def _adjust_own_stock(self, product_id, new_stock):
        """无寄售批次时由旧配置入口调整自有实物：补齐或核减自有批次台账。"""
        total = self._batch_total(product_id)
        delta = new_stock - total
        if delta > 0:
            self._insert_batch(product_id, "STALL", delta, 0)
        elif delta < 0:
            left = -delta
            for b in self.db.execute(
                    "SELECT * FROM batches WHERE product_id=? AND consignor_id='STALL' "
                    "ORDER BY seq DESC,batch_id DESC", (product_id,)).fetchall():
                if left <= 0:
                    break
                take = min(left, self.batch_remaining(b["batch_id"]))
                if take <= 0:
                    continue
                self.db.execute(
                    "UPDATE batches SET qty_reclaimed=qty_reclaimed+? WHERE batch_id=?",
                    (take, b["batch_id"]))
                left -= take

    def _consume_batches(self, product_id, qty, source_kind, order_id, event_id, ts):
        """按入库先后（同序按批次号）消耗实物批次中可用于普通销售的部分，
        已留作交换的件数跳过不消耗，返回本次消耗明细。"""
        rows = self.db.execute(
            "SELECT * FROM batches WHERE product_id=? "
            "ORDER BY seq,batch_id", (product_id,)).fetchall()
        left = qty
        parts = []
        for b in rows:
            if left <= 0:
                break
            remain = (b["qty_in"] - b["qty_sold"] - b["qty_reclaimed"]
                      - b["qty_exchanged"] - self.exchange_held_batch(b["batch_id"]))
            if remain <= 0:
                continue
            take = min(remain, left)
            self.db.execute(
                "UPDATE batches SET qty_sold=qty_sold+? WHERE batch_id=?", (take, b["batch_id"]))
            self.db.execute(
                "INSERT INTO batch_consumptions(batch_id,product_id,qty,source_kind,"
                "order_id,event_id,created_at) VALUES(?,?,?,?,?,?,?)",
                (b["batch_id"], product_id, take, source_kind, order_id, event_id, ts))
            parts.append({"batch_id": b["batch_id"], "consignor_id": b["consignor_id"],
                          "qty": take, "settle_unit": b["settle_unit"],
                          "payable": take * b["settle_unit"]
                          if b["consignor_id"] != "STALL" else 0})
            left -= take
        if left > 0:
            raise RuntimeError(f"批次实物不足：{product_id} 缺 {left}")
        return parts

    def consign(self, p):
        with self.lock:
            pid = p["product_id"]
            consignor = p["consignor_id"]
            qty, unit = int(p["qty"]), int(p["settle_unit"])
            if qty <= 0 or unit < 0:
                return 400, {"error": "入库数量须为正、结款单价须为非负整数"}
            if consignor == "STALL":
                return 400, {"error": "STALL 为摊位自有货保留标识，请使用真实寄售人编号"}
            probe = self.products_payload()
            existing = [x for x in probe if x["product_id"] == pid]
            price = p.get("price")
            if not existing:
                if price is None:
                    return 404, {"error": f"本摊无商品 {pid}，请先配置或随登记给出零售价"}
                self.db.execute(
                    "INSERT INTO products(product_id,name,price,stock) VALUES(?,?,?,0)",
                    (pid, p.get("name", pid), int(price)))
            elif price is not None and int(price) != existing[0]["price"]:
                if self.reserved_qty(pid) > 0:
                    return 409, {"error": f"商品 {pid} 尚有在途预留，不能改零售价"}
                self.db.execute("UPDATE products SET price=? WHERE product_id=?",
                                (int(price), pid))
            bid = self._insert_batch(pid, consignor, qty, unit)
            return 200, {"batch_id": bid, "product_id": pid, "consignor_id": consignor,
                         "qty_in": qty, "settle_unit": unit}

    def reclaim(self, p):
        """寄售人领回指定批次尚未交货部分；不得取别人批次的货、不得取已留作
        交换的件数，且领回后实物仍须足以兑现全部有效预留与在留交换件。"""
        with self.lock:
            bid = p["batch_id"]
            consignor = p["consignor_id"]
            qty = int(p["qty"])
            if qty <= 0:
                return 400, {"error": "领回数量必须为正整数"}
            req_id = p.get("request_id")
            if req_id:
                prev = self.db.execute(
                    "SELECT * FROM reclaim_events WHERE request_id=?", (req_id,)).fetchone()
                if prev:
                    if (prev["batch_id"] != bid or prev["consignor_id"] != consignor
                            or prev["qty"] != qty):
                        return 409, {"error": "同号领回请求内容不一致，拒绝"}
                    return 200, {"batch_id": bid, "consignor_id": consignor,
                                 "qty_reclaimed": prev["qty"], "idempotent": True}
            b = self.db.execute("SELECT * FROM batches WHERE batch_id=?", (bid,)).fetchone()
            if not b:
                return 404, {"error": f"本摊无批次 {bid}"}
            if b["consignor_id"] != consignor:
                return 403, {"error": "只能领回本人批次的货，不能取别人批次的货"}
            remain = self.batch_reclaimable(bid)
            if remain < qty:
                return 409, {"error": f"该批次可领回部分仅 {remain} 件"
                                      f"（已留作交换的件数不可经领回取出），不足以领回",
                             "batch_id": bid, "remaining": remain}
            pid = b["product_id"]
            prod = self.db.execute("SELECT * FROM products WHERE product_id=?",
                                   (pid,)).fetchone()
            after_stock = prod["stock"] - qty
            must_cover = self.reserved_qty(pid) + self.exchange_held_product(pid)
            if after_stock < must_cover:
                return 409, {"error": "领回后实物不足以兑现该商品全部有效预留与在留交换件",
                             "stock_after": after_stock,
                             "reserved": self.reserved_qty(pid),
                             "exchange_held": self.exchange_held_product(pid)}
            self.db.execute("UPDATE batches SET qty_reclaimed=qty_reclaimed+? WHERE batch_id=?",
                            (qty, bid))
            self.db.execute("UPDATE products SET stock=stock-? WHERE product_id=?",
                            (qty, pid))
            self.db.execute(
                "INSERT INTO reclaim_events(request_id,event_id,batch_id,consignor_id,"
                "product_id,qty,created_at) VALUES(?,?,?,?,?,?,?)",
                (p.get("request_id", f"RC-{bid}-{now_iso()}"),
                 f"RC-{bid}-{self.next_seq('reclaim')}", bid, consignor, pid, qty, now_iso()))
            return 200, {"batch_id": bid, "product_id": pid, "consignor_id": consignor,
                         "qty_reclaimed": qty,
                         "batch_remaining": self.batch_remaining(bid),
                         "batch_reclaimable": self.batch_reclaimable(bid),
                         "stock": after_stock, "reserved": self.reserved_qty(pid),
                         "exchange_held": self.exchange_held_product(pid)}

    def consignment_summary(self):
        """按寄售人汇总各批入库/已售/领回/交换交付/尚存与已知应付货款。"""
        out = {}
        for b in self.db.execute(
                "SELECT * FROM batches ORDER BY product_id,seq,batch_id").fetchall():
            remain = (b["qty_in"] - b["qty_sold"] - b["qty_reclaimed"]
                      - b["qty_exchanged"])
            held = self.exchange_held_batch(b["batch_id"])
            payable = b["qty_sold"] * b["settle_unit"]
            c = out.setdefault(b["consignor_id"], {
                "consignor_id": b["consignor_id"], "qty_in": 0, "qty_sold": 0,
                "qty_reclaimed": 0, "qty_exchanged": 0, "qty_remaining": 0,
                "qty_exchange_held": 0, "payable_known": 0,
                "batches": []})
            c["qty_in"] += b["qty_in"]
            c["qty_sold"] += b["qty_sold"]
            c["qty_reclaimed"] += b["qty_reclaimed"]
            c["qty_exchanged"] += b["qty_exchanged"]
            c["qty_remaining"] += remain
            c["qty_exchange_held"] += held
            c["payable_known"] += payable
            c["batches"].append({
                "batch_id": b["batch_id"], "product_id": b["product_id"],
                "qty_in": b["qty_in"], "qty_sold": b["qty_sold"],
                "qty_reclaimed": b["qty_reclaimed"],
                "qty_exchanged": b["qty_exchanged"],
                "qty_remaining": remain,
                "qty_exchange_held": held,
                "settle_unit": b["settle_unit"], "payable": payable,
                "created_at": b["created_at"]})
        return 200, {"stall_id": self.meta_get("stall_id"),
                     "consignors": [out[k] for k in sorted(out) if k != "STALL"],
                     "own": out.get("STALL")}

    def sale_reports_pending(self):
        """尚未成功报给会计的寄售出货事件（供会计补查）。"""
        rows = self.db.execute(
            "SELECT payload_json FROM outbox WHERE event_type='consign_sale_report' "
            "AND status='pending' ORDER BY id").fetchall()
        return 200, {"stall_id": self.meta_get("stall_id"),
                     "events": [json.loads(r["payload_json"]) for r in rows]}

    # ---------- 初始化 / 商品配置 ----------
    def admin_init(self, p):
        with self.lock:
            existing = self.meta_get("stall_id")
            if existing and existing != p["stall_id"]:
                return 409, {"error": f"本库已属于摊位 {existing}，不能改号"}
            if not existing:
                self.meta_set("stall_id", p["stall_id"])
                self.meta_set("counter_url", p.get("counter_url", ""))
                self.meta_set("accounting_url", p.get("accounting_url", ""))
                self.meta_set("exchange_url", p.get("exchange_url", ""))
                if p.get("base_url"):
                    self.meta_set("base_url", p["base_url"])
            else:
                if p.get("counter_url"):
                    self.meta_set("counter_url", p["counter_url"])
                if p.get("accounting_url"):
                    self.meta_set("accounting_url", p["accounting_url"])
                if p.get("exchange_url"):
                    self.meta_set("exchange_url", p["exchange_url"])
                if p.get("base_url"):
                    self.meta_set("base_url", p["base_url"])
            base = self.meta_get("base_url")
            acct = self.meta_get("accounting_url")
            if base and acct:
                # 让会计知道本摊地址，才能拉批次摘要并标出断线摊位。
                self.enqueue("stall_register",
                             {"stall_id": self.meta_get("stall_id"), "base_url": base})
                self.flush_outbox()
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
                    # 旧商品配置入口不得改写已登记的寄售库存或归属：有寄售批次后，
                    # 实物只能经寄售登记/领回变动，本入口仅改名称与零售价。
                    if self.db.execute(
                            "SELECT 1 FROM batches WHERE product_id=? AND consignor_id<>'STALL' "
                            "LIMIT 1", (pid,)).fetchone():
                        self.db.execute(
                            "UPDATE products SET name=?, price=? WHERE product_id=?",
                            (item["name"], price, pid))
                        out.append(pid)
                        continue
                    self._ensure_batches(pid)
                    self._adjust_own_stock(pid, stock)
                    self.db.execute(
                        "UPDATE products SET name=?, price=?, stock=? WHERE product_id=?",
                        (item["name"], price, stock, pid))
                else:
                    self.db.execute(
                        "INSERT INTO products(product_id,name,price,stock) VALUES(?,?,?,?)",
                        (pid, item["name"], price, stock))
                    if stock > 0:
                        self._insert_batch(pid, "STALL", stock, 0)
                out.append(pid)
            return 200, {"configured": out, "products": self.products_payload()}

    def products_payload(self):
        out = []
        for r in self.db.execute("SELECT * FROM products ORDER BY product_id").fetchall():
            reserved = self.reserved_qty(r["product_id"])
            held = self.exchange_held_product(r["product_id"])
            d = dict(r)
            d["reserved"] = reserved
            d["exchange_held"] = held
            d["available"] = r["stock"] - reserved - held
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
                sellable = (prod["stock"] - self.reserved_qty(pid)
                            - self.exchange_held_product(pid))
                if sellable < qty:
                    return 409, {"error": f"商品 {pid} 可售库存不足"
                                          f"（已留作交换的件数不能另发）",
                                 "order_id": order_id, "product_id": pid,
                                 "available": sellable,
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
            # 原子地一次交齐：扣实物库存、消耗寄售批次、预留行置 collected、登记提货事件。
            ts = now_iso()
            event_id = f"CL-{self.meta_get('stall_id')}-{order_id}"
            sale_events = []
            all_parts = []
            self.db.execute("BEGIN IMMEDIATE")
            try:
                for r in rows:
                    cur = self.db.execute(
                        "SELECT stock FROM products WHERE product_id=?",
                        (r["product_id"],)).fetchone()["stock"]
                    if cur < r["qty"]:
                        raise RuntimeError(f"实物库存不足：{r['product_id']}")
                    self._ensure_batches(r["product_id"])
                    self.db.execute(
                        "UPDATE products SET stock=stock-? WHERE product_id=?",
                        (r["qty"], r["product_id"]))
                    self.db.execute(
                        "UPDATE reserve_lines SET status='collected',updated_at=? "
                        "WHERE order_id=? AND product_id=?",
                        (ts, order_id, r["product_id"]))
                    # 实际提货才消耗寄售批次、才形成寄售货款。
                    parts = self._consume_batches(
                        r["product_id"], r["qty"], "collect", order_id, event_id, ts)
                    all_parts.extend(parts)
                    sale_events.append({
                        "event_id": f"{event_id}-{r['product_id']}",
                        "order_id": order_id,
                        "product_id": r["product_id"], "qty": r["qty"],
                        "parts": [x for x in parts if x["consignor_id"] != "STALL"]})
                detail = {"lines": [[r["product_id"], r["qty"]] for r in rows],
                          "amount": expect_amount}
                self.db.execute(
                    "INSERT INTO collect_events(event_id,order_id,detail_json,created_at)"
                    " VALUES(?,?,?,?)",
                    (event_id, order_id, json.dumps(detail, ensure_ascii=False), ts))
                for ev in sale_events:
                    self.db.execute(
                        "INSERT INTO sale_events(event_id,kind,order_id,detail_json,"
                        "created_at) VALUES(?, 'collect',?,?,?)",
                        (ev["event_id"], order_id,
                         json.dumps(ev, ensure_ascii=False), ts))
                self.db.execute("COMMIT")
            except Exception:
                self.db.execute("ROLLBACK")
                raise
            # 回报柜台；柜台不可达则留 outbox，恢复后补报，迟到仍算已领。
            self.enqueue("collection_report", {
                "event_id": event_id, "order_id": order_id,
                "stall_id": self.meta_get("stall_id"),
                "lines": detail["lines"], "amount": expect_amount, "created_at": ts})
            # 寄售出货事件另按件级批次明细上报会计，事件号幂等，重复/乱序/补报不重计。
            for ev in sale_events:
                if any(p["qty"] > 0 for p in ev["parts"]):
                    self.enqueue("consign_sale_report", {
                        "event_id": ev["event_id"],
                        "stall_id": self.meta_get("stall_id"),
                        "order_id": order_id,
                        "product_id": ev["product_id"],
                        "qty": ev["qty"],
                        "parts": ev["parts"],
                        "created_at": ts})
            self.flush_outbox()
            return 200, {"order_id": order_id, "status": "collected",
                        "collected": detail, "event_id": event_id,
                        "batch_usage": all_parts,
                        "consignment_parts": sale_events}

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
            available = (prod["stock"] - self.reserved_qty(pid)
                         - self.exchange_held_product(pid))
            if available < qty:
                return 409, {"error": "可售库存不足（已预留/已留作交换的商品不能另发）",
                             "product_id": pid, "available": available,
                             "reserved": self.reserved_qty(pid),
                             "exchange_held": self.exchange_held_product(pid),
                             "requested": qty}
            self._ensure_batches(pid)
            self.db.execute("UPDATE products SET stock=stock-? WHERE product_id=?",
                            (qty, pid))
            ts = now_iso()
            event_id = f"WK-{self.meta_get('stall_id')}-{self.next_seq('walkin')}"
            parts = self._consume_batches(pid, qty, "walkin", None, event_id, ts)
            detail = {"product_id": pid, "qty": qty, "parts": parts}
            self.db.execute(
                "INSERT INTO sale_events(event_id,kind,order_id,detail_json,created_at)"
                " VALUES(?, 'walkin',NULL,?,?)",
                (event_id, json.dumps(detail, ensure_ascii=False), ts))
            # 现场出货的寄售部分同样形成寄售应收：先入 outbox 再尝试上报会计。
            report = {"event_id": event_id, "stall_id": self.meta_get("stall_id"),
                      "product_id": pid, "qty": qty,
                      "parts": [x for x in parts if x["consignor_id"] != "STALL"],
                      "created_at": ts}
            if any(x["qty"] > 0 for x in report["parts"]):
                self.enqueue("consign_sale_report", report)
            self.flush_outbox()
            return 200, {"product_id": pid, "qty": qty,
                        "remaining_available": available - qty,
                        "event_id": event_id, "parts": parts}

    # ---------- 寄售物品交换：报名留件 / 成交 / 凭据交付 ----------
    def _hold_view(self, h):
        return {"hold_id": h["hold_id"], "round_id": h["round_id"],
                "batch_id": h["batch_id"], "product_id": h["product_id"],
                "resident_id": h["resident_id"], "recipient_id": h["recipient_id"],
                "group_id": h["group_id"], "status": h["status"],
                "created_at": h["created_at"], "updated_at": h["updated_at"]}

    def _get_hold(self, hold_id):
        return self.db.execute("SELECT * FROM exchange_holds WHERE hold_id=?",
                               (hold_id,)).fetchone()

    def exchange_hold(self, p):
        """撮合服务按报名号留住批次中的一件实物。同号同内容重试幂等；
        前提是普通库存仍足以兑现已有预留与在留交换件。"""
        with self.lock:
            hold_id = p["hold_id"]
            prev = self._get_hold(hold_id)
            if prev:
                if (prev["round_id"] != p["round_id"] or prev["batch_id"] != p["batch_id"]
                        or prev["resident_id"] != p["resident_id"]):
                    return 409, {"error": "同号报名内容与本摊记录不一致，拒绝",
                                 "hold_id": hold_id}
                return 200, {**self._hold_view(prev), "idempotent": True}
            b = self.db.execute("SELECT * FROM batches WHERE batch_id=?",
                                (p["batch_id"],)).fetchone()
            if not b:
                return 404, {"error": f"本摊无批次 {p['batch_id']}", "hold_id": hold_id}
            if b["consignor_id"] != p["resident_id"]:
                return 403, {"error": "只能报名本人寄售批次中的物品，不能拿别人批次的货",
                             "hold_id": hold_id}
            if self.batch_reclaimable(p["batch_id"]) < 1:
                return 409, {"error": "该批次未交货且未留交换的件数不足，报名不成立",
                             "hold_id": hold_id,
                             "batch_reclaimable": self.batch_reclaimable(p["batch_id"])}
            pid = b["product_id"]
            prod = self.db.execute("SELECT * FROM products WHERE product_id=?",
                                   (pid,)).fetchone()
            cover_after = (prod["stock"] - self.exchange_held_product(pid) - 1
                           - self.reserved_qty(pid))
            if cover_after < 0:
                return 409, {"error": "留住该件后普通库存不足以兑现已有预留，报名不成立",
                             "hold_id": hold_id, "product_id": pid,
                             "reserved": self.reserved_qty(pid)}
            ts = now_iso()
            self.db.execute(
                "INSERT INTO exchange_holds(hold_id,round_id,batch_id,product_id,"
                "resident_id,status,created_at,updated_at) "
                "VALUES(?,?,?,?,?, 'held', ?,?)",
                (hold_id, p["round_id"], p["batch_id"], pid, p["resident_id"], ts, ts))
            return 200, self._hold_view(self._get_hold(hold_id))

    def exchange_release(self, hold_id):
        """释放留件（撤回/落选/退出/未用备选）：仅 held 可释放；已成交或已交付
        的实物不能经此释放。重复释放幂等。"""
        with self.lock:
            prev = self._get_hold(hold_id)
            if not prev:
                return 404, {"error": f"本摊查无报名号 {hold_id}"}
            if prev["status"] == "released":
                return 200, {**self._hold_view(prev), "idempotent": True}
            if prev["status"] in ("won", "delivered"):
                return 409, {"error": "该件已成交待领/已交付，不能按落选释放",
                             "hold_id": hold_id, "status": prev["status"]}
            self.db.execute(
                "UPDATE exchange_holds SET status='released',updated_at=? WHERE hold_id=?",
                (now_iso(), hold_id))
            return 200, self._hold_view(self._get_hold(hold_id))

    def exchange_won(self, hold_id, p):
        """撮合服务通知成交并固定领取人。同内容重试幂等；已释放/已交付或
        内容不一致一律拒绝（旧安排不能领走已释放或另行配给的实物）。"""
        with self.lock:
            prev = self._get_hold(hold_id)
            if not prev:
                return 404, {"error": f"本摊查无报名号 {hold_id}"}
            content = (p["round_id"], p["group_id"], p["recipient_id"])
            same = (prev["round_id"], prev["group_id"], prev["recipient_id"]) == content
            if prev["status"] == "released":
                return 409, {"error": "该报名实物已释放回普通寄售库存，旧安排不能领走",
                             "hold_id": hold_id}
            if prev["status"] == "delivered":
                if same:
                    return 200, {**self._hold_view(prev), "idempotent": True}
                return 409, {"error": "该件已按其他安排交付，不能重复配给",
                             "hold_id": hold_id}
            if prev["status"] == "won":
                if same:
                    return 200, {**self._hold_view(prev), "idempotent": True}
                return 409, {"error": "该件已固定给其他领取人/安排，不能另行配给",
                             "hold_id": hold_id}
            self.db.execute(
                "UPDATE exchange_holds SET status='won',recipient_id=?,group_id=?,"
                "updated_at=? WHERE hold_id=?",
                (p["recipient_id"], p["group_id"], now_iso(), hold_id))
            return 200, self._hold_view(self._get_hold(hold_id))

    def exchange_deliver(self, p):
        """居民持撮合服务签发的 HMAC 领取凭据到原摊位领取成交物品。
        本地验签即可交付（撮合服务断网也能领）；每件只发给指定居民一次；
        重复领取幂等返回原结果。交付只计 qty_exchanged，不产生寄售应付。"""
        with self.lock:
            entry_id = p["entry_id"]
            hold = self._get_hold(entry_id)
            if not hold:
                return 404, {"error": f"本摊查无报名号 {entry_id}"}
            fields = {"round_id": p["round_id"], "group_id": p["group_id"],
                      "entry_id": entry_id, "recipient_id": p["recipient_id"],
                      "stall_id": p["stall_id"], "batch_id": p["batch_id"],
                      "product_id": p["product_id"]}
            if not verify_token(fields, p.get("token", "")):
                return 403, {"error": "领取凭据签名核验失败，拒发", "entry_id": entry_id}
            if fields["stall_id"] != self.meta_get("stall_id"):
                return 409, {"error": "该凭据不是开给本摊位的", "entry_id": entry_id}
            if (hold["batch_id"] != fields["batch_id"]
                    or hold["product_id"] != fields["product_id"]):
                return 409, {"error": "凭据批次/商品与本摊留件记录不符，拒发",
                             "entry_id": entry_id}
            if hold["status"] == "released":
                return 409, {"error": "该报名实物已释放回普通寄售库存，旧安排不能领走",
                             "entry_id": entry_id}
            if hold["status"] == "delivered":
                if (hold["recipient_id"] == fields["recipient_id"]
                        and hold["group_id"] == fields["group_id"]):
                    ev = self.db.execute(
                        "SELECT * FROM exchange_deliveries WHERE hold_id=?",
                        (entry_id,)).fetchone()
                    return 200, {"entry_id": entry_id, "status": "delivered",
                                 "idempotent": True,
                                 "note": "重复领取请求，幂等返回，未重复出货",
                                 "event_id": ev["event_id"] if ev else None,
                                 "recipient_id": hold["recipient_id"]}
                return 409, {"error": "该件已按凭据交付，不能重复发给他人",
                             "entry_id": entry_id}
            if hold["status"] == "won" and (
                    hold["recipient_id"] != fields["recipient_id"]
                    or hold["group_id"] != fields["group_id"]):
                return 409, {"error": "该实物已另行配给其他领取人/安排，旧凭据不能领走",
                             "entry_id": entry_id}
            ts = now_iso()
            event_id = f"XD-{self.meta_get('stall_id')}-{entry_id}"
            self.db.execute("BEGIN IMMEDIATE")
            try:
                cur = self.db.execute(
                    "SELECT stock FROM products WHERE product_id=?",
                    (hold["product_id"],)).fetchone()["stock"]
                if cur < 1:
                    raise RuntimeError(f"实物库存不足：{hold['product_id']}")
                self.db.execute(
                    "UPDATE products SET stock=stock-1 WHERE product_id=?",
                    (hold["product_id"],))
                self.db.execute(
                    "UPDATE batches SET qty_exchanged=qty_exchanged+1 WHERE batch_id=?",
                    (hold["batch_id"],))
                self.db.execute(
                    "UPDATE exchange_holds SET status='delivered',recipient_id=?,"
                    "group_id=?,updated_at=? WHERE hold_id=?",
                    (fields["recipient_id"], fields["group_id"], ts, entry_id))
                self.db.execute(
                    "INSERT INTO batch_consumptions(batch_id,product_id,qty,source_kind,"
                    "order_id,event_id,created_at) VALUES(?,?,1, 'exchange',?,?,?)",
                    (hold["batch_id"], hold["product_id"], fields["group_id"],
                     event_id, ts))
                self.db.execute(
                    "INSERT INTO exchange_deliveries(event_id,hold_id,recipient_id,"
                    "detail_json,created_at) VALUES(?,?,?,?,?)",
                    (event_id, entry_id, fields["recipient_id"],
                     json.dumps({"round_id": fields["round_id"],
                                 "group_id": fields["group_id"],
                                 "batch_id": hold["batch_id"],
                                 "product_id": hold["product_id"]},
                                ensure_ascii=False), ts))
                self.db.execute("COMMIT")
            except Exception:
                self.db.execute("ROLLBACK")
                raise
            # 交付回报先入本地 outbox：撮合服务断网/重启也不丢，恢复后补报。
            self.enqueue("exchange_delivery_report", {
                "event_id": event_id, "entry_id": entry_id,
                "round_id": fields["round_id"], "group_id": fields["group_id"],
                "recipient_id": fields["recipient_id"],
                "stall_id": self.meta_get("stall_id"),
                "batch_id": hold["batch_id"], "product_id": hold["product_id"],
                "delivered_at": ts})
            self.flush_outbox()
            return 200, {"entry_id": entry_id, "status": "delivered",
                         "event_id": event_id,
                         "recipient_id": fields["recipient_id"],
                         "product_id": hold["product_id"],
                         "batch_id": hold["batch_id"],
                         "stock": self.db.execute(
                             "SELECT stock FROM products WHERE product_id=?",
                             (hold["product_id"],)).fetchone()["stock"]}

    def exchange_holds_list(self):
        rows = self.db.execute(
            "SELECT * FROM exchange_holds ORDER BY hold_id").fetchall()
        return 200, {"stall_id": self.meta_get("stall_id"),
                     "holds": [self._hold_view(r) for r in rows]}

    def exchange_hold_get(self, hold_id):
        h = self._get_hold(hold_id)
        if not h:
            return 404, {"error": f"本摊查无报名号 {hold_id}"}
        return 200, self._hold_view(h)

    def exchange_deliveries_list(self):
        rows = self.db.execute(
            "SELECT * FROM exchange_deliveries ORDER BY event_id").fetchall()
        return 200, {"stall_id": self.meta_get("stall_id"),
                     "deliveries": [dict(r) for r in rows]}

    # ---------- outbox：向柜台补报提货，向会计补报寄售出货 ----------
    def flush_outbox(self):
        counter = self.meta_get("counter_url")
        acct = self.meta_get("accounting_url")
        exchange = self.meta_get("exchange_url")
        if not counter and not acct and not exchange:
            return False
        ok_all = True
        for row in self.db.execute(
                "SELECT * FROM outbox WHERE status='pending' AND held=0 ORDER BY id").fetchall():
            payload = json.loads(row["payload_json"])
            if row["event_type"] == "consign_sale_report":
                target, path = acct, "/reports/consign_sales"
            elif row["event_type"] == "stall_register":
                target, path = acct, "/stalls/register"
            elif row["event_type"] == "exchange_delivery_report":
                target, path = exchange, "/reports/exchange_delivery"
            else:
                target, path = counter, "/reports/collections"
            if not target:
                ok_all = False
                continue
            status, _body = http_post(target, path, payload, timeout=3)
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
                "accounting_url": self.meta_get("accounting_url"),
                "exchange_url": self.meta_get("exchange_url"),
                "products": self.products_payload(),
                "batches": [dict(r) for r in self.db.execute(
                    "SELECT * FROM batches ORDER BY product_id,seq,batch_id").fetchall()],
                "exchange_holds": [self._hold_view(r) for r in self.db.execute(
                    "SELECT * FROM exchange_holds ORDER BY hold_id").fetchall()],
                "consignors": self.consignment_summary()[1]["consignors"],
                "outbox_pending": pending}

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
            elif self.path.startswith("/consignments"):
                q = parse_qs(urlparse(self.path).query)
                with s.lock:
                    st, body = s.consignment_summary()
                if q.get("consignor_id"):
                    body["consignors"] = [c for c in body["consignors"]
                                          if c["consignor_id"] == q["consignor_id"][0]]
                self._send(st, body)
            elif self.path == "/reports/consign_sales/pending":
                with s.lock:
                    st, body = s.sale_reports_pending()
                self._send(st, body)
            elif self.path == "/exchange/holds":
                with s.lock:
                    st, body = s.exchange_holds_list()
                self._send(st, body)
            elif self.path.startswith("/exchange/holds/"):
                hid = self.path.rsplit("/", 1)[1]
                with s.lock:
                    st, body = s.exchange_hold_get(hid)
                self._send(st, body)
            elif self.path == "/exchange/deliveries":
                with s.lock:
                    st, body = s.exchange_deliveries_list()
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
                elif path == "/admin/consign":
                    st, body = s.consign(p)
                elif path == "/admin/reclaim":
                    st, body = s.reclaim(p)
                elif path == "/exchange/holds":
                    st, body = s.exchange_hold(p)
                elif (path.startswith("/exchange/holds/")
                      and path.endswith("/release")):
                    st, body = s.exchange_release(path.split("/")[3])
                elif path.startswith("/exchange/holds/") and path.endswith("/won"):
                    st, body = s.exchange_won(path.split("/")[3], p)
                elif path == "/exchange/deliver":
                    st, body = s.exchange_deliver(p)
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
