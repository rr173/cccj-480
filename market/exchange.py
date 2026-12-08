"""寄售物品交换撮合服务（独立进程 + 独立 SQLite）。

一轮交换（最多 12 位居民）的完整流程：
  1. 报名：每个报名号指向某摊位某寄售批次中的一件实物，并给出愿收清单（其他
     报名号）。报名须先在原摊位留住该件实物；摊位不可达时报名处于“留住结果
     未知”，可查回、可重试查清，封盘前必须全部查清。居民在封盘前可修改愿收
     清单或撤回报名（撤回即释放留件）。每人至多两件备选。
  2. 撮合：封盘后用有效报名（已留住、未撤回）组成互不重叠的两人互换或三人
     首尾相接：每位居民至多参与一组、只交出一件备选；每人收到的报名号必须
     在其交出物品的愿收清单内。优先让最多居民参加；人数相同时，把方案列为
     按居民编号排序的（居民编号、交出报名号、收到报名号）列表，取字典序最小。
  3. 确认：居民查询自己拟交/拟收的物品后确认或拒绝。一组全员确认才成交：
     固定每件物品的领取人与原摊位并签发 HMAC 领取凭据；成员未用的备选随即
     释放回普通寄售库存。有人拒绝则该组作废、拒绝者退出本轮（其全部报名
     释放），其余成员与未匹配者重新撮合；其他待确认组与已成交组保持原样，
     作废安排上的确认不转入新安排。没有待确认的组且余下配不出新组时一轮
     结束，落选物品的留件全部释放。
  4. 交付：居民持凭据到原摊位领取（摊位本地验签，本服务断网也能领）；摊位
     的交付回报先入其 outbox、恢复后补报到本服务，事件号幂等。交换不收款，
     不产生寄售应付或消费者退款。
"""
from __future__ import annotations

import argparse
import json
import sys
import threading
import time
from pathlib import Path
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import http_post, now_iso, open_db, sign_token

DDL = """
CREATE TABLE IF NOT EXISTS meta(
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS stalls(
  stall_id TEXT PRIMARY KEY,
  base_url TEXT NOT NULL,
  created_at TEXT NOT NULL
);
-- 一轮交换。status: open(报名中) / matching(已封盘撮合确认中) / finished(已结束)
CREATE TABLE IF NOT EXISTS rounds(
  round_id TEXT PRIMARY KEY,
  status TEXT NOT NULL,
  max_residents INTEGER NOT NULL,
  created_at TEXT NOT NULL,
  closed_at TEXT,
  finished_at TEXT
);
-- 报名号。status: active / withdrawn / invalid / matched / completed / released
-- hold_status 镜像摊位留件状态: unknown / held / failed / released / won / delivered
CREATE TABLE IF NOT EXISTS entries(
  entry_id TEXT PRIMARY KEY,
  round_id TEXT NOT NULL,
  resident_id TEXT NOT NULL,
  stall_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  product_id TEXT,
  wishlist_json TEXT NOT NULL DEFAULT '[]',
  status TEXT NOT NULL,
  hold_status TEXT NOT NULL,
  group_id TEXT,
  fail_reason TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
-- 撮合产生的交换组。status: pending(待确认) / completed(已成交) / voided(已作废)
CREATE TABLE IF NOT EXISTS groups(
  group_id TEXT PRIMARY KEY,
  round_id TEXT NOT NULL,
  seq INTEGER NOT NULL,
  status TEXT NOT NULL,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS group_members(
  group_id TEXT NOT NULL,
  resident_id TEXT NOT NULL,
  give_entry_id TEXT NOT NULL,
  receive_entry_id TEXT NOT NULL,
  decision TEXT NOT NULL DEFAULT 'pending',  -- pending / confirmed / rejected
  decided_at TEXT,
  PRIMARY KEY(group_id, resident_id)
);
-- 成交后为每件物品签发的领取凭据（领取人固定）。status: issued / delivered
CREATE TABLE IF NOT EXISTS vouchers(
  voucher_id TEXT PRIMARY KEY,
  round_id TEXT NOT NULL,
  group_id TEXT NOT NULL,
  entry_id TEXT NOT NULL,
  recipient_id TEXT NOT NULL,
  stall_id TEXT NOT NULL,
  batch_id TEXT NOT NULL,
  product_id TEXT NOT NULL,
  token TEXT NOT NULL,
  status TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS inbound_events(
  event_id TEXT PRIMARY KEY,
  event_type TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  created_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS outbox(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  event_type TEXT NOT NULL,        -- hold / release / won
  stall_id TEXT NOT NULL,
  payload_json TEXT NOT NULL,
  status TEXT NOT NULL DEFAULT 'pending', -- pending / sent
  held INTEGER NOT NULL DEFAULT 0,
  attempts INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL
);
"""


class Exchange:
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

    def enqueue(self, event_type, stall_id, payload):
        held = 1 if self.meta_get("hold_new") == "1" else 0
        self.db.execute(
            "INSERT INTO outbox(event_type,stall_id,payload_json,held,created_at)"
            " VALUES(?,?,?,?,?)",
            (event_type, stall_id, json.dumps(payload, ensure_ascii=False),
             held, now_iso()))

    def stall_url(self, stall_id):
        row = self.db.execute("SELECT base_url FROM stalls WHERE stall_id=?",
                              (stall_id,)).fetchone()
        return row["base_url"] if row else None

    # ---------- 初始化 ----------
    def admin_init(self, p):
        with self.lock:
            existing = self.meta_get("service_id")
            if existing and existing != p["service_id"]:
                return 409, {"error": f"本库已属于撮合服务 {existing}，不能改号"}
            if not existing:
                self.meta_set("service_id", p["service_id"])
            out = self._register_stalls(p.get("stalls", []))
            return 200, {"service_id": self.meta_get("service_id"), "stalls": out}

    def _register_stalls(self, stalls):
        out = []
        for s in stalls:
            self.db.execute(
                "INSERT INTO stalls(stall_id,base_url,created_at) VALUES(?,?,?) "
                "ON CONFLICT(stall_id) DO UPDATE SET base_url=excluded.base_url",
                (s["stall_id"], s["base_url"], now_iso()))
            out.append(s["stall_id"])
        return out

    def register_stalls(self, p):
        with self.lock:
            return 200, {"stalls": self._register_stalls(p["stalls"])}

    # ---------- 轮次 ----------
    def create_round(self, p):
        with self.lock:
            rid = p["round_id"]
            max_residents = int(p.get("max_residents", 12))
            if max_residents <= 0:
                return 400, {"error": "一轮居民上限必须为正整数"}
            prev = self.db.execute("SELECT * FROM rounds WHERE round_id=?",
                                   (rid,)).fetchone()
            if prev:
                if prev["max_residents"] != max_residents:
                    return 409, {"error": "同号轮次内容不一致，拒绝", "round_id": rid}
                return 200, {**self.round_view(rid), "idempotent": True}
            self.db.execute(
                "INSERT INTO rounds(round_id,status,max_residents,created_at)"
                " VALUES(?, 'open', ?,?)", (rid, max_residents, now_iso()))
            return 200, self.round_view(rid)

    def _round(self, rid):
        return self.db.execute("SELECT * FROM rounds WHERE round_id=?",
                               (rid,)).fetchone()

    # ---------- 报名 ----------
    @staticmethod
    def _canon_wish(wish):
        return sorted(str(x) for x in wish)

    def _entry_view(self, e):
        return {"entry_id": e["entry_id"], "round_id": e["round_id"],
                "resident_id": e["resident_id"], "stall_id": e["stall_id"],
                "batch_id": e["batch_id"], "product_id": e["product_id"],
                "wishlist": json.loads(e["wishlist_json"]),
                "status": e["status"], "hold_status": e["hold_status"],
                "group_id": e["group_id"], "fail_reason": e["fail_reason"],
                "created_at": e["created_at"], "updated_at": e["updated_at"]}

    def _get_entry(self, entry_id):
        return self.db.execute("SELECT * FROM entries WHERE entry_id=?",
                               (entry_id,)).fetchone()

    def _validate_wishlist(self, rid, resident_id, wish):
        if not isinstance(wish, list):
            return "愿收清单必须是报名号列表"
        if len(wish) != len(set(wish)):
            return "愿收清单中有重复报名号"
        for w in wish:
            if not isinstance(w, str):
                return "愿收清单必须是报名号字符串列表"
            target = self._get_entry(w)
            # 已存在的报名号不能是本人（交换必须发生在不同居民之间）；
            # 尚未存在的先放行，撮合时只认有效报名。
            if target and target["resident_id"] == resident_id:
                return f"愿收清单不能包含本人报名号 {w}"
            if target and target["round_id"] != rid:
                return f"报名号 {w} 不属于本轮"
        return None

    def register_entry(self, rid, p):
        with self.lock:
            rnd = self._round(rid)
            if not rnd:
                return 404, {"error": f"查无轮次 {rid}"}
            entry_id = p["entry_id"]
            resident = p["resident_id"]
            stall_id = p["stall_id"]
            batch_id = p["batch_id"]
            wish = self._canon_wish(p.get("wishlist", []))
            prev = self._get_entry(entry_id)
            if prev:
                same = (prev["round_id"] == rid and prev["resident_id"] == resident
                        and prev["stall_id"] == stall_id and prev["batch_id"] == batch_id
                        and json.loads(prev["wishlist_json"]) == wish)
                if not same:
                    return 409, {"error": "同号报名内容不一致，拒绝改单",
                                 "entry_id": entry_id}
                return 200, {**self._entry_view(prev), "idempotent": True,
                             "note": "同号同内容重试，返回原结果"}
            if rnd["status"] != "open":
                return 409, {"error": "本轮已封盘，不能再报名",
                             "round_status": rnd["status"]}
            if not self.stall_url(stall_id):
                return 404, {"error": f"撮合服务未登记摊位 {stall_id}"}
            err = self._validate_wishlist(rid, resident, wish)
            if err:
                return 400, {"error": err}
            residents = {r["resident_id"] for r in self.db.execute(
                "SELECT DISTINCT resident_id FROM entries WHERE round_id=? "
                "AND status='active'", (rid,)).fetchall()}
            if resident not in residents and len(residents) >= rnd["max_residents"]:
                return 409, {"error": f"一轮最多 {rnd['max_residents']} 位居民，本轮已满",
                             "round_id": rid}
            mine = self.db.execute(
                "SELECT COUNT(*) c FROM entries WHERE round_id=? AND resident_id=? "
                "AND status='active'", (rid, resident)).fetchone()["c"]
            if mine >= 2:
                return 409, {"error": "每人至多选两件备选物品",
                             "resident_id": resident}
            ts = now_iso()
            self.db.execute(
                "INSERT INTO entries(entry_id,round_id,resident_id,stall_id,batch_id,"
                "wishlist_json,status,hold_status,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?, 'active', 'unknown', ?,?)",
                (entry_id, rid, resident, stall_id, batch_id,
                 json.dumps(wish, ensure_ascii=False), ts, ts))
            # 报名成功须留住实物：立即向原摊位申请留件；不可达则留 outbox 待查。
            result = self._drive_hold(entry_id)
            view = self._entry_view(self._get_entry(entry_id))
            if result and result[0] is not None and result[0] >= 400:
                # 摊位当场拒绝（如批次不符/件数不足）：报名不成立但落库可查回。
                status, body = result
                return status, {**view, "error": body.get("error", "摊位拒绝留件")}
            return 200, view

    def _drive_hold(self, entry_id):
        """向摊位请求留件并落结果；不可达则入 outbox，保持 unknown 待查清。
        返回 (status, body)；摊位不可达返回 None。"""
        e = self._get_entry(entry_id)
        payload = {"hold_id": entry_id, "round_id": e["round_id"],
                   "batch_id": e["batch_id"], "resident_id": e["resident_id"]}
        status, body = http_post(self.stall_url(e["stall_id"]),
                                 "/exchange/holds", payload, timeout=3)
        if status is None:
            if not self.db.execute(
                    "SELECT 1 FROM outbox WHERE event_type='hold' AND status='pending' "
                    "AND json_extract(payload_json,'$.hold_id')=?",
                    (entry_id,)).fetchone():
                self.enqueue("hold", e["stall_id"], payload)
            return None
        self._apply_hold_result(entry_id, status, body)
        return status, body

    def _apply_hold_result(self, entry_id, status, body):
        e = self._get_entry(entry_id)
        if not e or e["status"] != "active" or e["hold_status"] != "unknown":
            return  # 已撤回/已有定论，迟到结果不再改写
        ts = now_iso()
        if status == 200:
            self.db.execute(
                "UPDATE entries SET hold_status='held',product_id=?,updated_at=? "
                "WHERE entry_id=?", (body.get("product_id"), ts, entry_id))
        elif status and status < 500:
            self.db.execute(
                "UPDATE entries SET hold_status='failed',status='invalid',"
                "fail_reason=?,updated_at=? WHERE entry_id=?",
                (str(body.get("error", f"摊位拒绝({status})")), ts, entry_id))

    def sync_entry(self, entry_id):
        """查清在办报名：留住结果未知的报名立即重试。"""
        with self.lock:
            e = self._get_entry(entry_id)
            if not e:
                return 404, {"error": f"查无报名号 {entry_id}"}
            if e["status"] == "active" and e["hold_status"] == "unknown":
                self._drive_hold(entry_id)
                e = self._get_entry(entry_id)
            return 200, self._entry_view(e)

    def set_wishlist(self, entry_id, p):
        with self.lock:
            e = self._get_entry(entry_id)
            if not e:
                return 404, {"error": f"查无报名号 {entry_id}"}
            rnd = self._round(e["round_id"])
            if rnd["status"] != "open":
                return 409, {"error": "本轮已封盘，不能再修改愿收清单"}
            if e["status"] != "active":
                return 409, {"error": f"报名已{e['status']}，不能修改愿收清单"}
            wish = self._canon_wish(p.get("wishlist", []))
            err = self._validate_wishlist(e["round_id"], e["resident_id"], wish)
            if err:
                return 400, {"error": err}
            self.db.execute(
                "UPDATE entries SET wishlist_json=?,updated_at=? WHERE entry_id=?",
                (json.dumps(wish, ensure_ascii=False), now_iso(), entry_id))
            return 200, self._entry_view(self._get_entry(entry_id))

    def withdraw_entry(self, entry_id):
        with self.lock:
            e = self._get_entry(entry_id)
            if not e:
                return 404, {"error": f"查无报名号 {entry_id}"}
            rnd = self._round(e["round_id"])
            if rnd["status"] != "open":
                return 409, {"error": "本轮已封盘，不能撤回报名"}
            if e["status"] == "withdrawn":
                return 200, {**self._entry_view(e), "idempotent": True}
            if e["status"] != "active":
                return 409, {"error": f"报名状态为 {e['status']}，不能撤回"}
            self._release_entry(entry_id, final_status="withdrawn")
            self.flush_outbox()
            return 200, self._entry_view(self._get_entry(entry_id))

    def _release_entry(self, entry_id, final_status="released"):
        """释放报名对应的摊位留件（可靠投递，摊位恢复后必达）。"""
        e = self._get_entry(entry_id)
        if e["hold_status"] in ("held", "unknown", "won"):
            self.enqueue("release", e["stall_id"], {"hold_id": entry_id})
        self.db.execute(
            "UPDATE entries SET status=?,hold_status='released',updated_at=? "
            "WHERE entry_id=?", (final_status, now_iso(), entry_id))

    # ---------- 封盘与撮合 ----------
    def close_round(self, rid):
        with self.lock:
            rnd = self._round(rid)
            if not rnd:
                return 404, {"error": f"查无轮次 {rid}"}
            if rnd["status"] != "open":
                return 200, {**self.round_view(rid), "idempotent": True,
                             "note": "本轮已封盘，返回当前状态"}
            # 封盘前须查清在办报名：先逐一重试，仍有未知则拒绝封盘。
            for e in self.db.execute(
                    "SELECT entry_id FROM entries WHERE round_id=? AND status='active' "
                    "AND hold_status='unknown'", (rid,)).fetchall():
                self._drive_hold(e["entry_id"])
            unresolved = [r["entry_id"] for r in self.db.execute(
                "SELECT entry_id FROM entries WHERE round_id=? AND status='active' "
                "AND hold_status='unknown'", (rid,)).fetchall()]
            if unresolved:
                return 409, {"error": "尚有报名的实物留住结果未查清，不能封盘",
                             "unresolved": unresolved}
            self.db.execute(
                "UPDATE rounds SET status='matching',closed_at=? WHERE round_id=?",
                (now_iso(), rid))
            self._run_matching(rid)
            self._maybe_finish(rid)
            self.flush_outbox()
            return 200, self.round_view(rid)

    @staticmethod
    def _best_plan(pool):
        """在有效报名上求参加居民最多的互不重叠 2/3 人交换方案。

        pool: [{entry_id, resident_id, wish(set)}]；边 e->f 表示 e 的交出方
        愿意收到 f。方案 = [(居民, 交出报名号, 收到报名号), ...] 按居民排序；
        人数相同取该列表字典序最小者。

        实现：把每个（居民、交出、收到）三元组在全集排序中的位次编成比特，
        目标 = 人数 * 2^N + 三元组比特和（等价于先比人数、再比排序列表字典序），
        在居民子集上做 DP（一轮至多 12 位居民，状态至多 2^12），精确求最优。
        """
        from functools import lru_cache

        by_id = {e["entry_id"]: e for e in pool}
        ids = sorted(by_id)
        cycles = []  # 每个环 = [(resident, give, receive), ...]
        for i, a in enumerate(ids):
            ea = by_id[a]
            for b in ids[i + 1:]:
                eb = by_id[b]
                if ea["resident_id"] == eb["resident_id"]:
                    continue
                if b in ea["wish"] and a in eb["wish"]:
                    cycles.append([(ea["resident_id"], a, b),
                                   (eb["resident_id"], b, a)])
        for a in ids:
            ea = by_id[a]
            for b in sorted(ea["wish"] & set(ids)):
                eb = by_id[b]
                if eb["resident_id"] == ea["resident_id"]:
                    continue
                for c in sorted(eb["wish"] & set(ids)):
                    ec = by_id[c]
                    if c == a or c == b or ec["resident_id"] in (
                            ea["resident_id"], eb["resident_id"]):
                        continue
                    if a in ec["wish"] and a == min(a, b, c):
                        cycles.append([(ea["resident_id"], a, b),
                                       (eb["resident_id"], b, c),
                                       (ec["resident_id"], c, a)])
        if not cycles:
            return []
        # 三元组全集排序位次：列表字典序 <==> 等长比特向量从高位比较。
        all_tuples = sorted({t for cyc in cycles for t in cyc})
        n_bits = len(all_tuples)
        rank = {t: i for i, t in enumerate(all_tuples)}
        residents = sorted({e["resident_id"] for e in pool})
        ridx = {r: i for i, r in enumerate(residents)}
        items = []  # (居民位掩码, 环目标值, 环)
        for cyc in cycles:
            rmask = 0
            for r, _, _ in cyc:
                rmask |= 1 << ridx[r]
            obj = (len(cyc) << n_bits) + sum(1 << (n_bits - 1 - rank[t])
                                             for t in cyc)
            items.append((rmask, obj, cyc))

        @lru_cache(maxsize=None)
        def dp(covered):
            best = 0
            for rmask, obj, _cyc in items:
                if rmask & covered:
                    continue
                val = obj + dp(covered | rmask)
                if val > best:
                    best = val
            return best

        plan, covered = [], 0
        while True:
            best = dp(covered)
            if best == 0:
                # 组内顺序规范化：按各组（居民、交出、收到）列表排序，
                # 生成的组号随居民编号递增，结果稳定可查。
                return sorted(plan, key=lambda cyc: tuple(sorted(cyc)))
            for rmask, obj, cyc in items:
                if not (rmask & covered) and obj + dp(covered | rmask) == best:
                    plan.append(cyc)
                    covered |= rmask
                    break

    def _run_matching(self, rid):
        """对当前可撮合池（active 且已留住）求最优方案并生成新待确认组。"""
        pool = []
        for e in self.db.execute(
                "SELECT * FROM entries WHERE round_id=? AND status='active' "
                "AND hold_status='held'", (rid,)).fetchall():
            pool.append({"entry_id": e["entry_id"], "resident_id": e["resident_id"],
                         "wish": set(json.loads(e["wishlist_json"]))})
        plan = self._best_plan(pool)
        ts = now_iso()
        made = []
        for cyc in plan:
            seq = self.next_seq(f"groups_{rid}")
            gid = f"{rid}-G{seq:02d}"
            self.db.execute(
                "INSERT INTO groups(group_id,round_id,seq,status,created_at,updated_at)"
                " VALUES(?,?,?, 'pending', ?,?)", (gid, rid, seq, ts, ts))
            for resident, give, receive in cyc:
                self.db.execute(
                    "INSERT INTO group_members(group_id,resident_id,give_entry_id,"
                    "receive_entry_id,decision) VALUES(?,?,?,?, 'pending')",
                    (gid, resident, give, receive))
                self.db.execute(
                    "UPDATE entries SET status='matched',group_id=?,updated_at=? "
                    "WHERE entry_id=?", (gid, ts, give))
            made.append(gid)
        return made

    def _maybe_finish(self, rid):
        """没有待确认的组时一轮结束：落选与未用备选的留件全部释放。"""
        pending = self.db.execute(
            "SELECT COUNT(*) c FROM groups WHERE round_id=? AND status='pending'",
            (rid,)).fetchone()["c"]
        if pending:
            return False
        for e in self.db.execute(
                "SELECT entry_id FROM entries WHERE round_id=? AND status='active'",
                (rid,)).fetchall():
            self._release_entry(e["entry_id"])
        self.db.execute(
            "UPDATE rounds SET status='finished',finished_at=? WHERE round_id=?",
            (now_iso(), rid))
        return True

    # ---------- 确认 / 拒绝 ----------
    def _group_view(self, gid):
        g = self.db.execute("SELECT * FROM groups WHERE group_id=?",
                            (gid,)).fetchone()
        if not g:
            return None
        members = []
        for m in self.db.execute(
                "SELECT * FROM group_members WHERE group_id=? ORDER BY resident_id",
                (gid,)).fetchall():
            give = self._get_entry(m["give_entry_id"])
            recv = self._get_entry(m["receive_entry_id"])
            members.append({
                "resident_id": m["resident_id"],
                "give_entry_id": m["give_entry_id"],
                "receive_entry_id": m["receive_entry_id"],
                "give": None if not give else {
                    "product_id": give["product_id"], "batch_id": give["batch_id"],
                    "stall_id": give["stall_id"]},
                "receive": None if not recv else {
                    "product_id": recv["product_id"], "batch_id": recv["batch_id"],
                    "stall_id": recv["stall_id"], "from_resident": recv["resident_id"]},
                "decision": m["decision"], "decided_at": m["decided_at"]})
        return {"group_id": gid, "round_id": g["round_id"], "status": g["status"],
                "members": members, "created_at": g["created_at"],
                "updated_at": g["updated_at"]}

    def decide(self, gid, p):
        with self.lock:
            g = self.db.execute("SELECT * FROM groups WHERE group_id=?",
                                (gid,)).fetchone()
            if not g:
                return 404, {"error": f"查无交换组 {gid}"}
            resident = p["resident_id"]
            decision = p["decision"]
            if decision not in ("confirm", "reject"):
                return 400, {"error": "decision 须为 confirm 或 reject"}
            m = self.db.execute(
                "SELECT * FROM group_members WHERE group_id=? AND resident_id=?",
                (gid, resident)).fetchone()
            if not m:
                return 403, {"error": "该居民不在此交换组中", "group_id": gid}
            if g["status"] != "pending":
                if m["decision"] == decision:
                    return 200, {**self._group_view(gid), "idempotent": True,
                                 "note": "该安排已有定论，返回原结果"}
                return 409, {"error": "该安排已成交/作废，作废安排上的确认不转入新安排",
                             "group_id": gid, "status": g["status"]}
            if m["decision"] != "pending":
                if m["decision"] == decision:
                    return 200, {**self._group_view(gid), "idempotent": True}
                return 409, {"error": "该居民已作出决定，不能更改",
                             "group_id": gid, "decision": m["decision"]}
            ts = now_iso()
            self.db.execute(
                "UPDATE group_members SET decision=?,decided_at=? "
                "WHERE group_id=? AND resident_id=?",
                ("confirmed" if decision == "confirm" else "rejected",
                 ts, gid, resident))
            if decision == "reject":
                self._void_group(gid, resident)
            else:
                left = self.db.execute(
                    "SELECT COUNT(*) c FROM group_members WHERE group_id=? "
                    "AND decision='pending'", (gid,)).fetchone()["c"]
                if left == 0:
                    self._complete_group(gid)
            self._maybe_finish(g["round_id"])
            self.flush_outbox()
            return 200, {**self._group_view(gid),
                         "round_status": self._round(g["round_id"])["status"]}

    def _complete_group(self, gid):
        """全员确认 -> 成交：固定每件物品的领取人并签发凭据；成员未用的
        备选立即释放回普通寄售库存。"""
        g = self.db.execute("SELECT * FROM groups WHERE group_id=?", (gid,)).fetchone()
        rid = g["round_id"]
        ts = now_iso()
        self.db.execute("UPDATE groups SET status='completed',updated_at=? "
                        "WHERE group_id=?", (ts, gid))
        members = self.db.execute(
            "SELECT * FROM group_members WHERE group_id=?", (gid,)).fetchall()
        for m in members:
            self.db.execute(
                "UPDATE entries SET status='completed',hold_status='won',updated_at=? "
                "WHERE entry_id=?", (ts, m["give_entry_id"]))
        for m in members:
            recv = self._get_entry(m["receive_entry_id"])
            fields = {"round_id": rid, "group_id": gid,
                      "entry_id": recv["entry_id"],
                      "recipient_id": m["resident_id"],
                      "stall_id": recv["stall_id"], "batch_id": recv["batch_id"],
                      "product_id": recv["product_id"]}
            self.db.execute(
                "INSERT INTO vouchers(voucher_id,round_id,group_id,entry_id,"
                "recipient_id,stall_id,batch_id,product_id,token,status,created_at)"
                " VALUES(?,?,?,?,?,?,?,?,?, 'issued', ?)",
                (f"V-{recv['entry_id']}", rid, gid, recv["entry_id"],
                 m["resident_id"], recv["stall_id"], recv["batch_id"],
                 recv["product_id"], sign_token(fields), ts))
        for m in members:
            # 通知原摊位成交并固定领取人（可靠投递；居民持凭据也可直接领取）。
            give = self._get_entry(m["give_entry_id"])
            taker = self.db.execute(
                "SELECT resident_id FROM group_members WHERE group_id=? "
                "AND receive_entry_id=?", (gid, m["give_entry_id"])).fetchone()
            self.enqueue("won", give["stall_id"], {
                "hold_id": give["entry_id"], "round_id": rid, "group_id": gid,
                "recipient_id": taker["resident_id"]})
            # 已成交居民未用的备选恢复为普通寄售库存。
            for e in self.db.execute(
                    "SELECT entry_id FROM entries WHERE round_id=? AND resident_id=? "
                    "AND status='active'", (rid, m["resident_id"])).fetchall():
                self._release_entry(e["entry_id"])

    def _void_group(self, gid, rejecter):
        """有人拒绝 -> 该组作废：拒绝者退出本轮（全部报名释放），其他成员的
        交出报名回到可撮合池；作废安排上的确认不转入新安排。"""
        g = self.db.execute("SELECT * FROM groups WHERE group_id=?", (gid,)).fetchone()
        rid = g["round_id"]
        ts = now_iso()
        self.db.execute("UPDATE groups SET status='voided',updated_at=? "
                        "WHERE group_id=?", (ts, gid))
        members = self.db.execute(
            "SELECT * FROM group_members WHERE group_id=?", (gid,)).fetchall()
        for m in members:
            if m["resident_id"] == rejecter:
                continue
            self.db.execute(
                "UPDATE entries SET status='active',group_id=NULL,updated_at=? "
                "WHERE entry_id=?", (ts, m["give_entry_id"]))
        # 拒绝者退出本轮：其全部报名（含其他备选）释放。
        for e in self.db.execute(
                "SELECT entry_id,status FROM entries WHERE round_id=? AND resident_id=? "
                "AND status IN ('active','matched')", (rid, rejecter)).fetchall():
            self._release_entry(e["entry_id"])
        # 其他成员与原来没匹配上的居民重新参与撮合。
        self._run_matching(rid)

    # ---------- 交付回报（摊位为权威，迟到/重复幂等） ----------
    def delivery_report(self, p):
        with self.lock:
            event_id = p["event_id"]
            if self.db.execute("SELECT 1 FROM inbound_events WHERE event_id=?",
                               (event_id,)).fetchone():
                return 200, {"event_id": event_id, "applied": 0,
                             "note": "重复回报，幂等忽略"}
            self.db.execute(
                "INSERT INTO inbound_events(event_id,event_type,payload_json,"
                "created_at) VALUES(?, 'exchange_delivery', ?,?)",
                (event_id, json.dumps(p, ensure_ascii=False), now_iso()))
            entry = self._get_entry(p["entry_id"])
            if not entry:
                return 404, {"error": f"查无报名号 {p['entry_id']}"}
            ts = now_iso()
            self.db.execute(
                "UPDATE entries SET hold_status='delivered',updated_at=? "
                "WHERE entry_id=?", (ts, entry["entry_id"]))
            self.db.execute(
                "UPDATE vouchers SET status='delivered' WHERE entry_id=?",
                (entry["entry_id"],))
            return 200, {"event_id": event_id, "applied": 1,
                         "entry_id": entry["entry_id"]}

    # ---------- outbox（向摊位可靠投递留件/释放/成交通知） ----------
    def flush_outbox(self):
        ok_all = True
        for row in self.db.execute(
                "SELECT * FROM outbox WHERE status='pending' AND held=0 ORDER BY id"
        ).fetchall():
            payload = json.loads(row["payload_json"])
            url = self.stall_url(row["stall_id"])
            if not url:
                ok_all = False
                continue
            if row["event_type"] == "hold":
                path = "/exchange/holds"
            elif row["event_type"] == "release":
                path = f"/exchange/holds/{payload['hold_id']}/release"
            else:  # won
                path = f"/exchange/holds/{payload['hold_id']}/won"
            status, body = http_post(url, path, payload, timeout=3)
            self.db.execute("UPDATE outbox SET attempts=attempts+1 WHERE id=?",
                            (row["id"],))
            if status is not None and status < 500:
                self.db.execute("UPDATE outbox SET status='sent' WHERE id=?",
                                (row["id"],))
                if row["event_type"] == "hold":
                    self._apply_hold_result(payload["hold_id"], status, body)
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
    def round_view(self, rid):
        rnd = self._round(rid)
        if not rnd:
            return None
        entries = [self._entry_view(e) for e in self.db.execute(
            "SELECT * FROM entries WHERE round_id=? ORDER BY entry_id",
            (rid,)).fetchall()]
        groups = [self._group_view(g["group_id"]) for g in self.db.execute(
            "SELECT group_id FROM groups WHERE round_id=? ORDER BY seq",
            (rid,)).fetchall()]
        return {"round_id": rid, "status": rnd["status"],
                "max_residents": rnd["max_residents"],
                "created_at": rnd["created_at"], "closed_at": rnd["closed_at"],
                "finished_at": rnd["finished_at"],
                "entries": entries, "groups": groups,
                "unmatched_active": [e["entry_id"] for e in entries
                                     if e["status"] == "active"]}

    def get_round(self, rid):
        with self.lock:
            v = self.round_view(rid)
            return (200, v) if v else (404, {"error": f"查无轮次 {rid}"})

    def rounds_list(self):
        rows = self.db.execute(
            "SELECT round_id,status,max_residents,created_at,closed_at,finished_at "
            "FROM rounds ORDER BY created_at").fetchall()
        return 200, [dict(r) for r in rows]

    def get_entry(self, entry_id):
        with self.lock:
            e = self._get_entry(entry_id)
            return (200, self._entry_view(e)) if e else (
                404, {"error": f"查无报名号 {entry_id}"})

    def get_group(self, gid):
        with self.lock:
            v = self._group_view(gid)
            return (200, v) if v else (404, {"error": f"查无交换组 {gid}"})

    def resident_view(self, rid, resident_id):
        with self.lock:
            if not self._round(rid):
                return 404, {"error": f"查无轮次 {rid}"}
            entries = [self._entry_view(e) for e in self.db.execute(
                "SELECT * FROM entries WHERE round_id=? AND resident_id=? "
                "ORDER BY entry_id", (rid, resident_id)).fetchall()]
            current = None
            for g in self.db.execute(
                    "SELECT g.group_id FROM groups g JOIN group_members m "
                    "ON g.group_id=m.group_id WHERE g.round_id=? AND m.resident_id=? "
                    "AND g.status IN ('pending','completed') "
                    "ORDER BY g.seq DESC LIMIT 1", (rid, resident_id)).fetchall():
                current = self._group_view(g["group_id"])
            my_decision = None
            if current:
                row = self.db.execute(
                    "SELECT decision FROM group_members WHERE group_id=? "
                    "AND resident_id=?", (current["group_id"], resident_id)).fetchone()
                my_decision = row["decision"] if row else None
                current["my_decision"] = my_decision
            vouchers = [dict(v) for v in self.db.execute(
                "SELECT voucher_id,round_id,group_id,entry_id,stall_id,batch_id,"
                "product_id,token,status,created_at FROM vouchers "
                "WHERE round_id=? AND recipient_id=? "
                "ORDER BY voucher_id", (rid, resident_id)).fetchall()]
            return 200, {"round_id": rid, "resident_id": resident_id,
                         "entries": entries, "current_group": current,
                         "vouchers": vouchers}

    def state_payload(self):
        pending = self.db.execute(
            "SELECT COUNT(*) c FROM outbox WHERE status='pending'").fetchone()["c"]
        return {"service_id": self.meta_get("service_id"),
                "stalls": [dict(r) for r in self.db.execute(
                    "SELECT * FROM stalls ORDER BY stall_id").fetchall()],
                "rounds": json.loads(json.dumps(self.rounds_list()[1])),
                "outbox_pending": pending}


def _reconcile_loop(exchange: "Exchange"):
    """恢复通信后继续投递留件/释放/成交通知。"""
    while True:
        time.sleep(1.0)
        try:
            with exchange.lock:
                exchange.flush_outbox()
        except Exception:  # noqa: BLE001
            pass


class Handler(BaseHTTPRequestHandler):
    server_version = "MarketExchange/1.0"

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
        x: Exchange = self.server.exchange
        parts = [p for p in urlparse(self.path).path.split("/") if p]
        try:
            if self.path == "/health":
                self._send(200, {"ok": True, "service": x.meta_get("service_id")})
            elif self.path == "/state":
                with x.lock:
                    self._send(200, x.state_payload())
            elif self.path == "/rounds":
                with x.lock:
                    st, body = x.rounds_list()
                self._send(st, body)
            elif len(parts) == 2 and parts[0] == "rounds":
                with x.lock:
                    st, body = x.get_round(parts[1])
                self._send(st, body)
            elif len(parts) == 3 and parts[0] == "rounds" and parts[2] == "entries":
                q = parse_qs(urlparse(self.path).query)
                with x.lock:
                    rnd = x.round_view(parts[1])
                if not rnd:
                    self._send(404, {"error": f"查无轮次 {parts[1]}"})
                    return
                es = rnd["entries"]
                if q.get("resident_id"):
                    es = [e for e in es if e["resident_id"] == q["resident_id"][0]]
                self._send(200, {"round_id": parts[1], "entries": es})
            elif len(parts) == 4 and parts[0] == "rounds" and parts[2] == "residents":
                with x.lock:
                    st, body = x.resident_view(parts[1], parts[3])
                self._send(st, body)
            elif len(parts) == 2 and parts[0] == "entries":
                with x.lock:
                    st, body = x.get_entry(parts[1])
                self._send(st, body)
            elif len(parts) == 2 and parts[0] == "groups":
                with x.lock:
                    st, body = x.get_group(parts[1])
                self._send(st, body)
            elif len(parts) == 2 and parts[0] == "vouchers":
                with x.lock:
                    v = x.db.execute("SELECT * FROM vouchers WHERE voucher_id=?",
                                     (parts[1],)).fetchone()
                self._send(200, dict(v)) if v else self._send(
                    404, {"error": f"查无凭据 {parts[1]}"})
            else:
                self._send(404, {"error": "unknown path"})
        except Exception as e:  # noqa: BLE001
            self._send(500, {"error": str(e)})

    def do_POST(self):
        x: Exchange = self.server.exchange
        p = self._body()
        parts = [s for s in self.path.split("/") if s]
        try:
            with x.lock:
                if self.path == "/admin/init":
                    st, body = x.admin_init(p)
                elif self.path == "/admin/stalls":
                    st, body = x.register_stalls(p)
                elif self.path == "/admin/hold":
                    st, body = x.admin_hold(p)
                elif self.path == "/rounds":
                    st, body = x.create_round(p)
                elif len(parts) == 3 and parts[0] == "rounds" and parts[2] == "entries":
                    st, body = x.register_entry(parts[1], p)
                elif len(parts) == 3 and parts[0] == "rounds" and parts[2] == "close":
                    st, body = x.close_round(parts[1])
                elif len(parts) == 3 and parts[0] == "entries" and parts[2] == "wishlist":
                    st, body = x.set_wishlist(parts[1], p)
                elif len(parts) == 3 and parts[0] == "entries" and parts[2] == "withdraw":
                    st, body = x.withdraw_entry(parts[1])
                elif len(parts) == 3 and parts[0] == "entries" and parts[2] == "sync":
                    st, body = x.sync_entry(parts[1])
                elif len(parts) == 3 and parts[0] == "groups" and parts[2] == "decide":
                    st, body = x.decide(parts[1], p)
                elif self.path == "/reports/exchange_delivery":
                    st, body = x.delivery_report(p)
                elif self.path == "/sync/flush":
                    st, body = x.sync_flush(p)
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
    srv.exchange = Exchange(args.db)
    threading.Thread(target=_reconcile_loop, args=(srv.exchange,),
                     daemon=True).start()
    print(f"exchange service on http://127.0.0.1:{args.port} db={args.db}", flush=True)
    srv.serve_forever()


if __name__ == "__main__":
    main()
