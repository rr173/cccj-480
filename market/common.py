"""公共工具：配置、数据库、找零求解器、HTTP 客户端、令牌签名。

全部使用标准库。金额与面额均为整数（元），避免浮点误差。
"""
from __future__ import annotations

import hmac
import hashlib
import json
import os
import sqlite3
import urllib.error
import urllib.request
from datetime import datetime, timezone
from typing import Dict, Optional, Tuple

# 共享密钥：会计台与终端之间用于交接令牌签名（教学模拟用途）。
SHARED_SECRET = b"market-cash-teaching-secret"

# 整数面额集合（人民币元教学面额）。
DENOMS = [100, 50, 20, 10, 5, 1]


def now_iso() -> str:
    """UTC ISO 时间戳，作为统一的事件顺序依据。"""
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def open_db(path: str) -> sqlite3.Connection:
    """打开 SQLite：WAL 模式、外键开启、行工厂返回字典。"""
    os.makedirs(os.path.dirname(path), exist_ok=True)
    conn = sqlite3.connect(path, timeout=15, isolation_level=None,
                           check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA foreign_keys=ON")
    conn.execute("PRAGMA busy_timeout=15000")
    return conn


def drawer_value(drawer: Dict[int, int]) -> int:
    """币匣总面额价值。"""
    return sum(denom * count for denom, count in drawer.items())


def find_change(amount: int, available: Dict[int, int],
                reserves: Dict[int, int]) -> Optional[Dict[int, int]]:
    """在保持最低找零储备的前提下，求解 amount 的合法面额组合。

    - available：当前各面额可用张数；reserves：各面额必须保留的最低张数。
    - 可动用的张数 = available[d] - reserves[d]，不能为负。
    - 精确凑出 amount 才成交；找不出返回 None。
    使用带失败记忆化的深度优先搜索（面额从大到小）。
    """
    if amount < 0:
        return None
    if amount == 0:
        return {}
    spendable: Dict[int, int] = {}
    for d in DENOMS:
        limit = available.get(d, 0) - reserves.get(d, 0)
        if limit < 0:
            return None  # 储备本身已被破坏，状态不合法
        if limit > 0:
            spendable[d] = limit

    memo: set[Tuple[int, int]] = set()

    def dfs(idx: int, remain: int) -> Optional[Dict[int, int]]:
        if remain == 0:
            return {}
        if idx >= len(DENOMS):
            return None
        denom = DENOMS[idx]
        key = (idx, remain)
        if key in memo:
            return None
        max_take = min(spendable.get(denom, 0), remain // denom)
        for take in range(max_take, -1, -1):
            rest = dfs(idx + 1, remain - take * denom)
            if rest is not None:
                if take:
                    rest[denom] = take
                return rest
        memo.add(key)
        return None

    return dfs(0, amount)


def http_post(base_url: str, path: str, payload: dict, timeout: float = 5.0):
    """发起 POST JSON 请求，返回 (status_code, json_body)。网络失败返回 (None, error)。"""
    data = json.dumps(payload).encode("utf-8")
    req = urllib.request.Request(
        base_url + path, data=data,
        headers={"Content-Type": "application/json"}, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read().decode("utf-8"))
        except Exception:
            return e.code, {"error": "http_error"}
    except (urllib.error.URLError, OSError, TimeoutError) as e:
        return None, {"error": f"unreachable: {e}"}


def http_get(base_url: str, path: str, timeout: float = 5.0):
    """发起 GET 请求，返回 (status_code, json_body)。网络失败返回 (None, error)。"""
    req = urllib.request.Request(base_url + path, method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        return e.code, {"error": "http_error"}
    except (urllib.error.URLError, OSError, TimeoutError) as e:
        return None, {"error": f"unreachable: {e}"}


def sign_token(fields: dict) -> str:
    """对交接关键字段做 HMAC-SHA256 签名，返回 hex。"""
    raw = json.dumps(fields, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hmac.new(SHARED_SECRET, raw, hashlib.sha256).hexdigest()


def verify_token(fields: dict, token: str) -> bool:
    """校验交接令牌签名。"""
    return hmac.compare_digest(sign_token(fields), token)
