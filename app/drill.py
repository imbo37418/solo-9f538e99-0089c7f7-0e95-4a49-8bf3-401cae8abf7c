#!/usr/bin/env python3
"""源库写满恢复演练 —— 不依赖 Flask 的核心逻辑（仅用标准库，可独立自测）。

设计要点
--------
- 页限：``PRAGMA max_page_count`` 是**连接级**且不持久化，因此本模块把值班员
  设置的页限持久化到独立的演练库 ``drill.db``，并在每个源库写连接打开时重新应用。
- 约束范围：SQLite 对"主库 + WAL"的逻辑总页数计费，WAL 增长到顶同样抛
  ``SQLITE_FULL``，故无需手工 checkpoint 即可确定性写满。
- 待补队列：投递遇 ``SQLITE_FULL`` 时整条告警留作待补，持久化在 ``drill.db``，
  按自增 ``seq`` 严格 FIFO；补写从队首开始，队首仍写不进就停止，其余继续待补。
- 幂等/去重：源库内 ``delivered_ids`` 与告警行在**同一事务**提交，提交成功才算
  已入库、每个投递号只入库一次；同号同内容重投返回原投递当前状态，同号异内容冲突。
- 重启续补：页限、待补与历史投递均落盘；补写中断（含进程崩溃）后重开仍可接着办。

线程模型：Flask 内置服务器多线程，所有改变演练状态的操作（投递/补写/设页限）
统一由 ``STATE_LOCK`` 串行化；SQLite 连接均为短连接（appender 长连接在 app.py 内）。
"""
import os
import sqlite3
import threading
import time

# ---------------------------------------------------------------- 常量与路径

_BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(_BASE_DIR, "data"))
SRC_DIR = os.path.join(DATA_DIR, "source")
DRILL_DIR = os.path.join(DATA_DIR, "drill")
SRC_DB = os.path.join(SRC_DIR, "alarms.db")
DRILL_DB = os.path.join(DRILL_DIR, "drill.db")

LEVELS = ("INFO", "WARN", "CRITICAL")
MAX_PAGE_LIMIT = 1073741823          # SQLite 页面数硬上限
MAX_MESSAGE_LEN = 2000
MAX_FIELD_LEN = 128
_RECENT_LIMIT = 100

STATE_LOCK = threading.RLock()

# 运行期可变状态（真值仍以 drill.db / 源库为准，这里仅做缓存与计数）
_state = {
    "src_db": SRC_DB,
    "drill_db": DRILL_DB,
    "max_pages": 0,                # 0 = 不限
    "appender_total": 0,           # 自动追加尝试次数
    "appender_blocked": 0,         # 因 SQLITE_FULL 被挡住的次数
    "appender_last_full_ts": None,
    "replay_running": False,
}


# ---------------------------------------------------------------- 异常

class DrillError(Exception):
    """演练逻辑异常基类，带建议 HTTP 状态码。"""
    http_status = 400


class DrillValidationError(DrillError):
    http_status = 400


class DrillConflictError(DrillError):
    http_status = 409


class DrillFullError(DrillError):
    """源库写满（SQLITE_FULL），调用方应把告警留作待补。"""
    http_status = 507


# ---------------------------------------------------------------- 基础工具

def _is_full_error(e):
    return (getattr(e, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL
            or "database or disk is full" in str(e))


def _connect(path):
    conn = sqlite3.connect(path, timeout=30)
    conn.execute("PRAGMA busy_timeout=30000")
    conn.row_factory = sqlite3.Row
    return conn


def connect_source(apply_limit=True):
    """打开源库连接；写连接自动应用当前页限（连接级 pragma）。"""
    conn = _connect(_state["src_db"])
    if apply_limit and _state["max_pages"]:
        conn.execute(f"PRAGMA max_page_count={int(_state['max_pages'])}")
    return conn


def _connect_drill():
    return _connect(_state["drill_db"])


def current_max_pages():
    return int(_state["max_pages"])


# ---------------------------------------------------------------- 初始化

def init_source_schema(src_db=None):
    """建源库表（含幂等去重表 delivered_ids），返回源库路径。"""
    if src_db:
        _state["src_db"] = src_db
    os.makedirs(os.path.dirname(_state["src_db"]), exist_ok=True)
    conn = _connect(_state["src_db"])
    try:
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS alarms("
            "id INTEGER PRIMARY KEY AUTOINCREMENT,"
            "device_id TEXT NOT NULL,"
            "ts INTEGER NOT NULL,"
            "level TEXT NOT NULL,"
            "message TEXT NOT NULL)")
        # 投递号去重表：与告警行同事务写入，保证每号只入库一次
        conn.execute(
            "CREATE TABLE IF NOT EXISTS delivered_ids("
            "delivery_id TEXT PRIMARY KEY)")
        conn.commit()
    finally:
        conn.close()
    return _state["src_db"]


def init_drill(drill_db=None):
    """建演练库并从盘上恢复页限（重启后续练）。"""
    if drill_db:
        _state["drill_db"] = drill_db
    os.makedirs(os.path.dirname(_state["drill_db"]), exist_ok=True)
    conn = _connect_drill()
    try:
        conn.execute(
            "CREATE TABLE IF NOT EXISTS kv("
            "k TEXT PRIMARY KEY, v TEXT NOT NULL)")
        conn.execute(
            "CREATE TABLE IF NOT EXISTS deliveries("
            "seq INTEGER PRIMARY KEY AUTOINCREMENT,"   # 受理顺序，FIFO 依据
            "delivery_id TEXT NOT NULL UNIQUE,"
            "device_id TEXT NOT NULL,"
            "level TEXT NOT NULL,"
            "message TEXT NOT NULL,"
            "status TEXT NOT NULL,"                    # pending / stored
            "alarm_id INTEGER,"
            "stored_ts INTEGER,"
            "last_error TEXT,"
            "created_ts INTEGER NOT NULL)")
        conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_deliveries_status "
            "ON deliveries(status, seq)")
        conn.commit()
        row = conn.execute("SELECT v FROM kv WHERE k='max_pages'").fetchone()
        _state["max_pages"] = int(row[0]) if row else 0
    finally:
        conn.close()


def init(src_db=None, drill_db=None):
    init_source_schema(src_db)
    init_drill(drill_db)


# ---------------------------------------------------------------- 源库写入

def _store_in_source(delivery_id, device_id, level, message, ts):
    """把一条告警原子写入源库（alarms + delivered_ids 同事务）。

    成功返回新告警 id；源库写满抛 :class:`DrillFullError`（事务已回滚，
    整笔告警不落库）；其余 SQLite 错误原样上抛。
    """
    conn = connect_source(apply_limit=True)
    try:
        conn.execute("BEGIN IMMEDIATE")
        cur = conn.execute(
            "INSERT INTO alarms(device_id,ts,level,message) "
            "VALUES(?,?,?,?)", (device_id, ts, level, message))
        alarm_id = cur.lastrowid
        conn.execute(
            "INSERT INTO delivered_ids(delivery_id) VALUES(?)",
            (delivery_id,))
        conn.commit()
        return alarm_id
    except sqlite3.OperationalError as e:
        conn.rollback()
        if _is_full_error(e):
            raise DrillFullError(str(e))
        raise
    except sqlite3.IntegrityError:
        # delivered_ids 唯一冲突：该号已入库（崩溃恢复等极端场景），交由上层对账
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def _find_alarm_id(delivery_id, device_id, level, message):
    """崩溃恢复对账：源库已含该投递号时，按内容定位对应告警行 id。"""
    conn = connect_source(apply_limit=False)
    try:
        marked = conn.execute(
            "SELECT 1 FROM delivered_ids WHERE delivery_id=?",
            (delivery_id,)).fetchone()
        if marked is None:
            return None
        row = conn.execute(
            "SELECT id FROM alarms WHERE device_id=? AND level=? "
            "AND message=? ORDER BY id DESC LIMIT 1",
            (device_id, level, message)).fetchone()
        return row[0] if row else None
    finally:
        conn.close()


# ---------------------------------------------------------------- 校验

def _validate_payload(delivery_id, device_id, level, message):
    def need_str(name, v, maxlen):
        if not isinstance(v, str):
            raise DrillValidationError(f"{name} 必须是字符串")
        if not v.strip():
            raise DrillValidationError(f"{name} 不能为空")
        if len(v) > maxlen:
            raise DrillValidationError(f"{name} 长度不能超过 {maxlen}")

    need_str("投递号", delivery_id, MAX_FIELD_LEN)
    need_str("设备号", device_id, MAX_FIELD_LEN)
    need_str("正文", message, MAX_MESSAGE_LEN)
    if not isinstance(level, str) or level not in LEVELS:
        raise DrillValidationError(
            f"级别必须是 {', '.join(LEVELS)} 之一")
    return delivery_id.strip(), device_id.strip(), level, message


def _same_content(row, device_id, level, message):
    return (row["device_id"] == device_id and row["level"] == level
            and row["message"] == message)


# ---------------------------------------------------------------- 投递

def deliver(delivery_id, device_id, level, message):
    """网页投递一条告警。

    返回 ``(http_status, record)``：
      - 200 直接入库 / 同号同内容重投（原已 stored）；
      - 202 写满留作待补，或同号同内容重投（原仍 pending）；
      - 409 同号异内容冲突。
    新投递写不进时追加到待补队列**末尾**（seq 自增保证 FIFO）。
    """
    delivery_id, device_id, level, message = _validate_payload(
        delivery_id, device_id, level, message)
    ts = int(time.time())
    with STATE_LOCK:
        dconn = _connect_drill()
        try:
            existing = dconn.execute(
                "SELECT * FROM deliveries WHERE delivery_id=?",
                (delivery_id,)).fetchone()
            if existing is not None:
                rec = dict(existing)
                if not _same_content(rec, device_id, level, message):
                    raise DrillConflictError(
                        f"投递号 {delivery_id} 已存在但内容不一致"
                        "（设备号/级别/正文不同），拒绝覆盖")
                # 同号同内容：原样返回该投递的当前状态，不重复入库
                return 200 if rec["status"] == "stored" else 202, rec

            # 先落待补底账，确立受理顺序（即便随后源库写失败也不丢单）
            cur = dconn.execute(
                "INSERT INTO deliveries(delivery_id,device_id,level,message,"
                "status,last_error,created_ts) VALUES(?,?,?,?,'pending',?,?)",
                (delivery_id, device_id, level, message, None, ts))
            seq = cur.lastrowid
            dconn.commit()
        finally:
            dconn.close()

        try:
            alarm_id = _store_in_source(
                delivery_id, device_id, level, message, ts)
        except DrillFullError as e:
            # 整条告警留作待补，排在队尾；记录原因便于页面展示
            dconn = _connect_drill()
            try:
                dconn.execute(
                    "UPDATE deliveries SET last_error=? WHERE seq=?",
                    (f"SQLITE_FULL: {e}", seq))
                dconn.commit()
                rec = dconn.execute(
                    "SELECT * FROM deliveries WHERE seq=?",
                    (seq,)).fetchone()
            finally:
                dconn.close()
            return 202, dict(rec)

        # 源库已提交，才标记为已入库
        dconn = _connect_drill()
        try:
            dconn.execute(
                "UPDATE deliveries SET status='stored', alarm_id=?, "
                "stored_ts=?, last_error=NULL WHERE seq=?",
                (alarm_id, ts, seq))
            dconn.commit()
            rec = dconn.execute(
                "SELECT * FROM deliveries WHERE seq=?", (seq,)).fetchone()
        finally:
            dconn.close()
        return 200, dict(rec)


# ---------------------------------------------------------------- 补写

def replay():
    """按受理顺序补写待补告警。

    从队首（seq 最小）逐条尝试入库：成功则转 stored 并继续；队首仍写不进
    （SQLITE_FULL）立即停止，余下告警保持待补。返回补写过程摘要。
    """
    with STATE_LOCK:
        if _state["replay_running"]:
            return {"ok": False, "error": "已有补写在进行中",
                    "replayed": 0, "remaining": None, "stopped": True}
        _state["replay_running"] = True
        replayed = 0
        stop_reason = None
        try:
            dconn = _connect_drill()
            try:
                pending = [dict(r) for r in dconn.execute(
                    "SELECT * FROM deliveries WHERE status='pending' "
                    "ORDER BY seq ASC").fetchall()]
            finally:
                dconn.close()

            for rec in pending:
                try:
                    alarm_id = _store_in_source(
                        rec["delivery_id"], rec["device_id"],
                        rec["level"], rec["message"], int(time.time()))
                except DrillFullError as e:
                    stop_reason = ("队首告警仍写不进（SQLITE_FULL），"
                                   f"停止补写：{e}")
                    break
                except sqlite3.IntegrityError:
                    # 极端恢复（源库已提交、底账未及转 stored 即崩溃）：对账补登
                    alarm_id = _find_alarm_id(
                        rec["delivery_id"], rec["device_id"],
                        rec["level"], rec["message"])

                dconn = _connect_drill()
                try:
                    dconn.execute(
                        "UPDATE deliveries SET status='stored', alarm_id=?, "
                        "stored_ts=?, last_error=NULL WHERE seq=?",
                        (alarm_id, int(time.time()), rec["seq"]))
                    dconn.commit()
                finally:
                    dconn.close()
                replayed += 1

            dconn = _connect_drill()
            try:
                remaining = dconn.execute(
                    "SELECT COUNT(*) FROM deliveries WHERE status='pending'"
                ).fetchone()[0]
            finally:
                dconn.close()
            return {
                "ok": stop_reason is None,
                "replayed": replayed,
                "remaining": remaining,
                "stopped": stop_reason is not None,
                "reason": stop_reason,
            }
        finally:
            _state["replay_running"] = False


# ---------------------------------------------------------------- 页限

def source_page_count():
    conn = connect_source(apply_limit=False)
    try:
        return int(conn.execute("PRAGMA page_count").fetchone()[0])
    finally:
        conn.close()


def set_max_pages(raw):
    """设置源库页限（0=不限）。低于当前页数会被 SQLite 钳制，故显式拒绝。"""
    try:
        value = int(raw)
    except (TypeError, ValueError):
        raise DrillValidationError("页限必须是整数")
    if value < 0 or value > MAX_PAGE_LIMIT:
        raise DrillValidationError(
            f"页限须在 0..{MAX_PAGE_LIMIT} 之间（0=不限）")

    current = source_page_count()
    if value != 0 and value < current:
        raise DrillValidationError(
            f"页限 {value} 小于当前页数 {current}，SQLite 会自动抬高到当前页，"
            "请设置不小于当前页数的值（填 0 可取消限制）")

    with STATE_LOCK:
        conn = _connect_drill()
        try:
            conn.execute(
                "INSERT INTO kv(k,v) VALUES('max_pages',?) "
                "ON CONFLICT(k) DO UPDATE SET v=excluded.v", (str(value),))
            conn.commit()
        finally:
            conn.close()
        _state["max_pages"] = value
    return {"max_pages": value, "current_pages": current}


# ---------------------------------------------------------------- 自动追加钩子（app.py 调用）

def note_append(blocked, error=None):
    """记录后台自动追加的成功/被挡计数；自动追加同样受页限约束。"""
    with STATE_LOCK:
        _state["appender_total"] += 1
        if blocked:
            _state["appender_blocked"] += 1
            _state["appender_last_full_ts"] = int(time.time())


def reset_appender_counters():
    with STATE_LOCK:
        _state["appender_total"] = 0
        _state["appender_blocked"] = 0
        _state["appender_last_full_ts"] = None


# ---------------------------------------------------------------- 状态查询

def status():
    """演练页全量状态：页限、待补队列、历史投递、自动追加与源库页数。"""
    with STATE_LOCK:
        dconn = _connect_drill()
        try:
            pending = [dict(r) for r in dconn.execute(
                "SELECT * FROM deliveries WHERE status='pending' "
                "ORDER BY seq ASC").fetchall()]
            recent = [dict(r) for r in dconn.execute(
                "SELECT * FROM deliveries ORDER BY seq DESC "
                f"LIMIT {_RECENT_LIMIT}").fetchall()]
            stored_total = dconn.execute(
                "SELECT COUNT(*) FROM deliveries WHERE status='stored'"
            ).fetchone()[0]
            pending_total = len(pending)
        finally:
            dconn.close()

        current_pages = source_page_count()
        max_pages = int(_state["max_pages"])
        return {
            "max_pages": max_pages,
            "max_pages_unlimited": max_pages == 0,
            "current_pages": current_pages,
            "pages_remaining": (max_pages - current_pages) if max_pages else None,
            "pending_count": pending_total,
            "stored_total": stored_total,
            "pending": pending,
            "recent": recent,
            "appender": {
                "total": _state["appender_total"],
                "blocked": _state["appender_blocked"],
                "last_full_ts": _state["appender_last_full_ts"],
            },
            "replay_running": _state["replay_running"],
            "levels": list(LEVELS),
            "time": int(time.time()),
        }
