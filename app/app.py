#!/usr/bin/env python3
"""设备告警库索引试验台（Flask + SQLite）

- 源库：WAL 模式，内置 alarms 告警表，后台线程持续追加告警
- 试验：开场一致性快照 -> 基准组(无新索引)与各索引组从同一已提交数据起步
        -> 隔离库中建真实索引，执行同一固定交错查询/插入序列并提交插入
        -> 逐条查询结果与基准比对；超最大页数的组报失败并清理副本，其余照跑
- 页面：执行计划、索引占用页数、读写耗时、源 WAL 大小、试验文件总字节峰值
"""
import os
import shutil
import sqlite3
import threading
import time
import uuid

from flask import Flask, jsonify, render_template, request

import drill
from drill import (DrillConflictError, DrillError, DrillFullError,
                   DrillValidationError)

BASE_DIR = os.path.dirname(os.path.abspath(__file__))
DATA_DIR = os.environ.get("DATA_DIR", os.path.join(BASE_DIR, "data"))
SRC_DIR = os.path.join(DATA_DIR, "source")
EXP_ROOT = os.path.join(DATA_DIR, "experiments")
SRC_DB = os.path.join(SRC_DIR, "alarms.db")

LEVELS = ["INFO", "WARN", "CRITICAL"]
SEED_ROWS = 20000
APPEND_INTERVAL = 0.5  # 源库追加间隔（秒）
MAX_PAGE_LIMIT = 1073741823  # SQLite 页面数上限

# 组定义：baseline 为无新增索引的基准，其余为可选索引组
GROUP_DEFS = {
    "baseline": {"title": "基准（无新增索引）", "indexes": []},
    "device": {"title": "(设备号, 时间) 索引", "indexes": [
        ("idx_exp_device_ts",
         "CREATE INDEX idx_exp_device_ts ON alarms(device_id, ts)")]},
    "level": {"title": "(告警级别, 时间) 索引", "indexes": [
        ("idx_exp_level_ts",
         "CREATE INDEX idx_exp_level_ts ON alarms(level, ts)")]},
    "both": {"title": "两索引并存", "indexes": [
        ("idx_exp_device_ts",
         "CREATE INDEX idx_exp_device_ts ON alarms(device_id, ts)"),
        ("idx_exp_level_ts",
         "CREATE INDEX idx_exp_level_ts ON alarms(level, ts)")]},
}
OPTIONAL_GROUPS = ["device", "level", "both"]

app = Flask(__name__)
STATE_LOCK = threading.Lock()
EXP = None               # 当前试验状态（单试验，进行中禁止新开）
BASELINE_RESULTS = {}    # 基准各查询结果（可能较大，不随状态接口下发）


# ---------------------------------------------------------------- 基础工具

def _connect(path):
    conn = sqlite3.connect(path, timeout=30)
    conn.execute("PRAGMA busy_timeout=30000")
    return conn


def _connect_source():
    """源库连接统一走演练模块：自动应用当前页限（连接级 pragma）。"""
    return drill.connect_source(apply_limit=True)


def _fsize(path):
    try:
        return os.path.getsize(path)
    except OSError:
        return 0


def _wal_size():
    return _fsize(SRC_DB + "-wal")


def _dir_bytes(d):
    total = 0
    for root, _dirs, files in os.walk(d):
        for f in files:
            total += _fsize(os.path.join(root, f))
    return total


def _update_peak(exp):
    now = _dir_bytes(exp["dir"])
    exp["bytes_now"] = now
    if now > exp["peak_bytes"]:
        exp["peak_bytes"] = now


def _cleanup_files(path):
    for suffix in ("", "-wal", "-shm", "-journal"):
        try:
            os.remove(path + suffix)
        except FileNotFoundError:
            pass


def _is_full_error(e):
    return (getattr(e, "sqlite_errorcode", None) == sqlite3.SQLITE_FULL
            or "database or disk is full" in str(e))


# ---------------------------------------------------------------- 源库

def _seed(conn):
    """确定性种子数据：50 台设备、3 个级别、时间跨度约 30 天。"""
    now = int(time.time())
    span = 30 * 86400
    rows = [(f"dev-{(i * 37) % 50:03d}",
             now - (i * 7919) % span,
             LEVELS[(i * 13) % 3],
             f"seed alarm {i}") for i in range(SEED_ROWS)]
    conn.executemany(
        "INSERT INTO alarms(device_id,ts,level,message) VALUES(?,?,?,?)", rows)


def _init_source():
    os.makedirs(SRC_DIR, exist_ok=True)
    os.makedirs(EXP_ROOT, exist_ok=True)
    # 演练模块负责建源库表（含投递去重表 delivered_ids）并从盘上恢复页限
    drill.init(src_db=SRC_DB,
               drill_db=os.path.join(DATA_DIR, "drill", "drill.db"))
    conn = _connect_source()
    try:
        if conn.execute("SELECT COUNT(*) FROM alarms").fetchone()[0] == 0:
            _seed(conn)
        conn.commit()
    finally:
        conn.close()


def _appender():
    """后台线程：源库照常追加告警（暂停期间也在写），同样受页限约束。

    持有长连接写入，WAL 随追加持续累积，便于演示手动 WAL 截断。
    撞 SQLITE_FULL 时该轮不写入、计数并保留连接，下轮重试（页限放宽后自愈）；
    其它错误则关闭连接重建。长连接每轮重新应用页限，以跟进值班员的调整。
    """
    n = 0
    conn = None
    while True:
        blocked = False
        try:
            if conn is None:
                conn = _connect_source()
            limit = drill.current_max_pages()
            conn.execute(
                f"PRAGMA max_page_count={limit if limit else 1073741823}")
            conn.execute(
                "INSERT INTO alarms(device_id,ts,level,message) "
                "VALUES(?,?,?,?)",
                (f"dev-{n % 50:03d}", int(time.time()),
                 LEVELS[n % 3], f"live-{n}"))
            conn.commit()
        except sqlite3.OperationalError as e:
            if _is_full_error(e):
                # 写满：本轮自动追加被挡住，连接仍可用，下轮重试
                try:
                    conn.rollback()
                except sqlite3.Error:
                    pass
                blocked = True
            else:
                try:
                    if conn is not None:
                        conn.close()
                except sqlite3.Error:
                    pass
                conn = None
        drill.note_append(blocked)
        n += 1
        time.sleep(APPEND_INTERVAL)


def _source_stats():
    conn = _connect_source()
    try:
        cnt = conn.execute("SELECT COUNT(*) FROM alarms").fetchone()[0]
        jm = conn.execute("PRAGMA journal_mode").fetchone()[0]
        pc = conn.execute("PRAGMA page_count").fetchone()[0]
        ps = conn.execute("PRAGMA page_size").fetchone()[0]
    finally:
        conn.close()
    max_pages = drill.current_max_pages()
    return {"alarms": cnt, "journal_mode": jm, "page_count": pc,
            "page_size": ps, "max_pages": max_pages,
            "max_pages_unlimited": max_pages == 0,
            "pages_remaining": (max_pages - pc) if max_pages else None,
            "db_bytes": _fsize(SRC_DB),
            "wal_bytes": _wal_size(), "time": int(time.time())}


# ---------------------------------------------------------------- 固定序列

def _build_sequence(min_ts, max_ts):
    """固定的交错查询/插入序列；参数只依赖开场快照，各组完全一致。"""
    t2 = max_ts
    t1 = max_ts - 7 * 86400
    base = max_ts + 60

    def batch(b, n=150):
        return [(f"dev-{(i + b * 7) % 50:03d}", base + b * 1000 + i * 3,
                 LEVELS[(i + b) % 3], f"exp-b{b}-{i}") for i in range(n)]

    return [
        {"kind": "query", "name": "Q1 设备+时间计数",
         "sql": "SELECT COUNT(*) FROM alarms "
                "WHERE device_id=? AND ts BETWEEN ? AND ?",
         "params": ("dev-013", t1, t2)},
        {"kind": "insert", "name": "I1 插入批次#1(150行)", "rows": batch(1)},
        {"kind": "query", "name": "Q2 设备+时间明细",
         "sql": "SELECT id,device_id,ts,level,message FROM alarms "
                "WHERE device_id=? AND ts BETWEEN ? AND ? "
                "ORDER BY ts DESC LIMIT 100",
         "params": ("dev-007", t1, t2)},
        {"kind": "query", "name": "Q3 级别+时间计数",
         "sql": "SELECT COUNT(*) FROM alarms "
                "WHERE level=? AND ts BETWEEN ? AND ?",
         "params": ("CRITICAL", t1, t2)},
        {"kind": "insert", "name": "I2 插入批次#2(150行)", "rows": batch(2)},
        {"kind": "query", "name": "Q4 级别+时间明细",
         "sql": "SELECT id,device_id,ts,level,message FROM alarms "
                "WHERE level=? AND ts BETWEEN ? AND ? ORDER BY ts LIMIT 50",
         "params": ("WARN", t1, t2)},
        {"kind": "query", "name": "Q5 设备+级别+时间计数",
         "sql": "SELECT COUNT(*) FROM alarms "
                "WHERE device_id=? AND level=? AND ts BETWEEN ? AND ?",
         "params": ("dev-021", "INFO", t1, t2)},
        {"kind": "insert", "name": "I3 插入批次#3(150行)", "rows": batch(3)},
        {"kind": "query", "name": "Q6 设备+窄窗口明细",
         "sql": "SELECT id,device_id,ts,level,message FROM alarms "
                "WHERE device_id=? AND ts BETWEEN ? AND ? "
                "ORDER BY ts LIMIT 50",
         "params": ("dev-049", t1, t1 + 3600)},
    ]


# ---------------------------------------------------------------- 试验引擎

def _maybe_pause(exp):
    """组边界暂停：暂停期间源库照常追加告警，可尝试 WAL 截断。"""
    if exp["pause_requested"]:
        exp["status"] = "paused"
        while exp["pause_requested"]:
            time.sleep(0.2)
        exp["status"] = "running"


def _index_pages(conn, name):
    """索引占用页数：优先 dbstat 精确统计，失败返回 None 走差值估算。"""
    try:
        row = conn.execute(
            "SELECT COUNT(*), COALESCE(SUM(pgsize),0) "
            "FROM dbstat WHERE name=?", (name,)).fetchone()
        return int(row[0]), int(row[1]), "dbstat"
    except sqlite3.Error:
        return None, None, None


def _fail_group(exp, g, conn, path, reason):
    try:
        conn.close()
    except Exception:
        pass
    g["status"] = "failed"
    g["fail_reason"] = reason
    _cleanup_files(path)   # 失败组清理副本，其余组照跑
    _update_peak(exp)


def _run_group(exp, key, seq):
    global BASELINE_RESULTS
    g = {"key": key, "title": GROUP_DEFS[key]["title"], "status": "running",
         "fail_reason": None, "initial_pages": None,
         "max_pages": exp["params"]["max_pages"].get(key, 0),
         "indexes": [], "read_ms": 0.0, "write_ms": 0.0, "ops": []}
    exp["groups"].append(g)
    path = os.path.join(exp["dir"], f"{key}.db")
    # 各组均从开场同一快照复制起步
    shutil.copyfile(exp["snapshot_path"], path)
    _update_peak(exp)
    conn = _connect(path)
    try:
        pages = conn.execute("PRAGMA page_count").fetchone()[0]
        g["initial_pages"] = pages
        maxp = g["max_pages"]
        if maxp and pages > maxp:
            _fail_group(exp, g, conn, path,
                        f"初始超限：当前 {pages} 页 > 上限 {maxp} 页")
            return
        if maxp:
            conn.execute(f"PRAGMA max_page_count={maxp}")
        # 建真实索引
        for idx_name, ddl in GROUP_DEFS[key]["indexes"]:
            before = conn.execute("PRAGMA page_count").fetchone()[0]
            t0 = time.perf_counter()
            conn.execute(ddl)
            conn.commit()
            build_ms = (time.perf_counter() - t0) * 1000
            after = conn.execute("PRAGMA page_count").fetchone()[0]
            ip, ib, src = _index_pages(conn, idx_name)
            if ip is None:
                ip, ib, src = max(after - before, 0), None, "page_count差值(估算)"
            g["indexes"].append({"name": idx_name, "pages": ip, "bytes": ib,
                                 "build_ms": round(build_ms, 2),
                                 "pages_source": src})
            _update_peak(exp)
        # 执行同一固定序列并提交插入
        for i, op in enumerate(seq):
            rec = {"seq": i + 1, "kind": op["kind"], "name": op["name"]}
            if op["kind"] == "query":
                plan = [r[3] for r in conn.execute(
                    "EXPLAIN QUERY PLAN " + op["sql"], op["params"]).fetchall()]
                t0 = time.perf_counter()
                rows = conn.execute(op["sql"], op["params"]).fetchall()
                ms = (time.perf_counter() - t0) * 1000
                rec.update(plan=plan, rows=len(rows), ms=round(ms, 3))
                g["read_ms"] += ms
                if key == "baseline":
                    BASELINE_RESULTS[i] = rows
                    rec["match"] = None
                elif exp["baseline_ok"]:
                    ok = rows == BASELINE_RESULTS.get(i)
                    rec["match"] = ok
                    if not ok:
                        g["ops"].append(rec)
                        _fail_group(exp, g, conn, path,
                                    f"一致性校验失败：{op['name']} 结果与基准不一致")
                        return
                else:
                    rec["match"] = None  # 基准失败，不作比较
            else:
                t0 = time.perf_counter()
                conn.executemany(
                    "INSERT INTO alarms(device_id,ts,level,message) "
                    "VALUES(?,?,?,?)", op["rows"])
                conn.commit()
                ms = (time.perf_counter() - t0) * 1000
                rec.update(rows=len(op["rows"]), ms=round(ms, 3))
                g["write_ms"] += ms
            g["ops"].append(rec)
            _update_peak(exp)
        g["read_ms"] = round(g["read_ms"], 2)
        g["write_ms"] = round(g["write_ms"], 2)
        g["status"] = "done"
        if key == "baseline":
            exp["baseline_ok"] = True
        conn.close()
    except sqlite3.OperationalError as e:
        if _is_full_error(e):
            _fail_group(exp, g, conn, path,
                        f"超过最大页数限制（{g['max_pages']} 页）："
                        "建索引或插入被 SQLite 拒绝(SQLITE_FULL)")
        else:
            _fail_group(exp, g, conn, path, f"SQLite 错误：{e}")
    except sqlite3.Error as e:
        _fail_group(exp, g, conn, path, f"SQLite 错误：{e}")


def _run_experiment(exp):
    global BASELINE_RESULTS
    BASELINE_RESULTS = {}
    try:
        os.makedirs(exp["dir"], exist_ok=True)
        # 开场快照：backup API 保证基准与各组从同一已提交数据起步
        snap = os.path.join(exp["dir"], "snapshot.db")
        src = _connect_source()
        dst = _connect(snap)
        try:
            src.backup(dst)
            mn, mx, cnt = dst.execute(
                "SELECT MIN(ts), MAX(ts), COUNT(*) FROM alarms").fetchone()
        finally:
            dst.close()
            src.close()
        exp["snapshot_path"] = snap
        exp["snapshot"] = {"rows": cnt, "min_ts": mn, "max_ts": mx}
        _update_peak(exp)
        seq = _build_sequence(mn, mx)
        exp["seq_len"] = len(seq)
        keys = ["baseline"] + [k for k in OPTIONAL_GROUPS
                               if exp["params"]["groups"].get(k)]
        for pos, key in enumerate(keys):
            _maybe_pause(exp)
            _run_group(exp, key, seq)
            _update_peak(exp)
            if exp["pause_between"] and pos < len(keys) - 1:
                exp["pause_requested"] = True
        exp["src_wal_bytes_at_finish"] = _wal_size()
        exp["status"] = "done"
    except Exception as e:  # 引擎级异常（单组失败已在组内处理）
        exp["status"] = "error"
        exp["error"] = repr(e)
    finally:
        exp["finished_at"] = time.time()


# ---------------------------------------------------------------- 接口

@app.route("/")
def index():
    return render_template("index.html")


@app.route("/api/source")
def api_source():
    return jsonify(_source_stats())


@app.route("/api/source/checkpoint", methods=["POST"])
def api_checkpoint():
    """WAL 截断：先 PASSIVE 探测帧数，再 TRUNCATE 截断，返回原始状态。

    注：TRUNCATE 成功后 SQLite 会重置 WAL 头，其自身返回的帧计数归零，
    因此帧数以同连接上前置的 PASSIVE 探测为准。
    """
    before = _wal_size()
    conn = _connect_source()
    try:
        p_busy, p_log, p_ckpt = conn.execute(
            "PRAGMA wal_checkpoint(PASSIVE)").fetchone()
        busy, log, ckpt = conn.execute(
            "PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
    finally:
        conn.close()
    return jsonify({"mode": "TRUNCATE", "busy": busy,
                    "log_frames": log, "checkpointed_frames": ckpt,
                    "probe": {"mode": "PASSIVE", "busy": p_busy,
                              "log_frames": p_log,
                              "checkpointed_frames": p_ckpt},
                    "wal_bytes_before": before,
                    "wal_bytes_after": _wal_size()})


@app.route("/api/experiment")
def api_experiment():
    with STATE_LOCK:
        exp = EXP
    if exp is None:
        return jsonify({"status": "idle"})
    out = {k: v for k, v in exp.items()
           if not k.startswith("_") and k != "snapshot_path"}
    return jsonify(out)


@app.route("/api/experiment/start", methods=["POST"])
def api_start():
    global EXP
    with STATE_LOCK:
        if EXP and EXP["status"] in ("running", "paused"):
            return jsonify({"ok": False, "error": "已有试验进行中"}), 409
        data = request.get_json(force=True, silent=True) or {}
        groups = {k: bool(data.get("groups", {}).get(k))
                  for k in OPTIONAL_GROUPS}
        if not any(groups.values()):
            return jsonify({"ok": False, "error": "至少选择一个索引组"}), 400
        max_pages = {}
        for k in ["baseline"] + OPTIONAL_GROUPS:
            raw = data.get("max_pages", {}).get(k)
            try:
                v = int(raw) if raw not in (None, "") else 0
            except (TypeError, ValueError):
                return jsonify({"ok": False,
                                "error": f"最大页数无效: {k}"}), 400
            if v < 0 or v > MAX_PAGE_LIMIT:
                return jsonify({"ok": False,
                                "error": f"最大页数超出范围: {k}"}), 400
            max_pages[k] = v
        # 新试验开始前清理上一试验文件
        if os.path.isdir(EXP_ROOT):
            shutil.rmtree(EXP_ROOT, ignore_errors=True)
        exp_id = "exp-" + time.strftime("%Y%m%d-%H%M%S") + \
                 "-" + uuid.uuid4().hex[:6]
        EXP = {
            "id": exp_id, "status": "running", "error": None,
            "started_at": time.time(), "finished_at": None,
            "dir": os.path.join(EXP_ROOT, exp_id),
            "params": {"groups": groups, "max_pages": max_pages},
            "pause_between": bool(data.get("pause_between")),
            "pause_requested": False,
            "baseline_ok": False,
            "groups": [],
            "peak_bytes": 0, "bytes_now": 0,
            "snapshot": None, "src_wal_bytes_at_finish": None,
        }
        threading.Thread(target=_run_experiment, args=(EXP,),
                         daemon=True).start()
        return jsonify({"ok": True, "id": exp_id})


@app.route("/api/experiment/pause", methods=["POST"])
def api_pause():
    with STATE_LOCK:
        if EXP and EXP["status"] in ("running", "paused"):
            EXP["pause_requested"] = True
            return jsonify({"ok": True})
    return jsonify({"ok": False, "error": "无进行中的试验"}), 409


@app.route("/api/experiment/resume", methods=["POST"])
def api_resume():
    with STATE_LOCK:
        if EXP and EXP["status"] in ("running", "paused"):
            EXP["pause_requested"] = False
            return jsonify({"ok": True})
    return jsonify({"ok": False, "error": "无进行中的试验"}), 409


# ------------------------------------------------ 源库写满恢复演练接口

@app.route("/api/drill")
def api_drill():
    return jsonify(drill.status())


@app.route("/api/drill/max_pages", methods=["POST"])
def api_drill_set_max_pages():
    """设置源库页限（0=不限），持久化并即时对后续写连接生效。"""
    data = request.get_json(force=True, silent=True) or {}
    try:
        result = drill.set_max_pages(data.get("max_pages"))
    except DrillValidationError as e:
        return jsonify({"ok": False, "error": str(e)}), e.http_status
    return jsonify({"ok": True, **result})


@app.route("/api/drill/deliver", methods=["POST"])
def api_drill_deliver():
    """网页投递告警：写满（SQLITE_FULL）整条留作待补，新待补排末尾。

    同号同内容重投返回原投递当前状态（200/202），同号异内容 409 冲突。
    """
    data = request.get_json(force=True, silent=True) or {}
    try:
        status_code, rec = drill.deliver(
            data.get("delivery_id"), data.get("device_id"),
            data.get("level"), data.get("message"))
    except DrillError as e:
        return jsonify({"ok": False, "error": str(e)}), e.http_status
    return jsonify({"ok": True, "http_status": status_code,
                    "stored": status_code == 200,
                    "pending": status_code == 202,
                    "delivery": rec}), status_code


@app.route("/api/drill/replay", methods=["POST"])
def api_drill_replay():
    """放宽页限后按受理顺序补写；队首仍写不进即停止，余下继续待补。"""
    result = drill.replay()
    return jsonify(result), (200 if result.get("ok") else 409)


# ---------------------------------------------------------------- 启动

_init_source()
threading.Thread(target=_appender, daemon=True).start()

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.environ.get("PORT", "8000")),
            threaded=True)
