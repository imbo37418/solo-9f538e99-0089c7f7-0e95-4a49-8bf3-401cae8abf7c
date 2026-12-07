#!/usr/bin/env python3
"""drill.py 核心逻辑自测（仅标准库，不依赖 Flask）。

覆盖需求：
  1. 页限设置/校验（0=不限、低于当前页数拒绝、非法值拒绝、持久化）
  2. 写满：投递遇 SQLITE_FULL 整条留待补、新待补排末尾、自动追加受页限约束
  3. 重投：同号同内容返回原状态、同号异内容冲突
  4. 补写：放宽后按受理顺序 FIFO 入库；队首仍写不进即停止、其余继续待补
  5. 每号只入库一次、提交后才算入库（alarm_id 唯一、delivered_ids 去重）
  6. 重启续补：新进程状态（重新 init）后页限/待补仍在、可接着补；补写中断可续
每个用例用独立临时 DATA_DIR，互不干扰。
"""
import os
import shutil
import sqlite3
import sys
import tempfile
import time

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(_HERE, "..", "app"))
import drill  # noqa: E402

PASS, FAIL = 0, 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✓ {name}")
    else:
        FAIL += 1
        print(f"  ✗ {name}  {detail}")


def fresh_env():
    d = tempfile.mkdtemp(prefix="drilltest-")
    src = os.path.join(d, "source", "alarms.db")
    drl = os.path.join(d, "drill", "drill.db")
    drill.init(src_db=src, drill_db=drl)
    # 灌入一定量种子，制造稳定的初始页数
    conn = drill.connect_source(apply_limit=False)
    conn.executemany(
        "INSERT INTO alarms(device_id,ts,level,message) VALUES(?,?,?,?)",
        [(f"dev-{i % 50:03d}", i, "INFO", f"seed {i}") for i in range(3000)])
    conn.commit()
    conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
    conn.close()
    return d, src, drl


def src_count(src):
    c = sqlite3.connect(src)
    n = c.execute("SELECT COUNT(*) FROM alarms").fetchone()[0]
    m = c.execute("SELECT COUNT(*) FROM delivered_ids").fetchone()[0]
    c.close()
    return n, m


def test_validation_and_persistence():
    print("[1] 页限校验与持久化")
    d, src, drl = fresh_env()
    try:
        cur = drill.source_page_count()
        # 非法值
        for bad in ("abc", None, "", -1):
            try:
                drill.set_max_pages(bad)
                check(f"非法页限被拒: {bad!r}", False)
            except drill.DrillValidationError:
                pass
        check("非法页限被拒（abc/None/空/-1）", True)
        # 低于当前页数拒绝
        try:
            drill.set_max_pages(cur - 5)
            check("低于当前页数被拒", False)
        except drill.DrillValidationError:
            check("低于当前页数被拒", True)
        # 合法紧限
        r = drill.set_max_pages(cur + 3)
        check("设置紧限成功", r["max_pages"] == cur + 3 and r["current_pages"] == cur)
        # 持久化到 drill.db
        c = sqlite3.connect(drl)
        v = c.execute("SELECT v FROM kv WHERE k='max_pages'").fetchone()[0]
        c.close()
        check("页限已落盘", int(v) == cur + 3)
        # 0 = 不限
        drill.set_max_pages(0)
        check("0 表示不限", drill.current_max_pages() == 0)
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_full_and_pending():
    print("[2] 写满留待补、排队末尾、自动追加受限")
    d, src, drl = fresh_env()
    try:
        cur = drill.source_page_count()
        drill.set_max_pages(cur + 2)  # 很紧的限制
        before_alarms, _ = src_count(src)

        results = []
        for i in range(120):
            code, rec = drill.deliver(
                f"D-{i:04d}", f"dev-{i % 7:03d}",
                drill.LEVELS[i % 3], f"web alarm body {i} " + "x" * 60)
            results.append((code, rec["status"]))
        stored = [r for r in results if r[0] == 200]
        pending = [r for r in results if r[0] == 202]
        check("存在写满留待补（202）", len(pending) > 0,
              f"stored={len(stored)} pending={len(pending)}")
        check("部分先成功入库（200）", len(stored) > 0)
        st = drill.status()
        check("待补数与状态一致", st["pending_count"] == len(pending),
              f"{st['pending_count']} vs {len(pending)}")
        # 待补顺序 = 受理顺序（seq 递增），新待补在末尾
        seqs = [p["seq"] for p in st["pending"]]
        check("待补按 seq 升序（FIFO）", seqs == sorted(seqs))
        # 源库行数：只增加了 stored 条数，待补未进 alarms / delivered_ids
        now_alarms, now_marked = src_count(src)
        check("待补告警未进源库 alarms",
              now_alarms - before_alarms == len(stored),
              f"{now_alarms - before_alarms} vs {len(stored)}")
        check("待补投递号未进 delivered_ids", now_marked == len(stored))
        # 逻辑页数不超过页限
        c = sqlite3.connect(src)
        pc = c.execute("PRAGMA page_count").fetchone()[0]
        c.close()
        check("源库逻辑页数未超过页限", pc <= cur + 2, f"page_count={pc}")
        return d, src, drl
    except Exception:
        shutil.rmtree(d, ignore_errors=True)
        raise


def test_redeliver_and_conflict(d=None, src=None, drl=None):
    print("[3] 同号重投与冲突")
    own = d is None
    if own:
        d, src, drl = fresh_env()
    try:
        cur = drill.source_page_count()
        drill.set_max_pages(cur + 1)
        # 大正文（每条约半页）确保少量投递即写满，稳定制造待补
        target_id, target = None, None
        for i in range(200):
            did = f"R-{i:04d}"
            code, rec = drill.deliver(
                did, "dev-001", "WARN", f"repeat body {i} " + "r" * 1500)
            if code == 202 and target_id is None:
                target_id, target = did, rec
        check("制造出待补投递用于重投", target_id is not None)
        if target_id is None:
            return
        # 同号同内容重投（仍待补）→ 202，返回同一 seq，不新增
        code2, rec2 = drill.deliver(
            target_id, target["device_id"], target["level"], target["message"])
        check("同号同内容重投(待补)返回 202", code2 == 202)
        check("重投返回同一受理记录 seq", rec2["seq"] == target["seq"])
        # 同号异内容 → 409 冲突
        try:
            drill.deliver(target_id, "dev-999", "INFO", "different content")
            check("同号异内容报 409 冲突", False)
        except drill.DrillConflictError as e:
            check("同号异内容报 409 冲突", e.http_status == 409)
        # 放宽并补写，让目标入库
        drill.set_max_pages(0)
        drill.replay()
        code3, rec3 = drill.deliver(
            target_id, target["device_id"], target["level"], target["message"])
        check("同号同内容重投(已入库)返回 200", code3 == 200)
        check("重投返回已入库状态", rec3["status"] == "stored" and rec3["alarm_id"])
        # 已入库后异内容仍冲突
        try:
            drill.deliver(target_id, "dev-002", "CRITICAL", "changed again")
            check("已入库同号异内容仍 409", False)
        except drill.DrillConflictError:
            check("已入库同号异内容仍 409", True)
        # 每号只入库一次：源库 delivered_ids 中该号仅 1 行
        c = sqlite3.connect(src)
        n = c.execute("SELECT COUNT(*) FROM delivered_ids WHERE delivery_id=?",
                      (target_id,)).fetchone()[0]
        c.close()
        check("每个投递号只入库一次", n == 1, f"count={n}")
    finally:
        if own:
            shutil.rmtree(d, ignore_errors=True)


def test_replay_fifo_and_stop():
    print("[4] 补写 FIFO、队首写不进即停止")
    d, src, drl = fresh_env()
    try:
        cur = drill.source_page_count()
        drill.set_max_pages(cur + 1)
        # 大正文：单条接近一页，保证页限只够容纳极少数投递 -> 大量待补
        for i in range(200):
            drill.deliver(f"F-{i:04d}", f"dev-{i % 5:03d}",
                          drill.LEVELS[i % 3], f"fifo {i} " + "y" * 1500)
        st = drill.status()
        pending_seqs = [p["seq"] for p in st["pending"]]
        check("有待补队列且 >=2", len(pending_seqs) >= 2, f"n={len(pending_seqs)}")
        if len(pending_seqs) < 2:
            return
        head_seq = pending_seqs[0]
        second_seq = pending_seqs[1]

        # 仍写满时点补写：队首写不进 -> 停止，0 条入库，全部保留
        r0 = drill.replay()
        check("写满时补写中止", r0["stopped"] is True and r0["replayed"] == 0)
        st0 = drill.status()
        check("中止后待补一条不少",
              [p["seq"] for p in st0["pending"]] == pending_seqs)

        # 放宽到只能再容纳少量：取当前页，设上限=当前+1，补写应在 1~2 条后再次停止
        cur2 = drill.source_page_count()
        drill.set_max_pages(cur2 + 1)
        r1 = drill.replay()
        check("有限余量下补写部分入库后停止", r1["replayed"] >= 1 and r1["stopped"])
        st1 = drill.status()
        remain_seqs = [p["seq"] for p in st1["pending"]]
        check("原队首已出队", head_seq not in remain_seqs)
        check("仍有待补（未一次补完）", len(remain_seqs) > 0)
        check("剩余队列是原队列的严格后缀（FIFO，无乱序/插队）",
              remain_seqs == pending_seqs[len(pending_seqs) - len(remain_seqs):])
        check("原次队首成为新队首或已按序出队",
              remain_seqs[0] >= second_seq)

        # 完全放宽，剩余全部按序补完
        drill.set_max_pages(0)
        r2 = drill.replay()
        st2 = drill.status()
        check("放宽后全部补完", st2["pending_count"] == 0 and r2["remaining"] == 0)
        # 校验入库顺序：按 seq 升序入库（先受理先入库）
        c = sqlite3.connect(drl)
        c.row_factory = sqlite3.Row
        rows = c.execute(
            "SELECT seq FROM deliveries WHERE status='stored' "
            "ORDER BY stored_ts, seq").fetchall()
        c.close()
        seq_by_store = [r["seq"] for r in rows]
        check("入库整体遵循受理顺序", seq_by_store == sorted(seq_by_store))
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_restart_resume():
    print("[5] 重启续补（重新 init 模拟新进程）")
    d, src, drl = fresh_env()
    try:
        cur = drill.source_page_count()
        drill.set_max_pages(cur + 1)
        for i in range(200):
            drill.deliver(f"S-{i:04d}", f"dev-{i % 9:03d}",
                          drill.LEVELS[i % 3], f"restart {i} " + "z" * 1500)
        before = drill.status()
        pend_before = [p["seq"] for p in before["pending"]]
        limit_before = drill.current_max_pages()
        check("重启前存在待补", len(pend_before) > 0)

        # 模拟重启：重置模块运行期状态后重新 init（页限与待补从盘上恢复）
        drill._state["max_pages"] = 0
        drill._state["appender_total"] = 0
        drill._state["appender_blocked"] = 0
        drill.init(src_db=src, drill_db=drl)
        after = drill.status()
        check("重启后页限仍在", drill.current_max_pages() == limit_before
              and limit_before != 0)
        check("重启后待补仍在且顺序不变",
              [p["seq"] for p in after["pending"]] == pend_before)

        # 重启后先在紧限下补写：应能正常中止而不丢单
        r = drill.replay()
        check("重启后紧限补写安全中止", r["stopped"] is True)
        # 放宽后续补，全部入库
        drill.set_max_pages(0)
        r2 = drill.replay()
        check("重启放宽后全部补完", r2["remaining"] == 0)
        # 源库去重表与底账 stored 数一致，且无重复 alarm
        c = sqlite3.connect(src)
        marked = c.execute("SELECT COUNT(*) FROM delivered_ids").fetchone()[0]
        c.close()
        c2 = sqlite3.connect(drl)
        stored_n = c2.execute(
            "SELECT COUNT(*) FROM deliveries WHERE status='stored'").fetchone()[0]
        total_n = c2.execute("SELECT COUNT(*) FROM deliveries").fetchone()[0]
        c2.close()
        check("入库数=去重表数=底账 stored 数", marked == stored_n == total_n,
              f"{marked}/{stored_n}/{total_n}")
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_idempotency_under_replay():
    print("[6] 补写幂等：重复补写不会产生重复告警")
    d, src, drl = fresh_env()
    try:
        drill.set_max_pages(0)
        for i in range(20):
            code, rec = drill.deliver(f"I-{i:04d}", "dev-003",
                                      "INFO", f"idem {i}")
            check(f"无页限时直接入库 {i}", code == 200)
        alarms_before, marked_before = src_count(src)
        # 没有待补时补写应为空操作
        r = drill.replay()
        check("无待补时补写为空操作", r["replayed"] == 0 and r["remaining"] == 0)
        alarms_after, marked_after = src_count(src)
        check("空操作未产生重复行",
              alarms_before == alarms_after and marked_before == marked_after)
        # 反复重投同号同内容，源库不新增
        any_rec = None
        c2 = sqlite3.connect(drl)
        c2.row_factory = sqlite3.Row
        any_rec = dict(c2.execute(
            "SELECT * FROM deliveries LIMIT 1").fetchone())
        c2.close()
        for _ in range(3):
            drill.deliver(any_rec["delivery_id"], any_rec["device_id"],
                          any_rec["level"], any_rec["message"])
        alarms3, marked3 = src_count(src)
        check("多次同号重投不重复入库", alarms3 == alarms_after and marked3 == marked_after)
    finally:
        shutil.rmtree(d, ignore_errors=True)


def test_appender_respects_limit():
    print("[7] 自动追加（长连接）受页限约束")
    d, src, drl = fresh_env()
    try:
        cur = drill.source_page_count()
        drill.set_max_pages(cur + 1)
        # 模拟 app.py 的长连接写法：套用页限后反复写，FULL 则计数跳过
        conn = drill.connect_source(apply_limit=True)
        blocked = 0
        ok = 0
        for i in range(300):
            try:
                conn.execute(
                    "INSERT INTO alarms(device_id,ts,level,message) "
                    "VALUES(?,?,?,?)",
                    (f"live-{i}", int(time.time()), "INFO", "x" * 60))
                conn.commit()
                ok += 1
            except sqlite3.OperationalError as e:
                if drill._is_full_error(e):
                    conn.rollback()
                    blocked += 1
                    drill.note_append(True)
                else:
                    raise
        conn.close()
        check("自动追加撞到 SQLITE_FULL", blocked > 0, f"blocked={blocked}")
        c = sqlite3.connect(src)
        pc = c.execute("PRAGMA page_count").fetchone()[0]
        c.close()
        check("自动追加后页数不超限", pc <= cur + 1, f"pc={pc}")
        st = drill.status()
        check("被挡计数已记录", st["appender"]["blocked"] == blocked)
        # 放宽后长连接重新应用页限即可继续写
        drill.set_max_pages(0)
        conn2 = drill.connect_source(apply_limit=True)
        conn2.execute("INSERT INTO alarms(device_id,ts,level,message) "
                      "VALUES(?,?,?,?)", ("recover", int(time.time()), "INFO", "r"))
        conn2.commit()
        conn2.close()
        check("放宽后自动追加恢复写入", True)
    finally:
        shutil.rmtree(d, ignore_errors=True)


if __name__ == "__main__":
    t0 = time.time()
    test_validation_and_persistence()
    test_full_and_pending()
    test_redeliver_and_conflict()
    test_replay_fifo_and_stop()
    test_restart_resume()
    test_idempotency_under_replay()
    test_appender_respects_limit()
    print(f"\n结果：通过 {PASS} 项，失败 {FAIL} 项，用时 {time.time()-t0:.1f}s")
    sys.exit(1 if FAIL else 0)
