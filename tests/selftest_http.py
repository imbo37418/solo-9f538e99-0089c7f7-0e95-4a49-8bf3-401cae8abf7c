#!/usr/bin/env python3
"""端到端 HTTP 自测：用 flask 桩启动真实 app.py，经 HTTP 验证演练全流程。

仅用标准库；桩在 /tmp/flaskstub（独立目录，非交付物）。app.py 以子进程运行，
DATA_DIR 指向独立临时目录，测完清理。覆盖：页限、写满留待补、重投/冲突、
补写 FIFO 与停止、重启续补、源库/试验等既有接口仍正常。
"""
import json
import os
import shutil
import signal
import subprocess
import sys
import tempfile
import time
import urllib.request
import urllib.error

HERE = os.path.dirname(os.path.abspath(__file__))
APP_PY = os.path.join(HERE, "..", "app", "app.py")
STUB = "/tmp/flaskstub"

PASS, FAIL = 0, 0


def check(name, cond, detail=""):
    global PASS, FAIL
    if cond:
        PASS += 1
        print(f"  ✓ {name}")
    else:
        FAIL += 1
        print(f"  ✗ {name}  {detail}")


def http(method, url, body=None):
    data = None
    headers = {}
    if body is not None:
        data = json.dumps(body).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            return r.status, json.loads(r.read().decode("utf-8"))
    except urllib.error.HTTPError as e:
        return e.code, json.loads(e.read().decode("utf-8"))


def wait_ready(base):
    for _ in range(50):
        try:
            http("GET", base + "/api/source")
            return True
        except Exception:
            time.sleep(0.2)
    return False


def main():
    data_dir = tempfile.mkdtemp(prefix="drillhttp-")
    port = 8765
    base = f"http://127.0.0.1:{port}"
    env = dict(os.environ)
    env["PYTHONPATH"] = STUB
    env["DATA_DIR"] = data_dir
    env["PORT"] = str(port)
    proc = subprocess.Popen(
        [sys.executable, APP_PY],
        env=env, cwd=os.path.join(HERE, ".."),
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        if not wait_ready(base):
            out = proc.stdout.read(2000).decode("utf-8", "replace")
            check("服务启动", False, out)
            return
        print("[A] 既有接口与首页仍正常")
        check("首页 200", urllib.request.urlopen(base + "/", timeout=10).status == 200)
        st, src = http("GET", base + "/api/source")
        check("源库接口 200 且含页限字段",
              st == 200 and "max_pages" in src and src["max_pages"] == 0)
        st, exp = http("GET", base + "/api/experiment")
        check("试验接口 200 idle", st == 200 and exp["status"] == "idle")
        check("演练状态接口 200", http("GET", base + "/api/drill")[0] == 200)

        print("[B] 设置页限（含校验）")
        cur = src["page_count"]
        st, j = http("POST", base + "/api/drill/max_pages", {"max_pages": cur - 5})
        check("低于当前页数 400", st == 400 and not j["ok"])
        st, j = http("POST", base + "/api/drill/max_pages", {"max_pages": "abc"})
        check("非法页限 400", st == 400)
        st, j = http("POST", base + "/api/drill/max_pages", {"max_pages": cur + 1})
        check("设置紧限 200", st == 200 and j["ok"] and j["max_pages"] == cur + 1)

        print("[C] 投递写满 -> 待补排队尾")
        codes = []
        for i in range(200):
            st, j = http("POST", base + "/api/drill/deliver", {
                "delivery_id": f"H-{i:04d}", "device_id": f"dev-{i % 6:03d}",
                "level": ["INFO", "WARN", "CRITICAL"][i % 3],
                "message": f"http body {i} " + "h" * 1500})
            codes.append((st, j))
        n_stored = sum(1 for st, _ in codes if st == 200)
        n_pending = sum(1 for st, _ in codes if st == 202)
        check("出现 200 直接入库", n_stored > 0, f"n_stored={n_stored}")
        check("出现 202 写满待补", n_pending > 0, f"n_pending={n_pending}")
        st, dstate = http("GET", base + "/api/drill")
        check("待补数一致", dstate["pending_count"] == n_pending)
        seqs = [p["seq"] for p in dstate["pending"]]
        check("待补 FIFO 升序", seqs == sorted(seqs))
        head = dstate["pending"][0]

        print("[D] 同号重投 / 冲突")
        st, j = http("POST", base + "/api/drill/deliver", {
            "delivery_id": head["delivery_id"], "device_id": head["device_id"],
            "level": head["level"], "message": head["message"]})
        check("待补同号同内容重投 202 且同 seq",
              st == 202 and j["delivery"]["seq"] == head["seq"])
        st, j = http("POST", base + "/api/drill/deliver", {
            "delivery_id": head["delivery_id"], "device_id": "dev-000",
            "level": "INFO", "message": "different"})
        check("同号异内容 409", st == 409 and not j["ok"])

        print("[E] 紧限下补写中止、放宽后续补")
        st, j = http("POST", base + "/api/drill/replay")
        check("紧限补写 409 中止、0 入库",
              st == 409 and j["stopped"] and j["replayed"] == 0)
        st, _ = http("POST", base + "/api/drill/max_pages", {"max_pages": 0})
        check("放宽页限 200", st == 200)
        st, j = http("POST", base + "/api/drill/replay")
        check("放宽后补写 200 全清", st == 200 and j["ok"] and j["remaining"] == 0)
        st, dstate = http("GET", base + "/api/drill")
        check("待补清零", dstate["pending_count"] == 0)

        print("[F] 已入库同号重投返回原状态")
        st0, j0 = http("POST", base + "/api/drill/deliver", {
            "delivery_id": "H-0000", "device_id": "dev-000",
            "level": "INFO", "message": "http body 0 " + "h" * 1500})
        check("已入库同号同内容 200", st0 == 200 and j0["stored"])

        print("[G] 重启续补（杀进程重开，同一 DATA_DIR）")
        # 先制造新的待补
        st, src2 = http("GET", base + "/api/source")
        http("POST", base + "/api/drill/max_pages",
             {"max_pages": src2["page_count"] + 1})
        made = []
        for i in range(120):
            st, j = http("POST", base + "/api/drill/deliver", {
                "delivery_id": f"K-{i:04d}", "device_id": "dev-009",
                "level": "WARN", "message": f"k {i} " + "k" * 1500})
            if st == 202:
                made.append(j["delivery"]["seq"])
        check("重启前再次写满有待补", len(made) > 0)
        os.kill(proc.pid, signal.SIGTERM)
        proc.wait(timeout=15)
        # 重开
        proc2 = subprocess.Popen(
            [sys.executable, APP_PY],
            env=env, cwd=os.path.join(HERE, ".."),
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        if not wait_ready(base):
            check("重启后服务就绪", False, proc2.stdout.read(2000).decode("utf-8", "replace"))
            return
        check("重启后服务就绪", True)
        st, dstate = http("GET", base + "/api/drill")
        check("重启后待补仍在且顺序不变",
              [p["seq"] for p in dstate["pending"]] == made)
        check("重启后页限仍在（非0）", dstate["max_pages"] != 0
              and dstate["max_pages"] == src2["page_count"] + 1)
        http("POST", base + "/api/drill/max_pages", {"max_pages": 0})
        st, j = http("POST", base + "/api/drill/replay")
        check("重启放宽后补写全清", st == 200 and j["remaining"] == 0)
        st, dstate = http("GET", base + "/api/drill")
        check("最终无待补", dstate["pending_count"] == 0)
        # 去重表与底账一致
        import sqlite3
        c = sqlite3.connect(os.path.join(data_dir, "source", "alarms.db"))
        marked = c.execute("SELECT COUNT(*) FROM delivered_ids").fetchone()[0]
        c.close()
        c2 = sqlite3.connect(os.path.join(data_dir, "drill", "drill.db"))
        stored_n = c2.execute(
            "SELECT COUNT(*) FROM deliveries WHERE status='stored'").fetchone()[0]
        c2.close()
        check("源库去重表数=底账 stored 数（每号一次）", marked == stored_n,
              f"{marked} vs {stored_n}")
        proc2.terminate()
        proc2.wait(timeout=15)
        proc = None
    finally:
        if proc is not None:
            try:
                proc.terminate()
                proc.wait(timeout=10)
            except Exception:
                proc.kill()
        shutil.rmtree(data_dir, ignore_errors=True)

    print(f"\nHTTP 自测结果：通过 {PASS} 项，失败 {FAIL} 项")
    sys.exit(1 if FAIL else 0)


if __name__ == "__main__":
    main()
