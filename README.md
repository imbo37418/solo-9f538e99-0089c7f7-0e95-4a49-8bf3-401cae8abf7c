# 设备告警库 · 索引试验台（Flask + SQLite）

在设备告警库上新增索引前，用隔离副本实测**查询收益**与**写入代价**的试验环境。

## 快速启动

```bash
docker compose up --build
# 打开 http://localhost:8000
```

本地直跑（Python ≥ 3.9，需 Flask）：

```bash
pip install -r requirements.txt
python app/app.py        # 监听 8000 端口，数据写入 ./data（可用 DATA_DIR 覆盖）
```

## 功能

- **源库写满恢复演练**（新增）：值班员可设置 SQLite 源库页限（`PRAGMA max_page_count`，
  0=不限），再填投递号、设备号、级别、正文投递告警；后台自动追加同样受此页限约束。
  - 网页投递遇 `SQLITE_FULL` 时**整条告警留作待补**，已有待补时新投递排在**末尾**；
    放宽页限后点"补写"，按**受理顺序（FIFO）**入库；队首仍写不进就**停止**，余下继续待补。
  - 同号同内容重投返回原投递的当前状态（已入库 200 / 待补 202），同号异内容报 **409 冲突**。
  - 源库 `alarms` 行与投递号去重表 `delivered_ids` 在**同一事务**提交，提交成功才算入库、
    每个投递号只入库一次。
  - 页限、待补队列、历史投递都持久化在 `data/drill/drill.db`，**重启后仍在**，补写中断可续。
- **源库**：SQLite WAL 模式，内置 `alarms(id, device_id, ts, level, message)` 告警表，
  首次启动写入 2 万行确定性种子数据；后台线程每 0.5s 追加一条告警（试验暂停期间也照写，
  且受演练页限约束，写满时该轮跳过并计数）。
- **固定交错序列**：6 条查询（设备+时间、级别+时间的计数/明细）与 3 个插入批次（各 150 行）
  交错执行；序列参数只依赖开场快照，各组完全一致。
- **试验流程**：
  1. 开场用 SQLite backup API 对源库做一致性快照；基准组（无新索引）与各索引组
     均从该同一已提交数据复制起步；
  2. 每组可单独设置最大页数（`PRAGMA max_page_count`，0 = 不限）；
  3. 隔离库中真实 `CREATE INDEX`，执行同一序列并提交插入；
  4. 逐条查询结果与基准比对，不一致即判失败；
  5. 初始超限、建索引或插入触发 `SQLITE_FULL` 的组报失败并清理副本，其余组照跑；
     基准失败时各组照常执行但不作一致性比较。
- **组间暂停**：可勾选"每组完成后自动暂停"或随时手动暂停（组边界生效）；
  暂停期间源库持续追加，可点击 **WAL 截断** 执行 `wal_checkpoint(TRUNCATE)` 并查看返回状态
  （前置 PASSIVE 探测帧数，因 TRUNCATE 成功后 SQLite 重置 WAL 头、自身帧计数归零）。
- **页面展示**：各组每步的实际执行计划（EXPLAIN QUERY PLAN）、索引占用页数（dbstat，
  不可用时退化为 page_count 差值估算）、读/写耗时、源 WAL 大小、
  试验文件总字节峰值（含基准快照，失败组清理后峰值仍保留）。

## 目录结构

```
app/drill.py             # 演练核心（不依赖 Flask，仅标准库，可独立自测）
app/app.py               # 后端：源库初始化、后台追加、试验引擎、演练 REST 接口
app/templates/index.html # 单页前端（轮询刷新）
tests/selftest_drill.py  # 演练核心自测（63 项，纯标准库）
tests/selftest_http.py   # 演练端到端 HTTP 自测（25 项，需 flask 或兼容桩）
Dockerfile / docker-compose.yml
```

## 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/source` | 源库告警数、journal_mode、页数、页限、库/WAL 大小 |
| POST | `/api/source/checkpoint` | WAL 截断，返回 busy/帧数/WAL 前后大小 |
| GET | `/api/drill` | 演练状态：页限、当前/剩余页数、待补队列、最近投递、追加计数 |
| POST | `/api/drill/max_pages` | 设源库页限 `{max_pages}`（0=不限，低于当前页数返回 400） |
| POST | `/api/drill/deliver` | 投递告警；200 入库 / 202 写满留待补 / 409 同号异内容冲突 |
| POST | `/api/drill/replay` | 按受理顺序补写；队首仍 FULL 则停止，返回 replayed/remaining |
| POST | `/api/experiment/start` | 开试验：`{groups, max_pages, pause_between}` |
| POST | `/api/experiment/pause` / `resume` | 暂停 / 继续（组边界生效） |
| GET | `/api/experiment` | 当前试验状态与各组明细 |

### 演练关键实现说明

- `PRAGMA max_page_count` 是**连接级**且不持久化：页限真值存 `drill.db` 的 `kv` 表，
  每个源库写连接（含后台 appender 长连接、每次投递短连接）打开时重新应用；重启后由
  `init` 恢复。
- SQLite 对"主库 + WAL"的**逻辑总页数**计费，WAL 增长到顶同样抛 `SQLITE_FULL`，
  因此无需手工 checkpoint 即可确定性写满；`page_count` 始终不超过页限。
- 投递先在 `drill.db` 落待补底账确立受理顺序（自增 `seq`），再写源库；源库事务
  （`alarms` + `delivered_ids`）提交成功才把底账置为 `stored`，崩溃也不丢单、不重复。

## 自测记录（2026-12-07，Python 3.11 + SQLite 3.40.1 + Flask 3.1.3）

- 全组试验（基准 + 3 索引组，页限 2000）：全部完成；基准全表 SCAN，索引组
  `SEARCH ... USING [COVERING] INDEX`；6 条查询逐条与基准一致；读耗时
  基准 15.8ms → 并存组 1.7ms，写耗时 7.0ms → 9.1ms；索引页数 dbstat 精确统计
  （device_ts 101 页 / level_ts 93 页）；峰值字节 7.45MB 正常记录。
- 初始超限（上限 100 < 当前 219 页）：该组报"初始超限"失败并清理副本，其余照跑 ✓
- 建索引超限（上限 250）：`SQLITE_FULL` 判失败并清理，目录仅剩成功组副本 ✓
- 基准失败（上限 220，插入期 SQLITE_FULL）：`baseline_ok=false`，索引组照跑、
  查询 match 均为 null（不作比较）✓
- 组间自动暂停：暂停期间源库告警 20512→20518 持续增长；暂停中 WAL 截断
  返回 busy=0、WAL 1.6MB→0；继续后逐组推进至完成 ✓
- 参数校验：未选组 400、非法页数 400、试验进行中再开 409 ✓
- 前端：首页 200，内联 JS 通过 `node --check` ✓
- Docker：compose YAML 解析通过，Dockerfile 引用文件齐全；以容器同款方式
  （`python app/app.py`、独立 DATA_DIR）启动验证首页/接口正常 ✓
  （本机无 Docker，未实际构建镜像）

### 源库写满恢复演练自测（2026-12-07，Python 3.11 + SQLite 3.40.1）

核心自测 `tests/selftest_drill.py`（纯标准库，63 项全过）：

- 页限：非法/负数拒绝、低于当前页数拒绝、合法值落盘 `drill.db`、0=不限 ✓
- 写满：紧限下投递出现 200 直接入库与 202 写满留待补；待补按 `seq` 升序 FIFO、
  新待补排末尾；待补告警不进源库 `alarms`/`delivered_ids`；逻辑页数全程不超页限 ✓
- 重投/冲突：同号同内容重投返回同一受理记录（待补 202、入库 202→200），
  同号异内容（含已入库后）一律 409；`delivered_ids` 每号仅 1 行 ✓
- 补写：写满时补写 0 入库即停、待补一条不少；有限余量下部分入库后停止且剩余队列是
  原队列严格后缀（无插队/乱序）；放宽后全部按受理顺序补完 ✓
- 重启续补：重置模块状态并重新 `init` 模拟新进程，页限与待补从盘上恢复、顺序不变，
  紧限补写安全中止，放宽后补完；入库数=去重表数=底账 stored 数 ✓
- 幂等：无待补时补写为空操作，多次同号重投不产生重复告警 ✓
- 自动追加：长连接撞 `SQLITE_FULL` 被计数拦截、页数不超限，放宽后恢复写入 ✓

端到端 HTTP 自测 `tests/selftest_http.py`（25 项全过，本机无 Flask，用最小 WSGI
兼容桩启动真实 `app.py` 走真实 HTTP）：

- 首页/源库/试验/演练接口均 200；页限 400 校验、紧限投递 200/202、待补 FIFO ✓
- 同号重投 202/200 与 409 冲突；紧限补写 409 中止、放宽后 200 全清 ✓
- **杀进程重启**（同一 DATA_DIR）后页限与待补仍在、顺序不变，放宽补写全清，
  源库去重表数=底账 stored 数 ✓
- 实测后台 appender：库满后小行先填现有页空闲槽（页数恒定），空闲槽耗尽起
  （约 16s）被 `SQLITE_FULL` 拦截（blocked 2→6→10），**20s 观察期 `page_count`
  始终 ≤ 页限**；放宽（0=不限）后立即恢复、页数继续增长 ✓
- 原有索引试验端到端重跑：基准+索引组全部 done、`baseline_ok=true`，无回归 ✓

> 注：本机无网络、无 pip/Flask，HTTP 自测所用的 Flask 兼容桩放在仓库外
> （`/tmp/flaskstub`），不属于交付物；容器内使用 `requirements.txt` 的真实 Flask。

## 待补项

- 镜像未在本机构建验证（环境无 Docker）；建议 CI 中跑 `docker compose build` 与
  `docker compose up` 后访问 http://localhost:8000 复核演练页。
- 生产化部署可换 gunicorn/waitress，当前用 Flask 内置服务器（单进程多线程，演示够用）。
- 序列规模（2 万种子行、3×150 插入）为演示量级，可按真实告警量参数化。
- 索引试验结果仅存内存（重启即失）；演练的页限/待补/投递历史已持久化在 `drill.db`。
- 手动暂停仅在组边界生效，不支持组内中断/中止试验。
- 补写为手动触发（点"补写"按钮），未做放宽页限后的自动定时补写。
