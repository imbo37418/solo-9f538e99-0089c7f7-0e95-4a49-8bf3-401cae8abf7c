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

- **源库**：SQLite WAL 模式，内置 `alarms(id, device_id, ts, level, message)` 告警表，
  首次启动写入 2 万行确定性种子数据；后台线程每 0.5s 追加一条告警（试验暂停期间也照写）。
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
app/app.py               # 后端：源库初始化、后台追加、试验引擎、REST 接口
app/templates/index.html # 单页前端（轮询刷新）
Dockerfile / docker-compose.yml
```

## 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/api/source` | 源库告警数、journal_mode、页数、库/WAL 大小 |
| POST | `/api/source/checkpoint` | WAL 截断，返回 busy/帧数/WAL 前后大小 |
| POST | `/api/experiment/start` | 开试验：`{groups, max_pages, pause_between}` |
| POST | `/api/experiment/pause` / `resume` | 暂停 / 继续（组边界生效） |
| GET | `/api/experiment` | 当前试验状态与各组明细 |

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

## 待补项

- 镜像未在本机构建验证（环境无 Docker）；建议 CI 中跑 `docker compose build`。
- 生产化部署可换 gunicorn/waitress，当前用 Flask 内置服务器（单进程多线程，演示够用）。
- 序列规模（2 万种子行、3×150 插入）为演示量级，可按真实告警量参数化。
- 试验结果仅存内存（重启即失），如需留痕可落库或导出 CSV/JSON。
- 手动暂停仅在组边界生效，不支持组内中断/中止试验。
