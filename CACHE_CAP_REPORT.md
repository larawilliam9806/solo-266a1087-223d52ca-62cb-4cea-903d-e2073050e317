# 排期缓存 8 日上限 — 改动与自测报告

日期：2026-12-02（工作区时钟 UTC）

## 一、做成的功能

针对“历史演练访问日期越多，SQLite 中 `daily_windows` / `window_segments`
累积越多”的问题，给排期缓存加上**每站点最多 8 个当地日**的上限，并保证
淘汰不影响正确性与上线迁移。

1. **缓存上限与整日同进退**（`app/service.py`）
   - `Service(cache_max_days=8)`，可由环境变量 `SCHEDULE_CACHE_MAX_DAYS`
     或 `create_app(..., cache_max_days=)` 配置。
   - `ensure_day()` 每次物化/命中后在**当前事务内**调用
     `enforce_cache_cap()`：按 `local_date ASC` 淘汰最旧日期，
     先删 `window_segments` 再删 `daily_windows`，同一事务提交；
     一天的排期行与其全部 UTC 段一起保留或淘汰，无孤儿段。
   - `dispatches` 表永不参与淘汰；`UNIQUE(site_id, local_date)` 与
     领用事务不变。
2. **真实当地当天钉住，演练挤不掉**
   - 淘汰候选排除该站点按**真实墙钟** `now_utc()`（绝不使用 `?at=`
     演练时刻）换算的 `real_today_local_date`；当前请求正在服务的日子
     通过 `keep_dates` 一并豁免。未来日期的演练也无法挤掉真实当天。
3. **淘汰后透明重算，DST 规则不变**
   - 被淘汰日期再次被 `GET /sites/{id}/schedule` 或带 `at` 的领用访问时，
     `ensure_day` 按站点**当前** `window_ver` 与窗口分钟数用
     `app/scheduling.py` 原 fold 往返逻辑重算。
   - 改窗 PATCH 提交（`window_ver+1`、删除真实当天及以后物化行）后，
     新请求各开新连接读到已提交新版本；旧派发的窗口快照不变。
4. **旧数据卷直接启动 + 可中断续跑的后台清理**（`app/cache.py`、
   `app/db.py::write_transaction`）
   - schema 全部 `CREATE TABLE IF NOT EXISTS`，本特性**未改表结构**，
     旧库文件可直接启动；库非空不重新播种。
   - lifespan 启动 `CacheJanitor` 后台线程：启动即扫一遍，之后每
     `CACHE_SWEEP_INTERVAL_SECONDS`（默认 1s）一遍；每遍对每个超限站点
     删除一批最旧超限日（`CACHE_CLEANUP_BATCH_DAYS`，默认 25），
     每站每批是独立 `BEGIN IMMEDIATE` 短事务。
   - 清扫不记游标，每遍从现存行数重新推导；SIGKILL/重启后从剩余行继续，
     直到每站 ≤ 8。短批次 + 进程写锁 + WAL 使清理期间领用照常。
   - 新增 `Service.cleanup_sweep()` / `cleanup_until_settled()` 供端点、
     测试与脚本复用。
5. **可观测与演示接口**（`app/main.py`）
   - `GET /cache/stats`：每站 `cached_days/segment_rows/oldest/newest/
     real_today_local_date/max_days/over_limit` + janitor 进度。
   - `GET /sites/{id}/cache`：列出某站当前保留的当地日与段数。
   - `POST /cache/cleanup`：立即执行一遍分批清扫。
   - `/health` 等原有接口与响应结构保持兼容；应用版本 1.0.0 → 1.1.0。
6. **Docker Compose 与演示物料**
   - `docker-compose.yml` 显式注入三个缓存环境变量；`Dockerfile` 增加
     `COPY demo ./demo`；新增 `.dockerignore`（排除 `.venv`、`data/`、
     `__pycache__` 等构建上下文）。
   - `demo/cache_cap_demo.sh`：12 日访问→只剩最新 8 日的带断言演示
     （淘汰重算、带 `at` 领用 200/重复 409、派发查回、真实当天抗 9 个
     未来演练日）。
   - `demo/cleanup_watch.sh`：轮询 `/cache/stats` 观察旧卷收敛。
   - `demo/seed_old_volume.py`：构造无上限旧卷（真实 DST 段 + 旧派发），
     可在镜像内 `python /app/demo/seed_old_volume.py [days] [db]` 运行。
   - `demo/restart_cleanup_check.py`：进程级 SIGKILL→同卷重启→清完的自检。
   - `demo/demo.sh` 增加 `/cache/stats` 与 `/sites/1/cache` 展示段。
   - `README.md` 增补“排期缓存上限”设计章节、接口表、Compose/旧卷/演示
     操作步骤与测试说明。
7. **测试**：新增 `tests/test_cache_cap.py` 9 个用例；原有 20 个用例
   全部保持通过。

## 二、实测结果

- **自动化测试**：`.venv`（Python 3.11，按 `requirements.txt` 安装
  fastapi/uvicorn/pydantic/tzdata + pytest/httpx）下
  `python -m pytest tests/ -v` → **29 passed**（原 20 + 新 9），
  连续重复 3 轮全部通过（约 6s/轮，无 janitor 线程时序抖动）。
  新用例覆盖：最新 8 日保留且日/段同删无孤儿、cap 可配为 3、
  淘汰日重算 + 领用一次/日 + 派发留存、纽约回拨双段淘汰后仍精确正确、
  真实当天对 9 个未来日期的钉住、旧卷分批清理跨“新 Service 句柄（模拟
  重启）”续跑且 4 条旧派发可查、API janitor 边清理边领用 + 两轮
  TestClient 重启续跑、统计/清理端点。
- **真实进程联调**（用 Dockerfile 同款启动命令
  `uvicorn app.main:app`，仅端口/DB 路径不同）：
  - 60 日/站旧卷（240 daily / 242 segments / 4 dispatches）启动后
    janitor 4 遍清扫删除 208 日，每站收敛到 8（保留 2026-11-24..12-01）。
  - 300 日/站旧卷（1200/1201/4）上 `cleanup_watch.sh` 抓到
    deleted 900→1000→1100（快照中 over 站点 4→3，正处于分批中间）→
    最终 **1168 删除、over_limit=0**（1200−4×8）。
  - 对该**已清理旧卷**运行 `demo/cache_cap_demo.sh`：**EXIT=0**，
    7 项 CHECK 全过（12 日→`2026-01-05..01-12`；淘汰日重算段
    `02:00–03:00Z`；`?at=2026-01-01T02:30Z` 领用 200、同日 02:31
    409；派发查询 1 条；真实当天在 9 个未来日后仍 `True`；缓存 8）。
  - 对同一旧卷运行原始 `demo/demo.sh`：**EXIT=0**。淘汰后的
    `2026-11-01` 纽约回拨仍算出两段 `05:30–06:00Z / 06:30–07:30Z`，
    05:45 领用 `ny-fallback` segment 0 成功、06:45 再领 409；
    `2026-03-08` 春跳整日 `skipped`、探针 409；上海改窗 v2 后
    新当地日按 04:00–05:00 领用成功、旧派发快照仍为 02:00–03:00；
    `/dispatches` 中播种的 **4 条旧派发（local_date 2026-02-06）
    在缓存清理后仍全部可查**。
  - `demo/restart_cleanup_check.py`（2000 日/站 = 8000 daily +
    8000 segments）：2 遍清扫提交 400 日后 **SIGKILL**；杀后只读核对
    每站 1900 日、7600 段、0 孤儿、4 派发；同卷重启后 janitor 再删
    7568，最终每站 8 日 / 32 段 / 4 派发，脚本打印 **PASS**。
  - 另对 1200 日卷做过真实 SIGKILL（检查时清扫已完成：4768 删除，
    4800−32），杀后库一致（8/站、32 段、4 派发、0 孤儿）；
    多次 SIGTERM 停服均出现 uvicorn “Application shutdown complete”，
    即 lifespan 中 `janitor.stop()` 生效。
  - 最终在全新 20 日播种卷 + 全新服务上运行定稿版
    `cache_cap_demo.sh`：**EXIT=0，全部断言通过**。
- **Compose 校验**：环境无 Docker 守护进程（见下），改用官方
  Compose v2.39.1 独立二进制执行
  `docker-compose -f docker-compose.yml config` → **exit 0**，
  环境变量（含 `SCHEDULE_CACHE_MAX_DAYS=8`）、命名卷
  `backup-data:/data`、健康检查、端口映射均正确解析。
- **交付卷核对**：仓库自带 `data/backups.db` 全程未被测试/联调使用，
  结束时 md5 仍为 `bea1a9c862effd748f1243172ff9e478`，与
  `HEAD:data/backups.db` 完全一致；所有联调库均放在独立路径并已删除，
  `data/` 仅剩原始 `backups.db`。

## 三、未完成项 / 环境限制

1. **本沙箱无法实际运行 `docker compose up --build`**：环境中没有
   `docker`/`podman` 二进制与守护进程、无 root/sudo，且用户命名空间
   被禁（`unshare -Ur` → Operation not permitted），无法起容器运行时。
   已用 Compose CLI 校验配置，并用与镜像相同的 Python 3.11 +
   `requirements.txt` 依赖 + 相同 uvicorn CMD 在宿主机直接跑通全部
   场景。在有 Docker 的目标机上按 README 命令即可启动；建议验收时执行：
   `docker compose up --build -d` → `./demo/cache_cap_demo.sh`，
   以及 README 中“旧数据卷升级”的 seed → up → cleanup_watch 流程。
2. 未创建 git commit（用户未要求）；工作区沿用了归档自带的索引状态
   （HEAD 中文件在索引里被标记为 staged-delete、工作树文件为未跟踪），
   未改动 git 索引与提交历史。
3. 淘汰策略为“最旧当地日优先 + 真实当天钉住 + 请求日保护”，未引入
   LRU 访问时间列；被淘汰日一律按需重算，语义上缓存可随时重建。
4. 后台清理线程为单容器单 worker 拓扑设计（与原 Dockerfile 注释一致）；
   若未来多副本共用同一 SQLite 卷，各副本都会跑 janitor，但批次基于
   `BEGIN IMMEDIATE`、唯一计数重算与幂等删除，仍安全，仅可能有少量
   重复清扫。
