# 每日快照备份派发 API（FastAPI + SQLite）

各机房站点按**当地 IANA 时区**在值班员设定的**不跨午夜、分钟粒度**窗口内，
每日派发一次快照备份任务。备份程序每次调用 `POST /claims` 领取一项任务，
服务端直接用一条带索引的 SQL 找出“当前 UTC 时刻落在窗口段内、且该站点
当地日尚未派发”的站点，无需逐站扫描。

## 需求与实现对照

| 需求 | 实现方式 |
| --- | --- |
| 固定 IANA 时区 | `sites.timezone` 存 IANA 名，Python `zoneinfo` 计算，容器内置 `tzdata` |
| 分钟级、不跨午夜的窗口 | 窗口存为当日分钟数 `start_min/end_min`，校验 `0 <= start < end <= 1440`，拒绝跨午夜 |
| 按当地时钟、每日一次 | 每个当地日物化 UTC 段；`dispatches` 上 `UNIQUE(site_id, local_date)` 硬保证一次/日，并发与重启同样生效 |
| 领用无需逐站扫描 | 窗口预物化为 `window_segments(start_utc, end_utc)`，领用是一条区间命中 SQL（`start_utc <= now < end_utc` + `NOT EXISTS` 已派发） |
| 夏令时回拨，两个重复时段都可领 | 逐分钟 fold 0/1 往返校验，模糊分钟产生两个 UTC 段，均写入物化表，都能被区间查询命中 |
| 同一当地日只派一次 | 无论命中哪个段，唯一键是 `(site_id, local_date)`；第二段命中时该站点已存在派发记录，被 `NOT EXISTS` 过滤 |
| 春跳跳过整个窗口，当天不补派 | 缺口分钟 fold 往返校验全部失败 → 当天无段，`daily_windows.status='skipped'`，无任何可领时刻，也不会事后补派 |
| 改窗口后新领用按新窗口，已派任务可查回 | 改窗口自增 `window_ver`，使当天及以后的物化行失效并按新窗口重建；`dispatches` 快照当时的 `start_min/end_min`，永不被改动，可按站点+当地日查回 |
| 并发领用安全 | 进程内锁 + SQLite `BEGIN IMMEDIATE` 写事务 + 唯一索引兜底；竞态落败方收到 409 |
| 重启后状态一致 | WAL 持久化到卷；启动只在库为空时播种，重启不重建数据 |
| 排期缓存有上限 | `daily_windows` + `window_segments` 是可重建缓存：每站点最多保留 **8 个当地日**（`SCHEDULE_CACHE_MAX_DAYS`）；超限时按当地日最旧优先淘汰，一天的排期行与其全部 UTC 段在同一事务内一起删除 |
| 演练挤不掉真实当天 | 淘汰时以**真实墙钟**（非 `?at=` 演练时刻）计算各站点 `real_today` 并永久保护该日；当前请求正在物化的日子也受 `keep_dates` 保护 |
| 淘汰后仍可查、可领 | 被淘汰的日期在下次 `GET /sites/{id}/schedule` 或带 `at` 的领用中按当前窗口版本与原 DST 规则重算；`dispatches` 永不参与淘汰，查回与 `UNIQUE(site_id, local_date)` 不变 |
| 旧卷直接启动 + 清完 | schema 全部 `CREATE TABLE IF NOT EXISTS`，旧库无需迁移；启动即运行后台 `CacheJanitor`，按小批次独立提交清理超限旧缓存，中断/重启后从现存行数继续，直到每站 ≤ 8 |
| 清理期间照常领用 | 清理批次是短事务（默认每站每批 25 天、间隔 1s），与领用共用进程写锁串行化、WAL 读不阻塞；请求路径自身的物化也会就地把缓存收敛到上限 |

### DST 段是怎么算出来的（`app/scheduling.py`）

遍历窗口内每个挂钟分钟，分别以 `fold=0/1` 构造本地时间转 UTC，再转回本地：
只有**能精确还原成同一挂钟分钟且 fold 相同**的 UTC 瞬间才有效。

- 普通分钟：仅 fold 0 有效 → 1 个瞬间；
- 回拨模糊分钟：fold 0、fold 1 各有效 → 2 个瞬间（两个重复时段都可领）；
- 春跳缺口分钟：两个 fold 都无法还原 → 丢弃；整窗全丢则当天无段。

有效分钟区间随后在 UTC 轴上合并相邻区间：普通日 1 段，回拨日通常 2 段，
回拨第二次出现跨越 fold 边界时会正确合并成一个连续 UTC 段。

## 排期缓存上限（每站点 8 个当地日）

历史演练访问的日期越多，`daily_windows` 与 `window_segments` 累积的行越多。
这两张表只是**可重建的缓存**：给定站点当前窗口分钟数、IANA 时区和日期，
`app/scheduling.py` 随时可以重算。因此给缓存加上界：

- **容量**：每个站点最多保留 `SCHEDULE_CACHE_MAX_DAYS` 个当地日，默认 **8**。
- **整日同进退**：淘汰某日时，先删 `window_segments` 再删 `daily_windows`，
  两条 DELETE 在同一事务提交；不会留下没有排期行的 UTC 段，也不会留下
  指向已删日期的段。`dispatches` 表完全不参与淘汰。
- **淘汰顺序**：按 `local_date` 升序（最旧优先）。每次 `ensure_day`
  （排期查询或领用的物化路径）结束后都会在当前事务内执行
  `enforce_cache_cap`，所以新日期写入后缓存立即收敛到上限，
  正在服务的那一天通过 `keep_dates` 豁免。
- **真实当天钉住**：淘汰候选永远排除该站点按**真实 UTC 墙钟**换算的
  当地当天（`Service.real_local_date(now_utc())`，与 `?at=` 无关）。
  即使演练查询了 9 个比真实今天还新的未来日期，真实当天的排期行与段也不会
  被挤掉（见 `tests/test_cache_cap.py::test_real_current_local_day_pinned...`）。
- **淘汰后透明重算**：被淘汰的日期再次被 `GET /sites/{id}/schedule`
  访问、或被 `POST /claims?at=` 命中时，`ensure_day` 按站点**当前**
  `window_ver`/窗口重算；DST fold 往返与春跳规则原封不动。
  若该日已有派发记录，领用 SQL 的 `NOT EXISTS dispatches` 与唯一键
  仍保证同一站点同一当地日只派一次。
- **改窗与上限正交**：`PATCH /sites/{id}/window` 提交后 `window_ver+1`
  并删除真实当天及以后的物化行；此后发起的请求各自新开连接、读到已提交的
  新版本并重算。旧派发记录里的窗口快照永不改变。

### 旧数据卷：启动即清理，可中断、可续跑

旧版本留下的卷可能有几十到上千个历史日/站。上线流程不需要手工迁移：

1. 新镜像启动时 `db.init()` 只做 `CREATE TABLE IF NOT EXISTS`，
   旧 schema（本特性未改表结构）直接可用；库非空就不重新播种。
2. lifespan 启动后台线程 `app/cache.py::CacheJanitor`：
   立即执行第一遍清扫，之后每 `CACHE_SWEEP_INTERVAL_SECONDS`（默认 1s）一遍。
3. 每遍对每个超限站点删除**一批**最旧的超限日期
   （`CACHE_CLEANUP_BATCH_DAYS`，默认 25），每站每批是独立的
   `BEGIN IMMEDIATE` 短事务并单独提交。
4. 清扫不记录游标：每遍都从表里**现存行数**重新计算超限部分与候选日期。
   因此进程被 kill、容器重启后，下一个进程会从剩余行继续，直到每站 ≤ 8；
   批次短小 + 进程写锁串行化 + WAL，使清理期间领用请求照常成功。
5. 也可以 `POST /cache/cleanup` 立即跑一遍批次，或用
   `demo/cleanup_watch.sh` 轮询 `/cache/stats` 观察收敛。

可观测接口：

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/cache/stats` | 每站 `cached_days/segment_rows/oldest/newest/real_today_local_date/over_limit` 与 janitor 累计清扫进度 |
| GET | `/sites/{id}/cache` | 列出该站当前保留的全部当地日（含 status 与段数） |
| POST | `/cache/cleanup` | 立即执行一遍分批清扫，返回结果与最新统计 |



- `sites`：站点、时区、窗口分钟数、窗口版本号 `window_ver`
- `daily_windows`：每站点每当地日一行，记录窗口版本与 `open/skipped` 状态
- `window_segments`：物化 UTC 半开区间 `[start_utc, end_utc)`，回拨日多行
- `dispatches`：派发记录，`UNIQUE(site_id, local_date)`，含窗口快照

## API

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/sites` | 站点及当前窗口 |
| POST | `/sites` | 新建站点（code/name/timezone/window_start/window_end） |
| PATCH | `/sites/{id}/window` | 修改窗口 `{"window_start":"HH:MM","window_end":"HH:MM"}` |
| POST | `/claims?at=2026-11-01T05:45:00Z` | 领一项任务；`at` 可省略（取真实当前 UTC），演示时可指定任意 UTC 时刻 |
| GET | `/dispatches?site_id=&local_date=YYYY-MM-DD` | 按站点/当地日查回已派任务 |
| GET | `/sites/{id}/schedule?local_date=YYYY-MM-DD` | 查看某当地日物化出的 UTC 段与 `open/skipped` 状态（缺失/被淘汰则按当前窗口重算） |
| GET | `/sites/{id}/cache` | 列出该站缓存中当前保留的当地日（上限 8） |
| GET | `/cache/stats` | 各站缓存天数/上下界/真实当天钉点 + 后台清扫进度 |
| POST | `/cache/cleanup` | 立即执行一遍可续跑的分批超限清理 |

交互式文档：服务启动后访问 `/docs`。

## 用 Docker Compose 启动

```bash
docker compose up --build -d
curl http://localhost:8000/health
```

SQLite 数据文件位于命名卷 `backup-data`（容器内 `/data/backups.db`）。
Compose 显式注入 `SCHEDULE_CACHE_MAX_DAYS=8` 等缓存参数（见
`docker-compose.yml`，均可经环境变量覆盖）。

### 演示排期查询 + 领用（原有 DST 全流程）

```bash
BASE_URL=http://localhost:8000 ./demo/demo.sh
```

### 演示 8 日上限、淘汰重算、真实当天保护

```bash
BASE_URL=http://localhost:8000 ./demo/cache_cap_demo.sh
```

脚本会新建专用 UTC 站点，连续查询 12 个历史当地日，断言缓存只剩最新 8 日、
被淘汰的 `2026-01-01` 排期被重算并可带 `at` 领用（同日第二次 409）、
派发记录可查回，以及真实当天在 9 个未来演练日后仍被保留；
任一检查失败脚本以非零码退出。

### 旧数据卷升级：先造一个超限旧卷，再启动观察清理

镜像内附带播种脚本，可在**启动服务之前**用一次性 Compose 容器把命名卷
灌成“旧版本无上限”的样子（每站 60 个历史当地日 + 每站 1 条旧派发）：

```bash
docker compose build
docker compose run --rm dispatch-api python /app/demo/seed_old_volume.py 60
docker compose up -d
BASE_URL=http://localhost:8000 ./demo/cleanup_watch.sh
# 期望看到 over_limit_sites 从 4 收敛到 0，janitor_days_deleted 持续增加
curl -s http://localhost:8000/cache/stats | python3 -m json.tool
# 播种的 4 条旧派发（日期约为 59 天前）在清理后仍可查回：
curl -s http://localhost:8000/dispatches | python3 -m json.tool
```

播种天数与库路径可用参数/环境变量调整：
`python /app/demo/seed_old_volume.py [days] [db_path]`
（容器内默认 `BACKUP_DB_PATH=/data/backups.db`；本地可直接
`BACKUP_DB_PATH=./data/old.db .venv/bin/python demo/seed_old_volume.py 300`）。

中断续跑的进程级自检（SIGKILL 清理中的服务 → 同卷重启 → 清完）：

```bash
.venv/bin/python demo/restart_cleanup_check.py data/restart-check.db 8015 2000
```

该脚本构建 2000 日/站的超限卷，杀掉第一批清扫后的服务，再重启验证
每站收敛到 8、段/日无孤儿、4 条旧派发仍可查。

## 本地运行（无 Docker 时）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements.txt
BACKUP_DB_PATH=./data/backups.db uvicorn app.main:app --reload
```

## 可指定 UTC 时刻的演示

`demo/demo.sh` 用固定 `?at=` UTC 时刻完整演示：回拨双时段、春跳整天跳过、
普通日一次/日、窗口改动后新领用按新窗口、已派任务查回、非法输入拒绝。

```bash
# 服务已在 localhost:8000 运行后：
BASE_URL=http://localhost:8000 ./demo/demo.sh
```

播种的 4 个演示站点：

| code | 时区 | 窗口（当地） | 用途 |
| --- | --- | --- | --- |
| ny-fallback | America/New_York | 01:30–02:30 | 回拨双时段（2026-11-01） |
| eu-fallback | Europe/London | 01:15–02:15 | 伦敦回拨（2026-10-25） |
| sh-fixed | Asia/Shanghai | 02:00–03:00 | 无 DST 固定偏移 |
| ny-skip | America/New_York | 02:10–02:50 | 春跳整天被跳过（2026-03-08） |

## 测试

```bash
pip install -r requirements.txt pytest httpx
python -m pytest tests/ -v
```

- `tests/test_scheduling.py`：段计算单元测试（普通日、纽约/伦敦回拨、
  春跳全跳过与部分跳过、边界短窗、时间校验）
- `tests/test_api.py`：API 端到端（一次/日、回拨两段都可领但只派一次、
  春跳不补派、窗口改动、10 线程并发、模拟重启持久化、错误输入）
- `tests/test_cache_cap.py`：缓存上限 9 项（最新 8 日保留、日/段同删无孤儿、
  上限可配置、淘汰后重算与带 `at` 领用、DST 段淘汰后不变、真实当天防未来演练
  挤掉、旧卷分批清理跨“重启”续跑且旧派发保留、janitor 边清理边领用、
  统计/清理端点）

## 目录

```
app/
  scheduling.py   # 挂钟窗口 -> UTC 段（fold 往返校验 + 合并）
  db.py           # SQLite 连接/WAL/schema/连接与 BEGIN IMMEDIATE 事务上下文
  service.py      # 物化、领用事务、窗口改动、查询、8 日上限策略与分批清扫
  cache.py        # CacheJanitor：后台可续跑的旧缓存清理线程
  main.py         # FastAPI 路由、播种、缓存端点与 janitor 生命周期
demo/
  demo.sh                 # 指定 UTC 时刻的原始 DST/改窗 curl 演示
  cache_cap_demo.sh       # 8 日上限/淘汰重算/真实当天保护的带断言演示
  cleanup_watch.sh       # 轮询 /cache/stats 观察旧卷收敛
  seed_old_volume.py      # 构造无上限旧卷（历史排期+UTC段+旧派发）
  restart_cleanup_check.py # 进程级 SIGKILL+重启清完的自检脚本
tests/            # pytest 单元 + 集成测试（含 test_cache_cap.py）
Dockerfile, docker-compose.yml, .dockerignore, requirements.txt
```
