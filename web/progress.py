"""回填进度：把 backfill 日志 + 湖里的实际覆盖，合成一份人能直接看的进度。

为什么要单独一个模块：日志是给机器看的（每页 500 行的 INFO），湖里的 count 又只说
「现在有多少」。人想知道的是「还差多少、卡在哪、要不要等」，所以两边都要读。

数据源：
  - data/cnequity-demo/logs/backfill-*.log  → 哪个脚本在跑、跑到第几步、每步 exit
  - data/cnequity-demo/duckdb/cnequity.duckdb → 各表实际覆盖多少票
  - data/ext/ext.duckdb                      → ext.dividend_plans 等
"""
from __future__ import annotations

import glob
import os
import re
import shutil
import threading
import time
import datetime as _dt
from pathlib import Path
from typing import Any

import duckdb

ROOT = Path(__file__).resolve().parent.parent
LAKE_DB = ROOT / "data/cnequity-demo/duckdb/cnequity.duckdb"
EXT_DB = ROOT / "data/ext/ext.duckdb"
LOG_GLOB = str(ROOT / "data/cnequity-demo/logs/backfill-*.log")

# (key, 中文名, 库, 表名, 目标票数是否固定)
# 顺序跟 scripts/backfill_core.sh 的执行顺序一致，进度条看起来才顺。
DATASETS: list[tuple[str, str, str, str]] = [
    ("instruments", "标的表", "lake", "instruments"),
    ("dividend_plans", "分红方案", "ext", "dividend_plans"),
    ("financial_statement_items", "财报科目", "lake", "financial_statement_items"),
    ("share_structure", "股本结构", "lake", "share_structure"),
    ("corporate_actions", "分红除权", "lake", "corporate_actions"),
    ("daily_bars", "日线（2015 起）", "lake", "daily_bars"),
    # 2026-12-10：估值指标从湖里的 valuation_metrics（baostock，29.3 秒/只、
    # 5224 只要 42.5 小时、socket 无超时还会挂死）搬到 ext.valuation_quotes
    # （腾讯批量行情，全市场 5.2 秒）。湖里那张表只剩 5 只样本股，
    # 继续报它会让页面显示「只有 1%」而实际估值已经全市场覆盖。
    ("valuation_quotes", "估值指标（腾讯）", "ext", "valuation_quotes"),
    ("shareholder_counts", "股东户数", "lake", "shareholder_counts"),
]

# 一次性抓太多会卡住日志解析；只读尾部这么多字节
_TAIL_BYTES = 400_000

_STEP_RE = re.compile(r"^=========== (\S+)\s+start=(\S*)\s+symbols=(\S*)\s+(\d\d:\d\d:\d\d)")
_EXIT_RE = re.compile(r"^>>> (\S+) exit=(-?\d+)\s+(\d\d:\d\d:\d\d)")
_BATCH_RE = re.compile(r"^########## daily_bars 批次 (\d+)/(\d+)\s+(\d\d:\d\d:\d\d)")
# 日志里「抓了哪个报告期 / 多少页 / 多少行」—— 唯一能反映真实进度的信号
_PERIOD_RE = re.compile(r"RPT_[A-Z0-9_]+ (\d{4}-\d{2}-\d{2})")
_ROWS_RE = re.compile(r"RPT_[A-Z0-9_]+: \d+ page\(s\), (\d+) row\(s\)")
_PAGES_RE = re.compile(r"RPT_[A-Z0-9_]+: (\d+) page\(s\), \d+ row\(s\)")
# 日志行首的 ISO 时间戳（cnequity 用 UTC，结尾 Z）
_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}Z)\s")
# 「还活着」的心跳：cnequity 自己每 30 秒打一行
_HEARTBEAT_RE = re.compile(r"still working: .*?(\S+) (\d+m?\d*s), (\S+) (\d+m?\d*s)")
# 按股票数推进的数据集（估值指标、日线）—— 它们不走 RPT_ 分页接口，
# 进度只能从这两行读。用报告期口径去算会把财报那 47 个报告期错安到它们头上。
_SYMBOLS_RE = re.compile(r"backfill (\d+)/(\d+) symbols")
_BAOSTOCK_RE = re.compile(r"baostock \w+ progress (\d+)/(\d+)")

# 哪些数据集按「报告期」算进度，哪些按「股票数」算。
# 2026-12-10 踩过：估值指标被当成报告期口径，页面显示 47/48 = 97.9%，
# 实际只跑了 50/5224 只 = 1.5%。
_PROGRESS_MODE = {
    "financial_statement_items": "periods",
    "corporate_actions": "periods",
    "share_structure": "periods",
    "shareholder_counts": "periods",
    "valuation_quotes": "symbols",
    "daily_bars": "symbols",
}

# cne 给每一步单独写一份日志，合流日志（backfill-*.log）里混着所有步骤，
# 拿它算单步进度必然串味。
_STEP_LOG_GLOB = str(ROOT / "data/cnequity-demo/logs/cne-backfill-{ds}-*.log")

# ── 计数缓存：进度页每几秒轮询，绝不能每次全表扫 ────────────────────────
# 2026-12-10 凌晨实测：financial_statement_items 2922 万行，
# count(*) 11.67s + count(DISTINCT symbol) 11.05s = 22.7 秒/次。
# 页面一轮询，uvicorn 就被 DuckDB 吃到 911% CPU、6.4 GB 内存，最后 SIGKILL。
# 所以计数结果落进独立的小库，接口只读这张表；过期了由后台线程重测，
# 接口永远立刻返回旧值。
COUNTS_DB = ROOT / "data/ext/progress_counts.duckdb"
COUNTS_TABLE = "progress_counts"
# 目标票数（instruments 里 asset_type='stock'）也走缓存，不单独开湖连接
TARGET_KEY = "__target__"
_COUNT_TTL = 180.0
# 没有回填进程在跑时用这个：行数不会变，没必要每 3 分钟重扫 2900 万行。
_COUNT_TTL_IDLE = 1800.0
# DuckDB 默认吃满所有核、内存上不封顶。限死，免得一个 count 把机器烧热。
_DUCKDB_THREADS = 2
_DUCKDB_MEM = "1GB"


def _planned_order() -> list[str]:
    """从 backfill_core.sh 里读出脚本计划的执行顺序。

    光看日志不够：还没跑到的步骤在日志里根本没有痕迹，会被误判成
    「不在本次回填里」，而它们其实是在排队。
    """
    script = ROOT / "scripts" / "backfill_core.sh"
    try:
        txt = script.read_text(encoding="utf-8")
    except OSError:
        return []
    out: list[str] = []
    for m in re.finditer(r"^\s*run_ds\s+([a-z_]+)", txt, re.M):
        ds = m.group(1)
        if ds not in out:
            out.append(ds)
    return out


def _latest_log() -> Path | None:
    """按修改时间挑最新的那个日志，不是按文件名。

    backfill-core / backfill-market / backfill-* 按字母排会选错 —— 名字排最前的
    不一定是最后跑的那个，而被杀掉的旧脚本日志还躺在目录里。
    """
    files = [Path(p) for p in glob.glob(LOG_GLOB)]
    if not files:
        return None
    return max(files, key=lambda p: p.stat().st_mtime)


def _read_tail(path: Path, nbytes: int = _TAIL_BYTES) -> str:
    try:
        size = path.stat().st_size
        with path.open("rb") as fh:
            if size > nbytes:
                fh.seek(size - nbytes)
                fh.readline()  # 丢掉被切断的半行
            return fh.read().decode("utf-8", "replace")
    except OSError:
        return ""


def _read_all(path: Path, cap: int = 32 * 1024 * 1024) -> str:
    """整份日志。算「抓了多少个报告期」必须看全量 —— 只读尾巴会把早期进度丢掉。"""
    try:
        if path.stat().st_size > cap:
            return _read_tail(path, cap)
        return path.read_text(encoding="utf-8", errors="replace")
    except OSError:
        return ""


def _quarters_between(start: str, end: str) -> int:
    """start..end 之间有多少个季度报告期（含两端）。"""
    try:
        sy, sm = int(start[:4]), int(start[5:7])
        ey, em = int(end[:4]), int(end[5:7])
    except (ValueError, IndexError):
        return 0
    sq = (sy * 4) + (sm - 1) // 3
    eq = (ey * 4) + (em - 1) // 3
    return max(eq - sq + 1, 0)


def _step_log(ds: str) -> Path | None:
    """cne 给这一步单独写的那份日志（按修改时间取最新）。"""
    files = [Path(p) for p in glob.glob(_STEP_LOG_GLOB.format(ds=ds))]
    if not files:
        return None
    return max(files, key=lambda p: p.stat().st_mtime)


def _log_progress(ds: str, start_date: str | None, step_start: str | None = None) -> dict[str, Any] | None:
    """当前这一步在日志里的真实进度。

    为什么不能只信湖里的 count：cne backfill 把一个数据集整步抓完才落库，
    跑的过程中湖里还是旧数据（实测财报科目抓了 13 个报告期、7 万多行，
    湖里却还是 5 只票 55555 行）。所以「跑到哪了」只能看日志。

    为什么必须读这一步自己的日志：合流日志里混着所有步骤，
    `_PERIOD_RE` 只认财报的 RPT_ 分页行，拿它算估值指标就会把
    财报那 47 个报告期当成估值指标的进度（实测显示 97.9%，实际 1.5%）。
    """
    path = _step_log(ds)
    if path is None:
        return None
    txt = _read_all(path)
    mode = _PROGRESS_MODE.get(ds, "periods")

    # ETA 必须用这份日志自己的第一行时间戳 —— 合流日志里混着别的步骤，
    # 拿它的算会把「前面几步花了多久」也算进来。
    for ln in txt.splitlines():
        m = _TS_RE.match(ln)
        if m:
            step_start = m.group(1)
            break

    # 日志 5 分钟没写 = 这一步已经死了/卡住了，这时候的 ETA 没有任何意义
    # （实测：进程死在 02:50，ETA 还会按「已死的时间」外推出 169 小时）。
    try:
        log_age = time.time() - path.stat().st_mtime
    except OSError:
        log_age = None
    dead = log_age is not None and log_age > 300

    if mode == "symbols":
        # 进度前沿取出现过的最大「已抓/总数」，不是最后一行 ——
        # 日志里同一批会重复打很多次心跳。
        hits = [(int(a), int(b)) for a, b in _SYMBOLS_RE.findall(txt)]
        hits += [(int(a), int(b)) for a, b in _BAOSTOCK_RE.findall(txt)]
        if not hits:
            return None
        done, total = max(hits, key=lambda p: p[0])
        if not total:
            return None
        eta_seconds = None
        if step_start and total > done and not dead:
            try:
                t0 = _dt.datetime.fromisoformat(step_start.replace("Z", "+00:00"))
                elapsed = (_dt.datetime.now(_dt.timezone.utc) - t0).total_seconds()
                if elapsed > 0 and done:
                    eta_seconds = int(elapsed / done * (total - done))
            except ValueError:
                pass
        return {
            "mode": "symbols",
            "periods_done": done,
            "periods_total": total,
            "rows_fetched": 0,
            "pages_fetched": 0,
            "current_period": f"第 {done} 只",
            "newest_period": None,
            "eta_seconds": eta_seconds,
            "pct": round(done / total * 100, 1),
            "log": path.name,
            "log_age": round(log_age, 1) if log_age is not None else None,
            "dead": dead,
        }

    periods = sorted(set(_PERIOD_RE.findall(txt)), reverse=True)
    rows = sum(int(m) for m in _ROWS_RE.findall(txt))
    pages = sum(int(m) for m in _PAGES_RE.findall(txt))

    total = _quarters_between(start_date, _dt.date.today().isoformat()) if start_date else None
    # 财报是按报告期倒着抓的（2026-09-30 → 2023-09-30 …），所以「最老那个」才是进度前沿
    oldest = periods[-1] if periods else None
    newest = periods[0] if periods else None
    done = len(periods)

    # ETA：已用时间 / 已完成报告期 × 剩余报告期。用日志里这步的第一行时间戳算已用时间，
    # 比文件创建时间准 —— 脚本可能先跑别的步骤。
    eta_seconds = None
    if step_start and done and total and total > done and not dead:
        try:
            t0 = _dt.datetime.fromisoformat(step_start.replace("Z", "+00:00"))
            elapsed = (_dt.datetime.now(_dt.timezone.utc) - t0).total_seconds()
            if elapsed > 0:
                eta_seconds = int(elapsed / done * (total - done))
        except ValueError:
            pass

    return {
        "mode": "periods",
        "periods_done": done,
        "periods_total": total,
        "rows_fetched": rows,
        "pages_fetched": pages,
        "current_period": oldest,
        "newest_period": newest,
        "eta_seconds": eta_seconds,
        "pct": round(done / total * 100, 1) if total else None,
        "log": path.name,
        "log_age": round(log_age, 1) if log_age is not None else None,
        "dead": dead,
    }


def _parse_log(path: Path) -> dict[str, Any]:
    """从日志里抽出：脚本名、每步开始/结束时间、当前步骤、批次进度。"""
    txt = _read_tail(path)
    lines = txt.splitlines()

    started: dict[str, str] = {}
    start_dates: dict[str, str] = {}
    exits: dict[str, tuple[int, str]] = {}
    batches: list[tuple[int, int, str]] = []
    order: list[str] = []

    for ln in lines:
        m = _STEP_RE.match(ln)
        if m:
            ds = m.group(1)
            if ds not in started:
                started[ds] = m.group(4)
                start_dates[ds] = m.group(2) if m.group(2) != "水位线" else ""
                order.append(ds)
            continue
        m = _EXIT_RE.match(ln)
        if m:
            exits[m.group(1)] = (int(m.group(2)), m.group(3))
            continue
        m = _BATCH_RE.match(ln)
        if m:
            batches.append((int(m.group(1)), int(m.group(2)), m.group(3)))

    running_ds = next((ds for ds in order if ds not in exits), None)
    # 日志 5 分钟没动 = 那一步早就死了（2026-12-10 估值指标 socket 无超时挂死，
    # 之后 45 分钟页面一直写「正在跑 valuation_metrics」）。死了就别再叫「正在跑」。
    stuck_ds = None
    try:
        stale = (time.time() - path.stat().st_mtime) > 300
    except OSError:
        stale = False
    if running_ds and stale:
        stuck_ds, running_ds = running_ds, None
    # 这步的第一行时间戳，用它算已用时间和 ETA
    step_start = None
    if running_ds:
        for ln in lines:
            if _STEP_RE.match(ln) and _STEP_RE.match(ln).group(1) == running_ds:
                continue
            m = _TS_RE.match(ln)
            if m and step_start is None:
                step_start = m.group(1)
                break
    heartbeat = None
    for ln in reversed(lines):
        m = _HEARTBEAT_RE.search(ln)
        if m:
            heartbeat = {"脚本": m.group(1), "脚本已跑": m.group(2), "当前步骤": m.group(3), "步骤已跑": m.group(4)}
            break

    # 最后一行有实际内容的日志，人想知道「此刻在干什么」
    last = ""
    for ln in reversed(lines):
        s = ln.strip()
        if s and not s.startswith("Log written to") and "it/s]" not in s:
            last = s[:240]
            break

    return {
        "script": path.name,
        "path": str(path.relative_to(ROOT)) if path.is_relative_to(ROOT) else str(path),
        "order": order,
        "started": started,
        "start_dates": start_dates,
        "exits": {k: {"exit": v[0], "at": v[1]} for k, v in exits.items()},
        "running": running_ds,
        "stuck": stuck_ds,
        "log_progress": _log_progress(running_ds, start_dates.get(running_ds), step_start) if running_ds else None,
        "batches": {"current": batches[-1][0] if batches else None,
                    "total": batches[-1][1] if batches else None},
        "heartbeat": heartbeat,
        "last_line": last,
        "age_seconds": round(time.time() - path.stat().st_mtime, 1) if path.exists() else None,
    }


def _count(con: duckdb.DuckDBPyConnection, table: str) -> tuple[int, int] | None:
    """返回 (行数, 票数)。量不到就返回 None，**不能**返回 (0, 0)。

    ⚠️ 原来这里把任何异常都吞成 (0, 0)，而 _measure_and_store 会把这个 0 连同新鲜的
    measured_at 用 INSERT OR REPLACE **持久化**进 progress_counts.duckdb。回填在重写
    某个 parquet 时 DESCRIBE / count(*) 抛错（连接本身是成功的，所以 _connect_readonly
    的锁保护不生效）→ 页面显示 rows: 0、status: pending、「还没有数据」，而实际上只是
    这一次没量到。错误值要等下一次成功测量才纠正。
    表真的不存在（DESCRIBE 返回空）才算 0。
    """
    try:
        cols = {r[0] for r in con.execute(f'DESCRIBE "{table}"').fetchall()}
    except duckdb.CatalogException:
        # 表真的不存在 = 0 行，这是个确定的事实，可以显示
        return 0, 0
    except Exception:
        # 别的错（IO / 锁 / parquet 正被重写）= 这次量不到，不能当 0
        return None
    if not cols:
        return 0, 0
    try:
        # ⚠️ 行数和票数必须合成**一条** SQL。原来是两条（count(*) 一条、
        # count(DISTINCT symbol) 一条），每条各自全扫一遍 parquet：
        # 2026-12-16 实测 financial_statement_items（2922 万行）单条 10.6 秒，
        # 两条 21.2 秒。合成一条只要 10.75 秒 —— 数字完全一样，省掉一半。
        # （approx_count_distinct 试过，不快：10.66 秒，因为它照样要全扫。）
        sym = "symbol" if "symbol" in cols else None
        if sym:
            n, ns = con.execute(
                f'SELECT count(*), count(DISTINCT "{sym}") FROM "{table}"'
            ).fetchone()
        else:
            n = con.execute(f'SELECT count(*) FROM "{table}"').fetchone()[0]
            ns = n
        return int(n), int(ns)
    except duckdb.CatalogException:
        return 0, 0
    except Exception:
        return None


# ── 湖锁：回填进程在写的时候，新开只读连接会被 DuckDB 挡住 ────────────────
# 2026-12-10 凌晨踩过：/api/progress 直接卡到 curl 超时，服务进程 28 分钟满 CPU
# 空转，最后整个 uvicorn 没了。日志口径的进度不依赖湖，只有「已经落库多少行」
# 依赖 —— 所以拿不到连接时要降级成「读不到实时行数」，绝不能卡死整个服务。
def _connect_readonly(path: Path, timeout: float = 4.0, tune: bool = True):
    """带超时的只读连接。超时或被锁就返回 None，不阻塞调用方。

    tune=True 时限线程数和内存 —— DuckDB 默认吃满所有核、内存不封顶，
    一个 count 就能把机器烧热（实测 911% CPU / 6.4 GB）。
    """
    box: dict[str, Any] = {}

    def _go() -> None:
        try:
            con = duckdb.connect(str(path), read_only=True)
            if tune:
                con.execute(f"SET threads={_DUCKDB_THREADS}")
                con.execute(f"SET memory_limit='{_DUCKDB_MEM}'")
            box["con"] = con
        except Exception as e:  # 被锁 / 文件不在
            box["err"] = f"{type(e).__name__}: {e}"

    th = threading.Thread(target=_go, daemon=True)
    th.start()
    th.join(timeout)
    if th.is_alive() or "con" not in box:
        return None, box.get("err") or f"等湖锁超过 {timeout:.0f} 秒"
    return box["con"], None


# ── 计数缓存：读小库里的 progress_counts，不碰湖 ─────────────────────────
# 上一次成功读到的原始计数 {表名: (行数, 票数, measured_at)}。读失败时拿它兜底，
# 免得一次 2 秒超时就把整页打成「首次访问 / 8 张表全 0」。
_LAST_COUNTS_RAW: dict[str, tuple[int, int, float]] = {}
_LAST_COUNTS_LOCK = threading.Lock()


def _load_counts() -> dict[str, tuple[int, int, float]]:
    """{表名: (行数, 票数, 测于几秒前)}。

    ⚠️ 读失败时返回**上一次的计数**（年龄照实算），不是空 dict。空 dict 会让
    页面渲染成「首次访问，正在后台测量」+ lake_locked=true + 8 张表全 0，
    而实际上只是这一次没读成 —— 这是典型的静默失败。
    """
    raw: dict[str, tuple[int, int, float]] = {}
    if COUNTS_DB.exists():
        con, _ = _connect_readonly(COUNTS_DB, timeout=2.0, tune=False)
        if con is not None:
            try:
                for t, n, ns, at in con.execute(
                    f"SELECT table_name, rows, symbols, measured_at FROM {COUNTS_TABLE}"
                ).fetchall():
                    raw[t] = (int(n), int(ns), float(at))
            except Exception:
                raw = {}
            finally:
                con.close()

    if raw:
        with _LAST_COUNTS_LOCK:
            _LAST_COUNTS_RAW.clear()
            _LAST_COUNTS_RAW.update(raw)
    else:
        with _LAST_COUNTS_LOCK:
            raw = dict(_LAST_COUNTS_RAW)

    now = time.time()
    return {t: (n, ns, max(now - at, 0.0)) for t, (n, ns, at) in raw.items()}


def _measure_and_store(only: list[str] | None = None) -> None:
    """慢路径：真的去湖里数一遍，写回小库。只在后台线程里跑。

    only：只量这几张表（+ TARGET_KEY）。None = 全量。
    实测 8 张表里 financial_statement_items 一张占 98%（21 秒里 20.9 秒），
    所以「只量过期的」在只跑了一半回填时能省下大半。
    """
    lake, _ = _connect_readonly(LAKE_DB, timeout=6.0)
    ext, _ = _connect_readonly(EXT_DB, timeout=6.0)
    if lake is None and ext is None:
        return
    want = set(only) if only is not None else None
    got: dict[str, tuple[int, int]] = {}
    try:
        for _key, _label, which, table in DATASETS:
            if want is not None and table not in want:
                continue
            con = ext if which == "ext" else lake
            if con is not None:
                r = _count(con, table)
                # 量不到就跳过，别把 0 写进库 —— 见 _count 的注释
                if r is not None:
                    got[table] = r
        if lake is not None and (want is None or TARGET_KEY in want):
            try:
                t = lake.execute(
                    "SELECT count(*) FROM instruments WHERE asset_type='stock'"
                ).fetchone()[0]
                got[TARGET_KEY] = (int(t), int(t))
            except Exception:
                pass
    finally:
        if lake is not None:
            lake.close()
        if ext is not None:
            ext.close()

    if not got:
        return
    try:
        COUNTS_DB.parent.mkdir(parents=True, exist_ok=True)
        # ⚠️ 不能直接读写打开 COUNTS_DB。读端 _load_counts() 用的是只读连接，
        # DuckDB 不允许同一文件上读写连接和只读连接并存 —— 写回那几毫秒里
        # _load_counts() 会拿到 {}，页面瞬间变成「首次访问 / 8 张表全 0」。
        # 所以：复制一份到临时文件写，写完 os.replace 原子换过去。
        tmp = COUNTS_DB.with_suffix(f".{os.getpid()}.tmp")
        if COUNTS_DB.exists():
            shutil.copyfile(COUNTS_DB, tmp)
        w = duckdb.connect(str(tmp))
        w.execute("SET threads=1")
        w.execute(
            f"CREATE TABLE IF NOT EXISTS {COUNTS_TABLE} "
            "(table_name VARCHAR PRIMARY KEY, rows BIGINT, symbols BIGINT, measured_at DOUBLE)"
        )
        now = time.time()
        for t, (n, ns) in got.items():
            w.execute(
                f"INSERT OR REPLACE INTO {COUNTS_TABLE} VALUES (?, ?, ?, ?)", [t, n, ns, now]
            )
        w.close()
        os.replace(tmp, COUNTS_DB)
    except Exception:
        try:
            if tmp.exists():
                tmp.unlink()
        except Exception:
            pass


_REFRESH_LOCK = threading.Lock()
_REFRESHING = threading.Event()


def _kick_refresh(only: list[str] | None = None) -> None:
    """计数过期了就起一个后台线程重测。同一时刻只允许一个。

    ⚠️ 必须有看门狗。`_measure_and_store` 里的查询**没有超时**（`_connect_readonly`
    的 4 秒只覆盖 CONNECT，不覆盖 QUERY）。回填进程在重写 parquet 时，count 可能
    卡几分钟不返回 → 后台线程永久挂起 → `_REFRESH_LOCK` 永不释放 → 计数永久冻结、
    `counts_refreshing` 永远 true，页面再也等不到新数字。
    所以外层再套一个线程，`join(120)`；超时就不管它了（daemon 线程，随进程退出），
    锁照常释放，下一次轮询可以重新起。
    """
    if _REFRESHING.is_set():
        return
    if not _REFRESH_LOCK.acquire(blocking=False):
        return

    def _run() -> None:
        try:
            _REFRESHING.set()
            inner = threading.Thread(
                target=_measure_and_store, args=(only,), daemon=True
            )
            inner.start()
            inner.join(_MEASURE_TIMEOUT)
        finally:
            _REFRESHING.clear()
            _REFRESH_LOCK.release()

    threading.Thread(target=_run, daemon=True).start()


# 同一份进度被页面轮询，没必要每次重扫百万行。
# ⚠️ TTL 必须**大于**前端轮询间隔，否则缓存永远命中不了：progress.html 是
# `setInterval(tick, 5000)`，原来 TTL 也写 5.0 —— 每次轮询刚好比缓存早过期
# 一点点，等于每次都重算（_latest_log 的 glob+stat、_parse_log 读 400 KB 尾部
# 加 4 遍正则、_log_progress 的 _read_all 整份步骤日志上限 32 MB 加 3 遍 findall、
# _planned_order 读+正则 shell 脚本、_load_counts 新建 DuckDB 连接）。
_CACHE: dict[str, Any] = {"at": 0.0, "value": None}
_CACHE_TTL = 15.0
_CACHE_LOCK = threading.Lock()
# 一次重测最多等这么久。超过了就放弃这次（锁照常释放），别让后台线程永久挂着。
_MEASURE_TIMEOUT = 120.0


def progress(use_cache: bool = True) -> dict[str, Any]:
    """组装进度。请求路径上**不碰湖** —— 计数全走 progress_counts 小库。

    湖里的 count 要扫 2922 万行（22.7 秒/次），页面每几秒轮询一次就会把
    CPU 打到 911%、内存吃到 6.4 GB，最后 uvicorn 被 SIGKILL。
    所以：读小库 → 有过期项就起后台线程重测 → 立刻返回旧值。
    """
    if use_cache:
        with _CACHE_LOCK:
            if _CACHE["value"] is not None and time.time() - _CACHE["at"] < _CACHE_TTL:
                return _CACHE["value"]

    log = _latest_log()
    info = _parse_log(log) if log else None
    planned_order = _planned_order()

    counts = _load_counts()
    # ⚠️ 没有回填进程在跑时，行数根本不会变，TTL 拉到 30 分钟。
    # 8 张表全量重测实测 21.3 秒（financial_statement_items 一张占 20.9 秒），
    # 每 3 分钟烧 21 秒 CPU 纯属浪费 —— 而它只是为了让一个不变的数字「更新鲜」。
    ttl = _COUNT_TTL if (info and info.get("running")) else _COUNT_TTL_IDLE
    # 有表没数过，或者数过但过期了 → 后台重测，这次请求照样立刻返回
    stale = [
        t for _k, _l, _w, t in DATASETS
        if t not in counts or counts[t][2] > ttl
    ]
    if TARGET_KEY not in counts or counts[TARGET_KEY][2] > ttl:
        stale.append(TARGET_KEY)
    if stale:
        _kick_refresh(stale)

    # target 量不到时是 None 而不是 0 —— 0 会让下面 `if target and ...` 全部短路，
    # 所有 pct 变 None、整页进度条消失，看起来像「全都没数据」，其实只是没量到。
    target = counts[TARGET_KEY][1] if TARGET_KEY in counts else None
    # 最老的那份计数有多旧 —— 页面要能告诉人「这数字是 N 秒前量的」
    ages = [v[2] for v in counts.values()]
    counts_age = round(max(ages), 1) if ages else None

    rows: list[dict[str, Any]] = []
    unmeasured: list[str] = []
    for key, label, which, table in DATASETS:
        got = counts.get(table)
        if got is None:
            # 从没量到过（不是「量到 0」）—— 不能渲染成「还没有数据」
            n = ns = None
            age = None
            unmeasured.append(table)
        else:
            n, ns, age = got

        # 分红方案天然到不了 100%：从没分过红的票本来就没有方案行
        pct = None
        if n is None:
            pct = None
        elif target and key != "instruments":
            pct = round(min(ns / target * 100, 100), 1)
        elif key == "instruments":
            pct = 100.0 if n else 0.0

        # 状态优先看日志：脚本跑到哪一步、那一步 exit 几。
        # 「排着队还没轮到」要靠脚本里计划的顺序判断 —— 日志里没有未开始步骤的痕迹。
        # 真不在这次回填里的（标的表、分红方案）才按实际覆盖判断。
        detail = ""
        planned = planned_order or (info["order"] if info else [])
        ex = (info["exits"] if info else {}).get(key) if key in planned else None
        if ex is not None:
            status = "done" if ex["exit"] == 0 else "failed"
            detail = f"exit={ex['exit']}  结束于 {ex['at']}"
        elif info and info["running"] == key:
            status = "running"
            detail = f"开始于 {info['started'].get(key, '?')}"
        elif n is None:
            # 没量到 ≠ 没有数据。写成 pending + 「还没有数据」会让人以为回填没跑过。
            status = "unknown"
            detail = "量不到实时行数（湖在回填或表正被重写），稍后自动重试"
        elif key in planned:
            if pct is not None and pct >= 99:
                # 只读日志尾部 400 KB，早期步骤的 exit 行会被挤出去。
                # 这时候不能报「还没轮到」—— 覆盖已经是 100% 了，报排队是骗人。
                status = "done"
                detail = "已全市场覆盖（日志尾部没找到这一步的退出码）"
            elif n > 0:
                status = "partial"
                detail = "日志尾部没找到退出码，按实际覆盖显示"
            else:
                status = "pending"
                detail = "脚本里排着队，还没轮到"
        elif pct is not None and pct >= 99:
            status, detail = "done", "不在本次回填里，已是全市场覆盖"
        elif n > 0:
            status, detail = "partial", "不在本次回填里，只有一部分"
        else:
            status, detail = "pending", "还没有数据"

        # 正在跑的那一步：湖里的 count 是旧的（整步抓完才落库），
        # 百分比必须用日志里的真实进度，否则会一直停在 0.1%。
        lp = info.get("log_progress") if (info and info["running"] == key) else None
        shown_pct = lp["pct"] if (lp and lp.get("pct") is not None) else pct

        rows.append({
            "key": key,
            "label": label,
            "table": f"{'ext.' if which == 'ext' else ''}{table}",
            "rows": n,
            "symbols": ns,
            "target": target if key != "instruments" else None,
            "pct": shown_pct,
            "lake_pct": pct,
            "log_progress": lp,
            "status": status,
            "detail": detail,
            "counts_age": round(age, 1) if age is not None else None,
        })

    done = sum(1 for r in rows if r["status"] == "done")
    out = {
        "generated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "target_symbols": target,
        "log": info,
        "datasets": rows,
        # 没有计数 = 第一次访问，后台正在量；不是「湖被锁」
        "lake_locked": not counts,
        "lake_error": None if counts else "首次访问，正在后台测量各表行数",
        # 有计数但个别表量不到 —— 页面要把这些行标成「量不到」而不是「还没有数据」
        "unmeasured": unmeasured,
        "counts_age": counts_age,
        "counts_refreshing": _REFRESHING.is_set(),
        "summary": {
            "done": done,
            "total": len(rows),
            "running": info["running"] if info else None,
            "stuck": info.get("stuck") if info else None,
        },
    }
    with _CACHE_LOCK:
        _CACHE["at"] = time.time()
        _CACHE["value"] = out
    return out
